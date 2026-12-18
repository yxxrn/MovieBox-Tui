use super::{hubcloud, parser};
use crate::providers::models::{
    CatalogItem, MediaDetails, PlaybackSource, ProviderKind, Release, ResolutionIntent,
};
use reqwest::Url;

const DEFAULT_BASE_URL: &str = "https://4khdhub.one/";
const BROWSER_UA: &str = crate::net::DEFAULT_BROWSER_USER_AGENT;

#[derive(thiserror::Error, Debug)]
pub enum FourKHdHubError {
    #[error("network error: {0}")]
    Network(#[from] reqwest::Error),
    #[error("invalid provider URL: {0}")]
    InvalidUrl(String),
    #[error("parse error: {0}")]
    Parse(String),
    #[error("no playable mirrors: {0}")]
    NoPlayableMirror(String),
}
type PageCache = std::sync::Arc<std::sync::Mutex<Option<(String, std::time::Instant, String)>>>;

#[derive(Clone)]
pub struct FourKHdHubClient {
    client: reqwest::Client,
    base_url: Url,
    page_cache: PageCache,
}

impl FourKHdHubClient {
    pub fn new() -> Result<Self, FourKHdHubError> {
        let base = std::env::var("MOVIEBOX_FOURKHDHUB_URL")
            .unwrap_or_else(|_| DEFAULT_BASE_URL.to_string());
        Self::with_base_url(&base)
    }

    pub fn with_base_url(base: &str) -> Result<Self, FourKHdHubError> {
        let base_url =
            Url::parse(base).map_err(|_| FourKHdHubError::InvalidUrl(base.to_string()))?;
        if base_url.scheme() != "https" {
            return Err(FourKHdHubError::InvalidUrl(base.to_string()));
        }
        Ok(Self {
            client: build_client(),
            base_url,
            page_cache: std::sync::Arc::new(std::sync::Mutex::new(None)),
        })
    }

    pub async fn search(&self, query: &str) -> Result<Vec<CatalogItem>, FourKHdHubError> {
        let mut url = self.base_url.clone();
        url.query_pairs_mut().append_pair("s", query);
        let html = self.fetch_text(url).await?;
        parser::parse_search(&self.base_url, &html)
    }

    async fn fetch_cached_page(&self, id: &str) -> Result<String, FourKHdHubError> {
        let url = self.provider_url(id)?;
        let key = url.as_str().to_string();
        if let Ok(lock) = self.page_cache.lock()
            && let Some((cached_key, ts, html)) = lock.as_ref()
            && cached_key == &key
            && ts.elapsed() < std::time::Duration::from_secs(60)
        {
            return Ok(html.clone());
        }
        let html = self.fetch_text(url).await?;
        if let Ok(mut lock) = self.page_cache.lock() {
            *lock = Some((key, std::time::Instant::now(), html.clone()));
        }
        Ok(html)
    }

    pub async fn details(&self, id: &str) -> Result<MediaDetails, FourKHdHubError> {
        let html = self.fetch_cached_page(id).await?;
        parser::parse_details(id, &html)
    }

    pub async fn releases(
        &self,
        id: &str,
        season: usize,
        episode: usize,
    ) -> Result<Vec<Release>, FourKHdHubError> {
        let html = self.fetch_cached_page(id).await?;
        parser::parse_releases(&html, season, episode)
    }

    pub async fn resolve_release(
        &self,
        release: &Release,
        intent: ResolutionIntent,
    ) -> Result<PlaybackSource, FourKHdHubError> {
        if release.provider != ProviderKind::FourKHdHub {
            return Err(FourKHdHubError::Parse(
                "release belongs to another provider".into(),
            ));
        }
        self.resolve_hubcloud_release(release, intent).await
    }

    pub async fn resolve_hubcloud_release(
        &self,
        release: &Release,
        intent: ResolutionIntent,
    ) -> Result<PlaybackSource, FourKHdHubError> {
        if !release.provider.is_hubcloud_provider() {
            return Err(FourKHdHubError::Parse(
                "release belongs to another provider".into(),
            ));
        }
        let provider = release.provider;
        let referer = self.base_url.as_str().trim_end_matches('/').to_string();
        use futures::StreamExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        let visited_hubcloud =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        let found_playable = std::sync::Arc::new(AtomicBool::new(false));
        let mut resolve_tasks = futures::stream::FuturesUnordered::new();
        for mirror in release.mirrors.iter().take(12) {
            let client = self.client.clone();
            let mirror_url = mirror.resolver_url.clone();
            let mirror_label = mirror.label.clone();
            let mirror_headers = mirror.headers.clone();
            let visited = std::sync::Arc::clone(&visited_hubcloud);
            let found = std::sync::Arc::clone(&found_playable);
            resolve_tasks.push(async move {
                // One retry when no mirror is playable yet: a single slow hop
                // can trip the 5s gate even when the mirror is healthy. Skip
                // retry once another mirror already passed preflight.
                let mut attempt = hubcloud_fetch(
                    &client,
                    &mirror_url,
                    &mirror_label,
                    &mirror_headers,
                    intent,
                    &visited,
                )
                .await;
                if attempt.is_err() && !found.load(Ordering::Relaxed) {
                    attempt = hubcloud_fetch(
                        &client,
                        &mirror_url,
                        &mirror_label,
                        &mirror_headers,
                        intent,
                        &visited,
                    )
                    .await;
                }
                attempt
            });
        }

        let mut preflight_tasks = futures::stream::FuturesUnordered::new();
        let mut in_flight_scores: std::collections::HashMap<usize, u8> =
            std::collections::HashMap::new();
        let mut seen = std::collections::HashSet::new();
        let mut spawned_preflights = 0usize;
        let mut fallbacks = Vec::new();
        let mut best_seekable_score: Option<u8> = None;
        let mut grace_deadline: Option<tokio::time::Instant> = None;
        let mut saw_quota_or_rate_limit = false;

        loop {
            if let Some(best_score) = best_seekable_score {
                let has_better_in_flight = in_flight_scores.values().any(|&s| s < best_score);
                if resolve_tasks.is_empty() && !has_better_in_flight {
                    break;
                }
            }
            let grace_sleep = async {
                if let Some(deadline) = grace_deadline {
                    tokio::time::sleep_until(deadline).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                Some(resolve_res) = resolve_tasks.next(), if !resolve_tasks.is_empty() => {
                    if let Ok(mut cand_list) = resolve_res {
                        cand_list.sort_by_key(|(url, label, _)| hubcloud::score(url, label, intent));
                        for (url, label, headers) in cand_list {
                            let dedup_key = canonical_mirror_key(&url);
                            if spawned_preflights >= 6 || !seen.insert(dedup_key) {
                                continue;
                            }
                            let task_id = spawned_preflights;
                            spawned_preflights += 1;
                            let cand_score = hubcloud::score(&url, &label, intent);
                            in_flight_scores.insert(task_id, cand_score);
                            let this = self.clone();
                            let mut merged = headers;
                            if !merged
                                .iter()
                                .any(|(name, _)| name.eq_ignore_ascii_case("referer"))
                            {
                                merged.push(("Referer".to_string(), referer.clone()));
                            }
                            if !merged
                                .iter()
                                .any(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
                            {
                                merged.push(("User-Agent".to_string(), BROWSER_UA.to_string()));
                            }
                            preflight_tasks.push(async move {
                                let res = this.preflight_with_seekable(&url, &merged).await.map(
                                    |(playable_url, is_seekable)| {
                                        let resolved_score = cand_score
                                            .min(hubcloud::score(&playable_url, &label, intent));
                                        (is_seekable, resolved_score, playable_url, label, merged)
                                    },
                                );
                                (task_id, res)
                            });
                        }
                    }
                }
                Some((task_id, preflight_res)) = preflight_tasks.next(), if !preflight_tasks.is_empty() => {
                    in_flight_scores.remove(&task_id);
                    match preflight_res {
                        Ok((is_seekable, resolved_score, playable_url, label, headers)) => {
                            if is_seekable && resolved_score == 0 {
                                log::info!(
                                    "4KHDHub seekable mirror playable: {label} ({})",
                                    crate::logging::sanitize_url(&playable_url)
                                );
                                return Ok(PlaybackSource {
                                    provider,
                                    url: playable_url,
                                    headers,
                                    subtitle: None,
                                    source_label: label,
                                    max_height: None,
                                });
                            }
                            if is_seekable {
                                found_playable.store(true, Ordering::Relaxed);
                                best_seekable_score = Some(
                                    best_seekable_score
                                        .map_or(resolved_score, |b| b.min(resolved_score)),
                                );
                                if grace_deadline.is_none() {
                                    grace_deadline = Some(
                                        tokio::time::Instant::now()
                                            + std::time::Duration::from_millis(1200),
                                    );
                                }
                            }
                            fallbacks.push((is_seekable, resolved_score, playable_url, label, headers));
                        }
                        Err(err) => {
                            let msg = err.to_string().to_ascii_lowercase();
                            if msg.contains("quota") || msg.contains("429") || msg.contains("rate limit") {
                                saw_quota_or_rate_limit = true;
                            }
                        }
                    }
                }
                _ = grace_sleep, if grace_deadline.is_some() => {
                    break;
                }
                else => break,
            }
        }

        if spawned_preflights == 0 {
            return Err(FourKHdHubError::NoPlayableMirror(
                "no working mirror links extracted".into(),
            ));
        }
        fallbacks
            .sort_by_key(|(is_seekable, resolved_score, _, _, _)| (!*is_seekable, *resolved_score));
        if let Some((_, _, playable_url, label, headers)) = fallbacks.into_iter().next() {
            log::info!(
                "4KHDHub fallback mirror playable: {label} ({})",
                crate::logging::sanitize_url(&playable_url)
            );
            return Ok(PlaybackSource {
                provider,
                url: playable_url,
                headers,
                subtitle: None,
                source_label: label,
                max_height: None,
            });
        }
        log::error!(
            "4KHDHub: no playable mirror for release {:?}",
            release.filename
        );
        if saw_quota_or_rate_limit {
            return Err(FourKHdHubError::NoPlayableMirror(
                "mirrors quota-exceeded or rate-limited; try another release or provider".into(),
            ));
        }
        Err(FourKHdHubError::NoPlayableMirror(
            "all candidate mirrors failed preflight".into(),
        ))
    }

    pub async fn preflight(
        &self,
        url: &str,
        headers: &[(String, String)],
    ) -> Result<String, FourKHdHubError> {
        self.preflight_with_seekable(url, headers)
            .await
            .map(|(u, _)| u)
    }

    async fn preflight_with_seekable(
        &self,
        url: &str,
        headers: &[(String, String)],
    ) -> Result<(String, bool), FourKHdHubError> {
        let probe = async {
            hubcloud::validate_playback_url(url)?;
            // Probe with open-ended `Range: bytes=0-` (matching real player
            // requests from MPC-HC/LAV, mpv, and VLC). Bounded probes like
            // `bytes=0-8191` falsely succeed on Google Drive workers.dev links
            // whose download quota is exceeded, causing immediate HTTP 403 once
            // the player opens the stream.
            let is_r2 = url
                .to_ascii_lowercase()
                .contains("r2.cloudflarestorage.com");
            let mut request = self
                .client
                .get(url)
                .header(reqwest::header::RANGE, "bytes=0-");
            for (name, value) in headers {
                request = request.header(name, value);
            }
            let first_resp = request.send().await?;
            let raw_response =
                if is_r2 && first_resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    drop(first_resp);
                    tokio::time::sleep(std::time::Duration::from_millis(900)).await;
                    let mut retry_req = self
                        .client
                        .get(url)
                        .header(reqwest::header::RANGE, "bytes=0-");
                    for (name, value) in headers {
                        retry_req = retry_req.header(name, value);
                    }
                    retry_req.send().await?
                } else {
                    first_resp
                };
            let response = check_preflight_status(raw_response).await?;
            let is_seekable = response.status() == reqwest::StatusCode::PARTIAL_CONTENT;
            let final_url = response.url().clone();
            hubcloud::validate_playback_url(final_url.as_str())?;
            let content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_ascii_lowercase();
            if is_rejected_content_type(&content_type) {
                let body_bytes = crate::net::read_capped(response, 64 * 1024)
                    .await
                    .unwrap_or_default();
                let body_lower = String::from_utf8_lossy(&body_bytes).to_ascii_lowercase();
                if body_reports_expired(&body_lower) {
                    return Err(FourKHdHubError::NoPlayableMirror(
                        "upstream mirror reported expired or quota-exceeded file link".into(),
                    ));
                }

                let wrapped = final_url
                    .query_pairs()
                    .find(|(name, _)| name == "link")
                    .map(|(_, value)| value.into_owned())
                    .filter(|value| value.starts_with("https://"))
                    .ok_or_else(|| {
                        FourKHdHubError::NoPlayableMirror(format!(
                            "invalid media content type: {content_type}"
                        ))
                    })?;
                hubcloud::validate_playback_url(&wrapped)?;
                let mut wrapped_request = self
                    .client
                    .get(&wrapped)
                    .header(reqwest::header::RANGE, "bytes=0-");
                for (name, value) in headers {
                    wrapped_request = wrapped_request.header(name, value);
                }
                let wrapped_response =
                    check_preflight_status(wrapped_request.send().await?).await?;
                let wrapped_seekable =
                    wrapped_response.status() == reqwest::StatusCode::PARTIAL_CONTENT;
                let wrapped_final = wrapped_response.url().clone();
                hubcloud::validate_playback_url(wrapped_final.as_str())?;
                let wrapped_type = wrapped_response
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                if is_rejected_content_type(&wrapped_type) {
                    let wrapped_bytes = crate::net::read_capped(wrapped_response, 64 * 1024)
                        .await
                        .unwrap_or_default();
                    let wrapped_lower =
                        String::from_utf8_lossy(&wrapped_bytes).to_ascii_lowercase();
                    if body_reports_expired(&wrapped_lower) {
                        return Err(FourKHdHubError::NoPlayableMirror(
                            "upstream mirror reported expired or quota-exceeded file link".into(),
                        ));
                    }
                    return Err(FourKHdHubError::NoPlayableMirror(format!(
                        "invalid wrapped media content type: {wrapped_type}"
                    )));
                }
                validate_media_response(wrapped_response, &wrapped_type).await?;
                return Ok((wrapped_final.to_string(), wrapped_seekable));
            }
            validate_media_response(response, &content_type).await?;
            // Cloudflare workers.dev Drive proxies rotate service accounts per
            // request; a quota-exhausted file can succeed ~10% of the time on a
            // single probe then immediately 403 once the player opens it. Verify
            // a second offset before declaring a workers.dev link playable.
            if final_url
                .host_str()
                .is_some_and(|h| h.to_ascii_lowercase().ends_with(".workers.dev"))
            {
                let mut confirm = self
                    .client
                    .get(final_url.as_str())
                    .header(reqwest::header::RANGE, "bytes=262144-");
                for (name, value) in headers {
                    confirm = confirm.header(name, value);
                }
                let confirm_resp = check_preflight_status(confirm.send().await?).await?;
                let confirm_ct = confirm_resp
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                if is_rejected_content_type(&confirm_ct) {
                    return Err(FourKHdHubError::NoPlayableMirror(
                        "workers.dev mirror failed stability confirmation".into(),
                    ));
                }
            }
            Ok((final_url.to_string(), is_seekable))
        };

        tokio::time::timeout(std::time::Duration::from_millis(8000), probe)
            .await
            .map_err(|_| {
                FourKHdHubError::NoPlayableMirror("mirror preflight probe timed out (8s)".into())
            })?
    }

    async fn fetch_text(&self, url: Url) -> Result<String, FourKHdHubError> {
        let response = self.client.get(url).send().await?.error_for_status()?;
        crate::net::read_capped_text(response, 8 * 1024 * 1024)
            .await
            .map_err(FourKHdHubError::Parse)
    }

    fn provider_url(&self, id: &str) -> Result<Url, FourKHdHubError> {
        let url = self
            .base_url
            .join(id.trim_start_matches('/'))
            .map_err(|_| FourKHdHubError::InvalidUrl(id.to_string()))?;
        if url.host_str() != self.base_url.host_str() {
            return Err(FourKHdHubError::InvalidUrl(id.to_string()));
        }
        Ok(url)
    }
}

fn body_reports_expired(body_lower: &str) -> bool {
    [
        "failed to extract link",
        "token expired",
        "file not found",
        "404 not found",
        "link has expired",
        "expired",
        "access denied",
        "downloadquotaexceeded",
        "generate link again",
    ]
    .iter()
    .any(|p| body_lower.contains(p))
}

fn build_client() -> reqwest::Client {
    crate::net::build_http_client(|| {
        crate::net::http_client_builder()
            .timeout(std::time::Duration::from_secs(20))
            .connect_timeout(std::time::Duration::from_secs(5))
            .user_agent(BROWSER_UA)
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                if attempt.previous().len() >= 5 {
                    attempt.error("too many redirects")
                } else if !crate::proxy::is_safe_proxy_url(attempt.url().as_str())
                    || (attempt.url().scheme() == "http"
                        && attempt
                            .previous()
                            .last()
                            .is_some_and(|u| u.scheme() == "https"))
                {
                    attempt.stop()
                } else {
                    attempt.follow()
                }
            }))
    })
}

const MIN_MEDIA_BYTES: u64 = 64 * 1024;

fn canonical_mirror_key(raw_url: &str) -> String {
    let Ok(parsed) = Url::parse(raw_url) else {
        return raw_url.to_string();
    };
    let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
    let is_presigned_object = host.ends_with(".r2.cloudflarestorage.com")
        || host.ends_with(".r2.dev")
        || parsed
            .query()
            .is_some_and(|q| q.contains("X-Amz-Signature") || q.contains("X-Amz-Algorithm"));
    if is_presigned_object {
        format!("{}://{}{}", parsed.scheme(), host, parsed.path())
    } else {
        raw_url.to_string()
    }
}

fn is_rejected_content_type(ct_lower: &str) -> bool {
    ct_lower.starts_with("text/")
        || ct_lower.starts_with("image/")
        || ct_lower.contains("text/html")
        || ct_lower.contains("text/plain")
        || ct_lower.contains("application/zip")
        || ct_lower.contains("application/json")
        || ct_lower.contains("application/xml")
        || ct_lower.contains("application/xhtml")
}

fn parse_content_range_total_u64(header_val: &str) -> Option<u64> {
    let (_, total_str) = header_val.trim().split_once('/')?;
    total_str.trim().parse::<u64>().ok()
}

fn looks_like_text_error_payload(bytes: &[u8]) -> bool {
    let trimmed = bytes
        .iter()
        .skip_while(|&&b| b.is_ascii_whitespace())
        .take(512)
        .copied()
        .collect::<Vec<u8>>();
    if trimmed.is_empty() {
        return false;
    }
    let lower = String::from_utf8_lossy(&trimmed).to_ascii_lowercase();
    lower.starts_with("<!doctype")
        || lower.starts_with("<html")
        || lower.starts_with("<?xml")
        || lower.starts_with("<error")
        || (lower.starts_with('{') && (lower.contains("\"error\"") || body_reports_expired(&lower)))
}

async fn check_preflight_status(
    response: reqwest::Response,
) -> Result<reqwest::Response, FourKHdHubError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(FourKHdHubError::NoPlayableMirror(
            "upstream mirror rate limited (HTTP 429)".into(),
        ));
    }
    if status == reqwest::StatusCode::FORBIDDEN {
        let body = crate::net::read_capped(response, 4096)
            .await
            .unwrap_or_default();
        let lower = String::from_utf8_lossy(&body).to_ascii_lowercase();
        if body_reports_expired(&lower) {
            return Err(FourKHdHubError::NoPlayableMirror(
                "upstream mirror quota exceeded (HTTP 403)".into(),
            ));
        }
        return Err(FourKHdHubError::NoPlayableMirror(
            "upstream mirror returned HTTP 403".into(),
        ));
    }
    Err(FourKHdHubError::NoPlayableMirror(format!(
        "upstream mirror returned HTTP {}",
        status.as_u16()
    )))
}

async fn validate_media_response(
    mut response: reqwest::Response,
    content_type_lower: &str,
) -> Result<(), FourKHdHubError> {
    let total_size = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_range_total_u64)
        .or_else(|| {
            (response.status() == reqwest::StatusCode::OK)
                .then(|| response.content_length())
                .flatten()
        });
    if let Some(size) = total_size
        && size < MIN_MEDIA_BYTES
    {
        return Err(FourKHdHubError::NoPlayableMirror(format!(
            "mirror response too small to be video ({size} bytes)"
        )));
    }
    if content_type_lower.is_empty() || content_type_lower.contains("octet-stream") {
        if let Ok(Ok(Some(chunk))) =
            tokio::time::timeout(std::time::Duration::from_secs(2), response.chunk()).await
            && looks_like_text_error_payload(&chunk)
        {
            return Err(FourKHdHubError::NoPlayableMirror(
                "mirror returned non-media error payload".into(),
            ));
        }
    }
    Ok(())
}

async fn hubcloud_fetch(
    client: &reqwest::Client,
    mirror_url: &str,
    mirror_label: &str,
    mirror_headers: &[(String, String)],
    intent: ResolutionIntent,
    visited_hubcloud: &std::sync::Mutex<std::collections::HashSet<String>>,
) -> Result<Vec<(String, String, Vec<(String, String)>)>, FourKHdHubError> {
    let fetch = async {
        if mirror_url.contains("hubcloud.") {
            hubcloud::resolve_with_dedup(client, mirror_url, intent, visited_hubcloud).await
        } else if mirror_url.contains("hubdrive.") {
            hubcloud::resolve_hubdrive_with_dedup(client, mirror_url, intent, visited_hubcloud)
                .await
        } else if mirror_url.contains("greenmotors.")
            || mirror_url.contains("greenmountmotors.")
            || mirror_url.contains("gadgetsweb.")
        {
            hubcloud::resolve_greenmotors_with_dedup(client, mirror_url, intent, visited_hubcloud)
                .await
        } else if mirror_url.contains("hblinks.") {
            hubcloud::resolve_hblinks_with_dedup(client, mirror_url, intent, visited_hubcloud).await
        } else {
            hubcloud::validate_playback_url(mirror_url)
                .map(|url| vec![(url, mirror_label.to_string(), mirror_headers.to_vec())])
        }
    };
    tokio::time::timeout(std::time::Duration::from_millis(5000), fetch)
        .await
        .map_err(|_| FourKHdHubError::NoPlayableMirror("mirror resolver timed out".into()))
        .and_then(|res| res)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_non_fourkhdhub_release() {
        let client = FourKHdHubClient::new().expect("client creation");
        let release = Release {
            provider: ProviderKind::MovieBox,
            filename: "test.mkv".into(),
            quality: None,
            codec: None,
            language: None,
            size_bytes: None,
            season: None,
            episode: None,
            mirrors: Vec::new(),
            resource_id: None,
        };
        assert!(
            client
                .resolve_release(&release, ResolutionIntent::Playback)
                .await
                .is_err()
        );
    }

    #[test]
    fn validates_provider_url_host_matching() {
        let client = FourKHdHubClient::new().expect("client creation");
        assert!(client.provider_url("movie/inception-2010").is_ok());
        assert!(client.provider_url("https://evil.com/movie").is_err());
    }

    #[tokio::test]
    async fn preflight_blocks_loopback_ssrf_and_prioritizes_seekable_mirrors() {
        let client = FourKHdHubClient::new().expect("client");
        assert!(
            client
                .preflight("http://127.0.0.1:8080/video.mkv", &[])
                .await
                .is_err()
        );

        let mut candidates = [
            (
                false,
                0_u8,
                "https://r2.dev/unseekable.mkv",
                "10Gbps Server",
            ),
            (false, 4_u8, "https://workers.dev/quota.mkv", "HubCloud"),
            (
                true,
                1_u8,
                "https://pixeldrain.dev/seekable.mkv",
                "PixelDrain",
            ),
        ];
        candidates.sort_by_key(|(is_seekable, score, _, _)| (!*is_seekable, *score));
        assert_eq!(candidates[0].2, "https://pixeldrain.dev/seekable.mkv");
        assert_eq!(candidates[1].2, "https://r2.dev/unseekable.mkv");
        assert_eq!(candidates[2].2, "https://workers.dev/quota.mkv");
    }

    #[test]
    fn canonical_mirror_key_dedups_presigned_r2_signatures() {
        let a = "https://89849b04.r2.cloudflarestorage.com/hub/59263a?X-Amz-Date=20261218T061338Z&X-Amz-Signature=aaa";
        let b = "https://89849b04.r2.cloudflarestorage.com/hub/59263a?X-Amz-Date=20261218T061340Z&X-Amz-Signature=bbb";
        assert_eq!(canonical_mirror_key(a), canonical_mirror_key(b));

        let g1 = "https://hubcloud.mov/re/gpdl.php/?id=111";
        let g2 = "https://hubcloud.mov/re/gpdl.php/?id=222";
        assert_ne!(canonical_mirror_key(g1), canonical_mirror_key(g2));
    }

    #[test]
    fn rejects_non_media_types_and_disguised_error_payloads() {
        assert!(is_rejected_content_type("application/json; charset=utf-8"));
        assert!(is_rejected_content_type("application/xml"));
        assert!(is_rejected_content_type("text/html; charset=utf-8"));
        assert!(!is_rejected_content_type("video/x-matroska"));
        assert!(!is_rejected_content_type("application/octet-stream"));

        assert!(looks_like_text_error_payload(
            br#"{"error":{"code":403,"reason":"downloadQuotaExceeded"}}"#
        ));
        assert!(looks_like_text_error_payload(
            br#"<?xml version="1.0"?><Error><Code>ServiceUnavailable</Code></Error>"#
        ));
        assert!(looks_like_text_error_payload(b"<!DOCTYPE html><html>"));
        assert!(!looks_like_text_error_payload(b"\x1a\x45\xdf\xa3matroska"));
        assert_eq!(
            parse_content_range_total_u64("bytes 0-8191/8403900327"),
            Some(8_403_900_327)
        );
    }
}
