use super::parser;
use crate::providers::models::{CatalogItem, MediaDetails, ProviderError, Release};
use futures::stream::{FuturesUnordered, StreamExt};
use reqwest::Url;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DEFAULT_BASE_URL: &str = "https://new6.moviesdrive.cyou/";
const VEGA_URLS_ENDPOINT: &str =
    "https://raw.githubusercontent.com/Zenda-Cross/vega-providers/refs/heads/main/urls.json";
const BROWSER_UA: &str = crate::net::DEFAULT_BROWSER_USER_AGENT;

#[derive(thiserror::Error, Debug)]
pub enum MoviesDriveError {
    #[error("network error: {0}")]
    Network(#[from] reqwest::Error),
    #[error("invalid provider URL: {0}")]
    InvalidUrl(String),
    #[error("parse error: {0}")]
    Parse(String),
}

impl From<MoviesDriveError> for ProviderError {
    fn from(err: MoviesDriveError) -> Self {
        match err {
            MoviesDriveError::Network(e) => ProviderError::Network(e.to_string()),
            MoviesDriveError::InvalidUrl(e) => ProviderError::Parsing(e),
            MoviesDriveError::Parse(e) => ProviderError::Parsing(e),
        }
    }
}

type PageCache = Arc<Mutex<Option<(String, Instant, String)>>>;
type ArchiveCache = Arc<Mutex<HashMap<String, (Instant, String)>>>;
type BaseUrlCache = Arc<Mutex<Option<(Url, Instant)>>>;

#[derive(Clone)]
pub struct MoviesDriveClient {
    client: reqwest::Client,
    override_base: Option<Url>,
    base_cache: BaseUrlCache,
    page_cache: PageCache,
    archive_cache: ArchiveCache,
}

impl Default for MoviesDriveClient {
    fn default() -> Self {
        Self::new()
    }
}

impl MoviesDriveClient {
    pub fn new() -> Self {
        let override_base = std::env::var("MOVIEBOX_MOVIESDRIVE_URL")
            .ok()
            .and_then(|raw| normalize_base_url(&raw));
        Self {
            client: build_client(),
            override_base,
            base_cache: Arc::new(Mutex::new(None)),
            page_cache: Arc::new(Mutex::new(None)),
            archive_cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_base_url(base: &str) -> Result<Self, MoviesDriveError> {
        let parsed = normalize_base_url(base)
            .ok_or_else(|| MoviesDriveError::InvalidUrl(base.to_string()))?;
        Ok(Self {
            client: build_client(),
            override_base: Some(parsed),
            base_cache: Arc::new(Mutex::new(None)),
            page_cache: Arc::new(Mutex::new(None)),
            archive_cache: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    async fn resolve_base_url(&self) -> Url {
        if let Some(forced) = &self.override_base {
            return forced.clone();
        }
        if let Ok(guard) = self.base_cache.lock()
            && let Some((url, ts)) = guard.as_ref()
            && ts.elapsed() < Duration::from_secs(3600)
        {
            return url.clone();
        }
        let fetched = tokio::time::timeout(
            Duration::from_secs(5),
            self.client.get(VEGA_URLS_ENDPOINT).send(),
        )
        .await;
        let resolved = match fetched {
            Ok(Ok(resp)) if resp.status().is_success() => {
                if let Ok(val) = resp.json::<serde_json::Value>().await {
                    val.get("drive")
                        .and_then(|v| v.get("url"))
                        .and_then(|u| u.as_str())
                        .and_then(normalize_base_url)
                } else {
                    None
                }
            }
            _ => None,
        }
        .unwrap_or_else(|| Url::parse(DEFAULT_BASE_URL).expect("valid default MoviesDrive URL"));

        if let Ok(mut guard) = self.base_cache.lock() {
            *guard = Some((resolved.clone(), Instant::now()));
        }
        resolved
    }

    pub async fn search(
        &self,
        query: &str,
        page: usize,
    ) -> Result<Vec<CatalogItem>, MoviesDriveError> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        let base_url = self.resolve_base_url().await;
        let mut url = base_url
            .join("search.php")
            .map_err(|_| MoviesDriveError::InvalidUrl("search.php".to_string()))?;
        url.query_pairs_mut()
            .append_pair("q", trimmed)
            .append_pair("page", &page.max(1).to_string());

        let referer = base_url
            .join("search.html")
            .map(|u| u.to_string())
            .unwrap_or_else(|_| base_url.to_string());
        let resp = self
            .client
            .get(url)
            .header(reqwest::header::REFERER, referer)
            .header(reqwest::header::ACCEPT, "application/json, text/plain, */*")
            .send()
            .await?
            .error_for_status()?;
        let body = crate::net::read_capped_text(resp, 4 * 1024 * 1024)
            .await
            .map_err(MoviesDriveError::Parse)?;
        parser::parse_search_json(&body)
    }

    async fn fetch_cached_page(&self, id: &str) -> Result<(Url, String), MoviesDriveError> {
        let base_url = self.resolve_base_url().await;
        let page_url = self.provider_url(&base_url, id)?;
        let key = page_url.as_str().to_string();
        if let Ok(lock) = self.page_cache.lock()
            && let Some((cached_key, ts, html)) = lock.as_ref()
            && cached_key == &key
            && ts.elapsed() < Duration::from_secs(60)
        {
            return Ok((page_url, html.clone()));
        }

        let resp = self
            .client
            .get(page_url.clone())
            .header(reqwest::header::REFERER, base_url.as_str())
            .send()
            .await?
            .error_for_status()?;
        let html = crate::net::read_capped_text(resp, 8 * 1024 * 1024)
            .await
            .map_err(MoviesDriveError::Parse)?;
        if let Ok(mut lock) = self.page_cache.lock() {
            *lock = Some((key, Instant::now(), html.clone()));
        }
        Ok((page_url, html))
    }

    async fn fetch_archive_pages(
        &self,
        referer: &str,
        archives: &[parser::ArchiveLink],
        limit: usize,
    ) -> Vec<(parser::ArchiveLink, String)> {
        let mut tasks = FuturesUnordered::new();
        for archive in archives.iter().take(limit).cloned() {
            let this = self.clone();
            let referer_owned = referer.to_string();
            tasks.push(async move {
                if let Ok(lock) = this.archive_cache.lock()
                    && let Some((ts, html)) = lock.get(&archive.url)
                    && ts.elapsed() < Duration::from_secs(600)
                {
                    return Some((archive, html.clone()));
                }
                if !crate::proxy::is_safe_proxy_url(&archive.url) {
                    return None;
                }
                let res = tokio::time::timeout(
                    Duration::from_secs(8),
                    this.client
                        .get(&archive.url)
                        .header(reqwest::header::REFERER, referer_owned)
                        .send(),
                )
                .await;
                let Ok(Ok(resp)) = res else {
                    return None;
                };
                if !resp.status().is_success() {
                    return None;
                }
                let Ok(html) = crate::net::read_capped_text(resp, 4 * 1024 * 1024).await else {
                    return None;
                };
                if let Ok(mut lock) = this.archive_cache.lock() {
                    if lock.len() >= 48 {
                        lock.clear();
                    }
                    lock.insert(archive.url.clone(), (Instant::now(), html.clone()));
                }
                Some((archive, html))
            });
        }

        let mut results = Vec::new();
        while let Some(item) = tasks.next().await {
            if let Some(pair) = item {
                results.push(pair);
            }
        }
        results
    }

    pub async fn details(&self, id: &str) -> Result<MediaDetails, MoviesDriveError> {
        let (page_url, html) = self.fetch_cached_page(id).await?;
        let mut details = parser::parse_details(id, &html)?;
        if details.media_type == crate::providers::models::MediaType::Series {
            let archives = parser::extract_archive_links(&page_url, &html);
            let single_ep_archives: Vec<_> = archives
                .into_iter()
                .filter(|a| a.is_single_episode)
                .collect();
            let fetched = self
                .fetch_archive_pages(page_url.as_str(), &single_ep_archives, 4)
                .await;
            let ep_nums = parser::collect_episode_numbers(&fetched);
            if !ep_nums.is_empty() {
                let season_num = details.seasons.first().map(|s| s.number).unwrap_or(1);
                details.seasons = vec![crate::providers::models::Season {
                    number: season_num,
                    episodes: ep_nums
                        .into_iter()
                        .map(|n| crate::providers::models::Episode {
                            season: season_num,
                            number: n,
                            title: Some(format!("Episode {n}")),
                            overview: None,
                        })
                        .collect(),
                }];
            }
        }
        Ok(details)
    }

    pub async fn releases(
        &self,
        id: &str,
        season: usize,
        episode: usize,
    ) -> Result<Vec<Release>, MoviesDriveError> {
        let (page_url, html) = self.fetch_cached_page(id).await?;
        let raw_title = parser::extract_page_title(&html);
        let display_title = parser::short_display_title(&raw_title);
        let default_lang = parser::extract_languages_label(&raw_title);
        let archives = parser::extract_archive_links(&page_url, &html);

        if episode > 0 {
            let ep_archives: Vec<_> = archives
                .iter()
                .filter(|a| a.is_single_episode)
                .cloned()
                .collect();
            let target_archives = if ep_archives.is_empty() {
                archives
            } else {
                ep_archives
            };
            let fetched = self
                .fetch_archive_pages(page_url.as_str(), &target_archives, 6)
                .await;
            return Ok(parser::parse_series_releases_from_archives(
                &fetched,
                &display_title,
                default_lang.as_deref(),
                season.max(1),
                episode,
            ));
        }

        let movie_archives: Vec<_> = archives.into_iter().filter(|a| !a.is_zip).collect();
        let fetched = self
            .fetch_archive_pages(page_url.as_str(), &movie_archives, 6)
            .await;
        Ok(parser::parse_movie_releases_from_archives(
            &fetched,
            &display_title,
            default_lang.as_deref(),
        ))
    }

    fn provider_url(&self, base_url: &Url, id: &str) -> Result<Url, MoviesDriveError> {
        let trimmed = id.trim();
        let url = if trimmed.starts_with("https://") {
            Url::parse(trimmed).map_err(|_| MoviesDriveError::InvalidUrl(id.to_string()))?
        } else {
            base_url
                .join(trimmed.trim_start_matches('/'))
                .map_err(|_| MoviesDriveError::InvalidUrl(id.to_string()))?
        };
        if url.scheme() != "https" || !crate::proxy::is_safe_proxy_url(url.as_str()) {
            return Err(MoviesDriveError::InvalidUrl(id.to_string()));
        }
        Ok(url)
    }
}

fn normalize_base_url(raw: &str) -> Option<Url> {
    let trimmed = raw.trim().trim_end_matches('/');
    let mut url = Url::parse(&format!("{trimmed}/")).ok()?;
    if url.scheme() != "https" {
        return None;
    }
    url.set_query(None);
    url.set_fragment(None);
    Some(url)
}

fn build_client() -> reqwest::Client {
    crate::net::build_http_client(|| {
        crate::net::http_client_builder()
            .timeout(Duration::from_secs(20))
            .connect_timeout(Duration::from_secs(6))
            .user_agent(BROWSER_UA)
    })
}
