use super::parser;
use crate::providers::models::{CatalogItem, MediaDetails, ProviderError, Release};
use reqwest::Url;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DEFAULT_BASE_URL: &str = "https://new18.hdhub4u.cl/";
const VEGA_URLS_ENDPOINT: &str =
    "https://raw.githubusercontent.com/Zenda-Cross/vega-providers/refs/heads/main/urls.json";
const PINGORA_SEARCH_URL: &str = "https://search.pingora.fyi/collections/post/documents/search";
const BROWSER_UA: &str = crate::net::DEFAULT_BROWSER_USER_AGENT;
const HDB_COOKIE: &str = "xla=s4t";

#[derive(thiserror::Error, Debug)]
pub enum HdHub4uError {
    #[error("network error: {0}")]
    Network(#[from] reqwest::Error),
    #[error("invalid provider URL: {0}")]
    InvalidUrl(String),
    #[error("parse error: {0}")]
    Parse(String),
}

impl From<HdHub4uError> for ProviderError {
    fn from(err: HdHub4uError) -> Self {
        match err {
            HdHub4uError::Network(e) => ProviderError::Network(e.to_string()),
            HdHub4uError::InvalidUrl(e) => ProviderError::Parsing(e),
            HdHub4uError::Parse(e) => ProviderError::Parsing(e),
        }
    }
}

type PageCache = Arc<Mutex<Option<(String, Instant, String)>>>;
type BaseUrlCache = Arc<Mutex<Option<(Url, Instant)>>>;

#[derive(Clone)]
pub struct HdHub4uClient {
    client: reqwest::Client,
    override_base: Option<Url>,
    base_cache: BaseUrlCache,
    page_cache: PageCache,
}

impl Default for HdHub4uClient {
    fn default() -> Self {
        Self::new()
    }
}

impl HdHub4uClient {
    pub fn new() -> Self {
        let override_base = std::env::var("MOVIEBOX_HDHUB4U_URL")
            .ok()
            .and_then(|raw| normalize_base_url(&raw));
        Self {
            client: build_client(),
            override_base,
            base_cache: Arc::new(Mutex::new(None)),
            page_cache: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_base_url(base: &str) -> Result<Self, HdHub4uError> {
        let parsed =
            normalize_base_url(base).ok_or_else(|| HdHub4uError::InvalidUrl(base.to_string()))?;
        Ok(Self {
            client: build_client(),
            override_base: Some(parsed),
            base_cache: Arc::new(Mutex::new(None)),
            page_cache: Arc::new(Mutex::new(None)),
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
                    val.get("hdhub")
                        .and_then(|v| v.get("url"))
                        .and_then(|u| u.as_str())
                        .and_then(normalize_base_url)
                } else {
                    None
                }
            }
            _ => None,
        }
        .unwrap_or_else(|| Url::parse(DEFAULT_BASE_URL).expect("valid default HDHub4u URL"));

        if let Ok(mut guard) = self.base_cache.lock() {
            *guard = Some((resolved.clone(), Instant::now()));
        }
        resolved
    }

    pub async fn search(&self, query: &str, page: usize) -> Result<Vec<CatalogItem>, HdHub4uError> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        let base_url = self.resolve_base_url().await;
        let page_num = page.max(1);
        let today = utc_date_yyyymmdd();
        let mut url = Url::parse(PINGORA_SEARCH_URL)
            .map_err(|_| HdHub4uError::InvalidUrl(PINGORA_SEARCH_URL.to_string()))?;
        url.query_pairs_mut()
            .append_pair("q", trimmed)
            .append_pair("query_by", "post_title,category,stars,director,imdb_id")
            .append_pair("query_by_weights", "4,2,2,2,4")
            .append_pair("sort_by", "sort_by_date:desc")
            .append_pair("limit", "20")
            .append_pair("highlight_fields", "none")
            .append_pair("use_cache", "true")
            .append_pair("page", &page_num.to_string())
            .append_pair("analytics_tag", &today);

        let referer = base_url.as_str().to_string();
        let resp = self
            .client
            .get(url)
            .header(reqwest::header::COOKIE, HDB_COOKIE)
            .header(reqwest::header::REFERER, referer)
            .header(reqwest::header::ACCEPT, "application/json, text/plain, */*")
            .send()
            .await?
            .error_for_status()?;
        let body = crate::net::read_capped_text(resp, 4 * 1024 * 1024)
            .await
            .map_err(HdHub4uError::Parse)?;
        parser::parse_pingora_search(&body)
    }

    async fn fetch_cached_page(&self, id: &str) -> Result<(Url, String), HdHub4uError> {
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
            .header(reqwest::header::COOKIE, HDB_COOKIE)
            .header(reqwest::header::REFERER, "https://google.com")
            .send()
            .await?
            .error_for_status()?;
        let html = crate::net::read_capped_text(resp, 8 * 1024 * 1024)
            .await
            .map_err(HdHub4uError::Parse)?;

        if let Ok(mut lock) = self.page_cache.lock() {
            *lock = Some((key, Instant::now(), html.clone()));
        }
        Ok((page_url, html))
    }

    pub async fn details(&self, id: &str) -> Result<MediaDetails, HdHub4uError> {
        let (page_url, html) = self.fetch_cached_page(id).await?;
        parser::parse_details(id, &page_url, &html)
    }

    pub async fn releases(
        &self,
        id: &str,
        season: usize,
        episode: usize,
    ) -> Result<Vec<Release>, HdHub4uError> {
        let (page_url, html) = self.fetch_cached_page(id).await?;
        parser::parse_releases(&page_url, &html, season, episode)
    }

    fn provider_url(&self, base_url: &Url, id: &str) -> Result<Url, HdHub4uError> {
        let trimmed = id.trim();
        let url = if trimmed.starts_with("https://") {
            Url::parse(trimmed).map_err(|_| HdHub4uError::InvalidUrl(id.to_string()))?
        } else {
            base_url
                .join(trimmed.trim_start_matches('/'))
                .map_err(|_| HdHub4uError::InvalidUrl(id.to_string()))?
        };
        if url.scheme() != "https" || !crate::proxy::is_safe_proxy_url(url.as_str()) {
            return Err(HdHub4uError::InvalidUrl(id.to_string()));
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

fn utc_date_yyyymmdd() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let days = (secs / 86_400) as i64 + 719_468;
    let era = days.div_euclid(146_097);
    let doe = days.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}

fn build_client() -> reqwest::Client {
    crate::net::build_http_client(|| {
        crate::net::http_client_builder()
            .timeout(Duration::from_secs(20))
            .connect_timeout(Duration::from_secs(6))
            .user_agent(BROWSER_UA)
    })
}
