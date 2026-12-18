use super::client::MoviesDriveError;
use crate::providers::models::{
    CatalogItem, Episode, MediaDetails, MediaType, ProviderKind, ProviderMediaId, Release, Season,
    SourceMirror, parse_size_bytes,
};
use reqwest::Url;
use scraper::{Html, Selector};
use serde::Deserialize;
use std::collections::{BTreeSet, HashSet};
use std::sync::LazyLock;

static SEL_META_OG_TITLE: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse(r#"meta[property="og:title"]"#).unwrap());
static SEL_META_OG_IMAGE: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse(r#"meta[property="og:image"]"#).unwrap());
static SEL_META_OG_DESC: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse(r#"meta[property="og:description"]"#).unwrap());
static SEL_H1: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("h1.entry-title, h1.page-title, h1").unwrap());
static SEL_TITLE: LazyLock<Selector> = LazyLock::new(|| Selector::parse("title").unwrap());
static SEL_CONTENT: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse(".entry-content, .page-body, main, article, body").unwrap());
static SEL_LINKS: LazyLock<Selector> = LazyLock::new(|| Selector::parse("a[href]").unwrap());
static SEL_ARCHIVE_FLOW: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("h2, h3, h4, h5, h6, p, a[href]").unwrap());

#[derive(Debug, Clone)]
pub struct ArchiveLink {
    pub url: String,
    pub label: String,
    pub quality: Option<String>,
    pub codec: Option<String>,
    pub size_bytes: Option<u64>,
    pub is_single_episode: bool,
    pub is_zip: bool,
}

#[derive(Debug, Deserialize)]
struct SearchResponse {
    #[serde(default)]
    hits: Vec<SearchHit>,
}

#[derive(Debug, Deserialize)]
struct SearchHit {
    document: Option<SearchDoc>,
}

#[derive(Debug, Deserialize)]
struct SearchDoc {
    #[serde(default)]
    post_title: String,
    #[serde(default)]
    permalink: String,
    #[serde(default)]
    post_thumbnail: String,
    #[serde(default)]
    category: Vec<String>,
}

pub fn parse_search_json(body: &str) -> Result<Vec<CatalogItem>, MoviesDriveError> {
    let parsed: SearchResponse =
        serde_json::from_str(body).map_err(|e| MoviesDriveError::Parse(e.to_string()))?;
    let mut items = Vec::new();
    let mut seen = HashSet::new();

    for hit in parsed.hits {
        let Some(doc) = hit.document else {
            continue;
        };
        let raw_title = clean_title(&doc.post_title);
        let permalink = normalize_permalink(&doc.permalink);
        if raw_title.is_empty() || permalink.is_empty() || !seen.insert(permalink.clone()) {
            continue;
        }
        let media_type = detect_media_type(&raw_title, &doc.category);
        let year = extract_year(&raw_title);
        let poster_url = non_empty_http(&doc.post_thumbnail);
        let season_count = if media_type == MediaType::Series {
            extract_season_number(&raw_title).or(Some(1))
        } else {
            None
        };

        items.push(CatalogItem {
            id: ProviderMediaId {
                provider: ProviderKind::MoviesDrive,
                value: permalink,
            },
            title: short_display_title(&raw_title),
            media_type,
            year,
            poster_url,
            season_count,
        });
    }
    Ok(items)
}

pub fn extract_page_title(html: &str) -> String {
    let doc = Html::parse_document(html);
    doc.select(&SEL_H1)
        .next()
        .map(|el| clean_title(&el.text().collect::<Vec<_>>().join(" ")))
        .filter(|s| !s.is_empty())
        .or_else(|| {
            doc.select(&SEL_META_OG_TITLE)
                .next()
                .and_then(|el| el.value().attr("content"))
                .map(clean_title)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            doc.select(&SEL_TITLE)
                .next()
                .map(|el| clean_title(&el.text().collect::<Vec<_>>().join(" ")))
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_default()
}

pub fn parse_details(id: &str, html: &str) -> Result<MediaDetails, MoviesDriveError> {
    let doc = Html::parse_document(html);
    let raw_title = extract_page_title(html);
    if raw_title.is_empty() {
        return Err(MoviesDriveError::Parse("MoviesDrive title missing".into()));
    }
    let title = short_display_title(&raw_title);
    let year = extract_year(&raw_title);
    let poster_url = doc
        .select(&SEL_META_OG_IMAGE)
        .next()
        .and_then(|el| el.value().attr("content"))
        .and_then(non_empty_http);
    let description = doc
        .select(&SEL_META_OG_DESC)
        .next()
        .and_then(|el| el.value().attr("content"))
        .map(normalize_whitespace)
        .filter(|s| !s.is_empty());

    let lower = raw_title.to_ascii_lowercase();
    let html_lower = html.to_ascii_lowercase();
    let is_series = lower.contains("season ")
        || lower.contains("series")
        || html_lower.contains("single episode");
    let season_num = extract_season_number(&raw_title).unwrap_or(1);

    let seasons = if is_series {
        vec![Season {
            number: season_num,
            episodes: vec![Episode {
                season: season_num,
                number: 1,
                title: Some("Episode 1".to_string()),
                overview: None,
            }],
        }]
    } else {
        Vec::new()
    };

    let languages = extract_languages(&raw_title);
    let audios = (!languages.is_empty()).then(|| languages.join(" | "));

    Ok(MediaDetails {
        id: ProviderMediaId {
            provider: ProviderKind::MoviesDrive,
            value: id.to_string(),
        },
        title,
        media_type: if is_series {
            MediaType::Series
        } else {
            MediaType::Movie
        },
        year,
        description,
        tagline: None,
        imdb_rating: None,
        director: None,
        stars: None,
        prints: None,
        audios,
        poster_url,
        duration: None,
        genres: Vec::new(),
        seasons,
        dubs: Vec::new(),
    })
}

pub fn extract_archive_links(page_url: &Url, html: &str) -> Vec<ArchiveLink> {
    let doc = Html::parse_document(html);
    let container = doc.select(&SEL_CONTENT).next();
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    let links: Vec<_> = match container {
        Some(c) => c.select(&SEL_LINKS).collect(),
        None => doc.select(&SEL_LINKS).collect(),
    };

    for el in links {
        let Some(href) = el.value().attr("href") else {
            continue;
        };
        let Ok(url) = page_url.join(href.trim()) else {
            continue;
        };
        if url.scheme() != "https" {
            continue;
        }
        let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
        let path = url.path().to_ascii_lowercase();
        let is_archive = (host.contains("mdrive.") && path.contains("/archive/"))
            || host.contains("hubcloud.")
            || host.contains("hubdrive.");
        if !is_archive {
            continue;
        }
        let label = normalize_whitespace(&el.text().collect::<Vec<_>>().join(" "));
        let label_lower = label.to_ascii_lowercase();
        let is_zip = label_lower.contains("zip") || label_lower.contains("batch");
        let is_single_episode = label_lower.contains("single episode")
            || label_lower.contains("episode")
            || label_lower.contains("ep ");
        if !seen.insert(url.to_string()) {
            continue;
        }
        out.push(ArchiveLink {
            url: url.to_string(),
            quality: parse_quality(&label),
            codec: parse_codec(&label),
            size_bytes: parse_size_bytes(&label),
            label,
            is_single_episode,
            is_zip,
        });
    }
    // Prefer higher resolution archives first so capped concurrent fetching keeps 4K/1080p/720p!
    out.sort_by(|a, b| {
        quality_rank(b.quality.as_deref())
            .cmp(&quality_rank(a.quality.as_deref()))
            .then_with(|| b.size_bytes.unwrap_or(0).cmp(&a.size_bytes.unwrap_or(0)))
    });
    out
}

pub fn collect_episode_numbers(archives: &[(ArchiveLink, String)]) -> Vec<usize> {
    let mut nums = BTreeSet::new();
    for (_, html) in archives {
        let doc = Html::parse_document(html);
        for el in doc.select(&SEL_ARCHIVE_FLOW) {
            let text = normalize_whitespace(&el.text().collect::<Vec<_>>().join(" "));
            if let Some(ep) = extract_ep_heading(&text) {
                nums.insert(ep);
            }
        }
    }
    nums.into_iter().collect()
}

pub fn parse_movie_releases_from_archives(
    archives: &[(ArchiveLink, String)],
    display_title: &str,
    default_lang: Option<&str>,
) -> Vec<Release> {
    let mut releases = Vec::new();
    let mut seen_urls = HashSet::new();

    for (archive, html) in archives {
        // Direct HubCloud/HubDrive link already on the main page
        if archive.url.contains("hubcloud.") || archive.url.contains("hubdrive.") {
            if seen_urls.insert(archive.url.clone()) {
                releases.push(make_release(
                    display_title,
                    &archive.label,
                    archive.quality.clone(),
                    archive.codec.clone(),
                    default_lang,
                    archive.size_bytes,
                    None,
                    None,
                    &archive.url,
                ));
            }
            continue;
        }

        let mirrors = extract_hubcloud_mirrors(html);
        if mirrors.is_empty() {
            continue;
        }
        let primary_url = mirrors[0].resolver_url.clone();
        if !seen_urls.insert(primary_url) {
            continue;
        }
        let filename = if !archive.label.is_empty() {
            format!("{display_title} — {}", archive.label)
        } else {
            display_title.to_string()
        };
        releases.push(Release {
            provider: ProviderKind::MoviesDrive,
            filename,
            quality: archive.quality.clone(),
            codec: archive.codec.clone(),
            language: default_lang.map(str::to_string),
            size_bytes: archive.size_bytes,
            season: None,
            episode: None,
            mirrors,
            resource_id: None,
        });
    }

    releases.sort_by(|a, b| {
        b.resolution_u64()
            .cmp(&a.resolution_u64())
            .then_with(|| b.size_bytes.unwrap_or(0).cmp(&a.size_bytes.unwrap_or(0)))
    });
    releases
}

pub fn parse_series_releases_from_archives(
    archives: &[(ArchiveLink, String)],
    display_title: &str,
    default_lang: Option<&str>,
    season: usize,
    episode: usize,
) -> Vec<Release> {
    let mut releases = Vec::new();
    let mut seen_urls = HashSet::new();

    for (archive, html) in archives {
        let doc = Html::parse_document(html);
        let mut current_ep: Option<usize> = None;
        let mut ep_heading_text = String::new();
        let mut ep_mirrors: Vec<SourceMirror> = Vec::new();

        for el in doc.select(&SEL_ARCHIVE_FLOW) {
            let tag = el.value().name();
            let text = normalize_whitespace(&el.text().collect::<Vec<_>>().join(" "));
            if tag != "a" {
                if let Some(ep) = extract_ep_heading(&text) {
                    current_ep = Some(ep);
                    if ep == episode {
                        ep_heading_text = text;
                    }
                }
                continue;
            }
            if current_ep != Some(episode) {
                continue;
            }
            let Some(href) = el.value().attr("href") else {
                continue;
            };
            if let Some(mirror) = parse_mirror_href(href)
                && !ep_mirrors
                    .iter()
                    .any(|m| m.resolver_url == mirror.resolver_url)
            {
                ep_mirrors.push(mirror);
            }
        }

        if ep_mirrors.is_empty() {
            continue;
        }
        let primary_url = ep_mirrors[0].resolver_url.clone();
        if !seen_urls.insert(primary_url) {
            continue;
        }
        let quality = parse_quality(&ep_heading_text).or_else(|| archive.quality.clone());
        let codec = parse_codec(&ep_heading_text).or_else(|| archive.codec.clone());
        let size_bytes = parse_size_bytes(&ep_heading_text).or(archive.size_bytes);
        let suffix = if !ep_heading_text.is_empty() {
            ep_heading_text
        } else {
            archive.label.clone()
        };
        let filename = format!("{display_title} S{season:02}E{episode:02} — {suffix}");

        releases.push(Release {
            provider: ProviderKind::MoviesDrive,
            filename,
            quality,
            codec,
            language: default_lang.map(str::to_string),
            size_bytes,
            season: Some(season),
            episode: Some(episode),
            mirrors: ep_mirrors,
            resource_id: None,
        });
    }

    releases.sort_by(|a, b| {
        b.resolution_u64()
            .cmp(&a.resolution_u64())
            .then_with(|| b.size_bytes.unwrap_or(0).cmp(&a.size_bytes.unwrap_or(0)))
    });
    releases
}

#[allow(clippy::too_many_arguments)]
fn make_release(
    display_title: &str,
    label: &str,
    quality: Option<String>,
    codec: Option<String>,
    default_lang: Option<&str>,
    size_bytes: Option<u64>,
    season: Option<usize>,
    episode: Option<usize>,
    url: &str,
) -> Release {
    let filename = if !label.is_empty() {
        format!("{display_title} — {label}")
    } else {
        display_title.to_string()
    };
    let mirror_label = if url.contains("hubdrive.") {
        "HubDrive"
    } else {
        "HubCloud"
    };
    Release {
        provider: ProviderKind::MoviesDrive,
        filename,
        quality,
        codec,
        language: default_lang.map(str::to_string),
        size_bytes,
        season,
        episode,
        mirrors: vec![SourceMirror {
            label: mirror_label.to_string(),
            resolver_url: url.to_string(),
            headers: Vec::new(),
            direct_file: false,
        }],
        resource_id: None,
    }
}

fn extract_hubcloud_mirrors(html: &str) -> Vec<SourceMirror> {
    let doc = Html::parse_document(html);
    let mut mirrors = Vec::new();
    let mut seen = HashSet::new();
    for el in doc.select(&SEL_LINKS) {
        let Some(href) = el.value().attr("href") else {
            continue;
        };
        if let Some(m) = parse_mirror_href(href)
            && seen.insert(m.resolver_url.clone())
        {
            mirrors.push(m);
        }
    }
    mirrors
}

fn parse_mirror_href(href: &str) -> Option<SourceMirror> {
    let url = Url::parse(href.trim()).ok()?;
    if url.scheme() != "https" || !crate::proxy::is_safe_proxy_url(url.as_str()) {
        return None;
    }
    let host = url.host_str()?.to_ascii_lowercase();
    let label = if host.contains("hubcloud.") && url.path().starts_with("/drive/") {
        "HubCloud"
    } else if host.contains("hubdrive.") && url.path().starts_with("/file/") {
        "HubDrive"
    } else {
        return None;
    };
    Some(SourceMirror {
        label: label.to_string(),
        resolver_url: url.to_string(),
        headers: Vec::new(),
        direct_file: false,
    })
}

fn extract_ep_heading(text: &str) -> Option<usize> {
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("episode")
        .or_else(|| lower.strip_prefix("ep"))?;
    let rest = rest.trim_start_matches([' ', ':', '.', '-', '#']);
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse::<usize>().ok().filter(|&n| n > 0 && n < 2000)
}

pub fn short_display_title(raw: &str) -> String {
    let cleaned = clean_title(raw);
    if let Some(idx) = find_year_end(&cleaned) {
        let prefix = cleaned[..idx].trim();
        if prefix.len() >= 3 {
            return prefix.to_string();
        }
    }
    if let Some((head, _)) = cleaned.split_once('|') {
        let h = head.trim();
        if h.len() >= 3 {
            return h.to_string();
        }
    }
    cleaned
}

pub fn extract_languages_label(raw: &str) -> Option<String> {
    let langs = extract_languages(raw);
    if langs.is_empty() {
        None
    } else {
        Some(langs.join(" | "))
    }
}

fn clean_title(raw: &str) -> String {
    let filtered: String = raw
        .chars()
        .filter(|&c| !matches!(c as u32, 0xE000..=0xF8FF | 0xF0000..=0xFFFFD | 0x100000..=0x10FFFD))
        .collect();
    let mut s = filtered
        .replace("&#038;", "&")
        .replace("&amp;", "&")
        .replace("&#8211;", "–")
        .replace("&ndash;", "–")
        .replace("&#8217;", "'")
        .replace("&quot;", "\"");
    s = normalize_whitespace(&s);
    for suffix in ["- MoviesDrive", "– MoviesDrive", "| MoviesDrive"] {
        if let Some(stripped) = s.strip_suffix(suffix) {
            s = stripped.trim().to_string();
        }
    }
    if let Some(stripped) = s
        .strip_prefix("Download ")
        .or_else(|| s.strip_prefix("download "))
    {
        s = stripped.trim().to_string();
    }
    s
}

fn find_year_end(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len().saturating_sub(5) {
        if bytes[i] == b'('
            && bytes[i + 5] == b')'
            && bytes[i + 1..i + 5].iter().all(|b| b.is_ascii_digit())
        {
            let year: u16 = s[i + 1..i + 5].parse().ok()?;
            if (1920..=2099).contains(&year) {
                return Some(i + 6);
            }
        }
    }
    None
}

fn extract_year(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len().saturating_sub(5) {
        if bytes[i] == b'('
            && bytes[i + 5] == b')'
            && bytes[i + 1..i + 5].iter().all(|b| b.is_ascii_digit())
        {
            let year: u16 = s[i + 1..i + 5].parse().ok()?;
            if (1920..=2099).contains(&year) {
                return Some(year.to_string());
            }
        }
    }
    None
}

fn extract_season_number(s: &str) -> Option<usize> {
    let lower = s.to_ascii_lowercase();
    let idx = lower.find("season ")?;
    let rest = lower[idx + 7..].trim_start();
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse::<usize>().ok().filter(|&n| n > 0 && n < 100)
}

fn detect_media_type(title: &str, categories: &[String]) -> MediaType {
    let lower = title.to_ascii_lowercase();
    if lower.contains("season ")
        || lower.contains("series")
        || lower.contains("web-series")
        || lower.contains("complete")
    {
        return MediaType::Series;
    }
    for cat in categories {
        let c = cat.to_ascii_lowercase();
        if c.contains("series") || c.contains("tv show") || c.contains("season") {
            return MediaType::Series;
        }
    }
    MediaType::Movie
}

fn normalize_permalink(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(u) = Url::parse(trimmed) {
        u.path().to_string()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

fn parse_quality(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    if lower.contains("2160p") || lower.contains("4k") || lower.contains("uhd") {
        Some("4K".to_string())
    } else if lower.contains("1080p") {
        Some("1080p".to_string())
    } else if lower.contains("720p") {
        Some("720p".to_string())
    } else if lower.contains("480p") {
        Some("480p".to_string())
    } else {
        None
    }
}

fn quality_rank(q: Option<&str>) -> u8 {
    match q {
        Some("4K") => 4,
        Some("1080p") => 3,
        Some("720p") => 2,
        Some("480p") => 1,
        _ => 0,
    }
}

fn parse_codec(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    if lower.contains("hevc") || lower.contains("x265") || lower.contains("h.265") {
        Some("HEVC".to_string())
    } else if lower.contains("av1") {
        Some("AV1".to_string())
    } else if lower.contains("x264") || lower.contains("h.264") || lower.contains("avc") {
        Some("H.264".to_string())
    } else {
        None
    }
}

fn extract_languages(text: &str) -> Vec<String> {
    let lower = text.to_ascii_lowercase();
    let mut langs = Vec::new();
    for (needle, label) in [
        ("hindi", "Hindi"),
        ("english", "English"),
        ("tamil", "Tamil"),
        ("telugu", "Telugu"),
        ("malayalam", "Malayalam"),
        ("kannada", "Kannada"),
        ("japanese", "Japanese"),
        ("korean", "Korean"),
    ] {
        if lower.contains(needle) {
            langs.push(label.to_string());
        }
    }
    langs
}

fn non_empty_http(raw: &str) -> Option<String> {
    let t = raw.trim();
    (t.starts_with("https://") || t.starts_with("http://")).then(|| t.to_string())
}

fn normalize_whitespace(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_moviesdrive_search_and_archives() {
        let json = r#"{
            "hits": [{
                "document": {
                    "post_title": "Inception (2010) BluRay [Hindi & English] 4K 1080p | Full Movie",
                    "permalink": "/inception-2010/",
                    "post_thumbnail": "https://image.tmdb.org/t/p/w500/x.jpg",
                    "category": ["2160p 4K", "Hollywood"]
                }
            }]
        }"#;
        let items = parse_search_json(json).expect("search json");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id.provider, ProviderKind::MoviesDrive);
        assert_eq!(items[0].title, "Inception (2010)");
        assert_eq!(items[0].media_type, MediaType::Movie);

        let page_url = Url::parse("https://new6.moviesdrive.cyou/inception-2010/").unwrap();
        let detail_html = r#"
        <html><body><div class="entry-content">
            <a href="https://mdrive.lol/archive/100/">4k 2160p MULTI SDR [12.5 GB]</a>
            <a href="https://mdrive.lol/archive/101/">1080p x264 [2.32 GB]</a>
            <a href="https://mdrive.lol/archive/102/">Zip [10 GB]</a>
        </div></body></html>"#;
        let archives = extract_archive_links(&page_url, detail_html);
        assert_eq!(archives.len(), 3);
        assert_eq!(archives[0].quality.as_deref(), Some("4K"));
        assert!(archives.iter().any(|a| a.is_zip));

        let arch_html = r#"<html><body>
            <a href="https://hubcloud.mov/drive/8wwk8xyu7jdyd0w">HubCloud</a>
            <a href="https://gdflix.vip/file/abc">GDFliX</a>
        </body></html>"#;
        let releases = parse_movie_releases_from_archives(
            &[(archives[0].clone(), arch_html.to_string())],
            "Inception (2010)",
            Some("Hindi | English"),
        );
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].quality.as_deref(), Some("4K"));
        assert_eq!(
            releases[0].mirrors[0].resolver_url,
            "https://hubcloud.mov/drive/8wwk8xyu7jdyd0w"
        );
    }

    #[test]
    fn parses_moviesdrive_series_episode_archive() {
        let arch = ArchiveLink {
            url: "https://mdrive.lol/archive/27045/".to_string(),
            label: "1080p HEVC Single Episode".to_string(),
            quality: Some("1080p".to_string()),
            codec: Some("HEVC".to_string()),
            size_bytes: None,
            is_single_episode: true,
            is_zip: false,
        };
        let html = r#"<html><body>
            <h5>EP01 – 1080p [648.16 MB]</h5>
            <h5><a href="https://hubcloud.mov/drive/ep1id">HubCloud</a></h5>
            <h5>EP02 – 1080p [618.31 MB]</h5>
            <h5><a href="https://hubcloud.mov/drive/ep2id">HubCloud</a></h5>
        </body></html>"#;
        let eps = collect_episode_numbers(&[(arch.clone(), html.to_string())]);
        assert_eq!(eps, vec![1, 2]);
        let ep2 = parse_series_releases_from_archives(
            &[(arch, html.to_string())],
            "Panchayat (Season 5)",
            Some("Hindi"),
            5,
            2,
        );
        assert_eq!(ep2.len(), 1);
        assert_eq!(ep2[0].episode, Some(2));
        assert_eq!(
            ep2[0].mirrors[0].resolver_url,
            "https://hubcloud.mov/drive/ep2id"
        );
    }
}
