use super::client::HdHub4uError;
use crate::providers::models::{
    CatalogItem, Episode, MediaDetails, MediaType, ProviderKind, ProviderMediaId, Release, Season,
    SourceMirror, parse_size_bytes,
};
use reqwest::Url;
use scraper::{Html, Selector};
use serde::Deserialize;
use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;

static SEL_META_OG_TITLE: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse(r#"meta[property="og:title"]"#).unwrap());
static SEL_META_OG_IMAGE: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse(r#"meta[property="og:image"]"#).unwrap());
static SEL_META_OG_DESC: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse(r#"meta[property="og:description"]"#).unwrap());
static SEL_H1: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("h1.page-title, h1.entry-title, h1").unwrap());
static SEL_TITLE: LazyLock<Selector> = LazyLock::new(|| Selector::parse("title").unwrap());
static SEL_CONTENT: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("main.page-body, .entry-content, article, body").unwrap());
static SEL_FLOW: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("h2, h3, h4, h5, h6, p, strong, a[href]").unwrap());
static SEL_LINKS: LazyLock<Selector> = LazyLock::new(|| Selector::parse("a[href]").unwrap());
static SEL_IMGS: LazyLock<Selector> = LazyLock::new(|| Selector::parse("img").unwrap());

#[derive(Debug, Deserialize)]
struct PingoraResponse {
    #[serde(default)]
    hits: Vec<PingoraHit>,
}

#[derive(Debug, Deserialize)]
struct PingoraHit {
    document: Option<PingoraDoc>,
}

#[derive(Debug, Deserialize)]
struct PingoraDoc {
    #[serde(default)]
    post_title: String,
    #[serde(default)]
    permalink: String,
    #[serde(default)]
    post_thumbnail: String,
    #[serde(default)]
    category: Vec<String>,
}

pub fn parse_pingora_search(body: &str) -> Result<Vec<CatalogItem>, HdHub4uError> {
    let parsed: PingoraResponse =
        serde_json::from_str(body).map_err(|e| HdHub4uError::Parse(e.to_string()))?;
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
                provider: ProviderKind::HdHub4u,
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

pub fn parse_details(id: &str, page_url: &Url, html: &str) -> Result<MediaDetails, HdHub4uError> {
    let doc = Html::parse_document(html);
    let raw_title = extract_page_title(&doc);
    if raw_title.is_empty() {
        return Err(HdHub4uError::Parse("HDHub4u page title missing".into()));
    }
    let title = short_display_title(&raw_title);
    let year = extract_year(&raw_title);
    let poster_url = doc
        .select(&SEL_META_OG_IMAGE)
        .next()
        .and_then(|el| el.value().attr("content"))
        .and_then(non_empty_http)
        .or_else(|| {
            doc.select(&SEL_CONTENT).next().and_then(|c| {
                c.select(&SEL_IMGS)
                    .filter_map(|i| {
                        i.value()
                            .attr("data-src")
                            .or_else(|| i.value().attr("src"))
                            .and_then(non_empty_http)
                    })
                    .find(|u| !u.to_ascii_lowercase().contains("logo"))
            })
        });
    let description = doc
        .select(&SEL_META_OG_DESC)
        .next()
        .and_then(|el| el.value().attr("content"))
        .map(normalize_whitespace)
        .filter(|s| !s.is_empty());

    let lower_title = raw_title.to_ascii_lowercase();
    let parsed_episodes = extract_series_episode_map(&doc, page_url);
    let is_series = !parsed_episodes.is_empty()
        || lower_title.contains("season ")
        || lower_title.contains("web series")
        || lower_title.contains("full series")
        || lower_title.contains("nf series");

    let season_num = extract_season_number(&raw_title).unwrap_or(1);
    let seasons = if is_series {
        let episodes: Vec<Episode> = if parsed_episodes.is_empty() {
            vec![Episode {
                season: season_num,
                number: 1,
                title: Some("Season Pack / Links".to_string()),
                overview: None,
            }]
        } else {
            parsed_episodes
                .keys()
                .map(|&ep_num| Episode {
                    season: season_num,
                    number: ep_num,
                    title: Some(format!("Episode {ep_num}")),
                    overview: None,
                })
                .collect()
        };
        vec![Season {
            number: season_num,
            episodes,
        }]
    } else {
        Vec::new()
    };

    let languages = extract_languages(&raw_title);
    let audios = (!languages.is_empty()).then(|| languages.join(" | "));
    let body_text = doc
        .select(&SEL_CONTENT)
        .next()
        .map(|el| el.text().collect::<Vec<_>>().join(" "))
        .unwrap_or_default();
    let imdb_rating = extract_imdb_rating(&body_text);
    let genres = extract_labeled_list(&body_text, "genre");
    let director_list = extract_labeled_list(&body_text, "director");
    let director = (!director_list.is_empty()).then(|| director_list.join(", "));
    let cast_list = extract_labeled_list(&body_text, "stars");
    let stars = (!cast_list.is_empty()).then(|| cast_list.join(", "));

    Ok(MediaDetails {
        id: ProviderMediaId {
            provider: ProviderKind::HdHub4u,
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
        imdb_rating,
        director,
        stars,
        prints: None,
        audios,
        poster_url,
        duration: None,
        genres,
        seasons,
        dubs: Vec::new(),
    })
}

pub fn parse_releases(
    page_url: &Url,
    html: &str,
    season: usize,
    episode: usize,
) -> Result<Vec<Release>, HdHub4uError> {
    let doc = Html::parse_document(html);
    let raw_title = extract_page_title(&doc);
    let display_title = short_display_title(&raw_title);
    let page_langs = extract_languages(&raw_title);
    let default_lang = if page_langs.is_empty() {
        None
    } else {
        Some(page_langs.join(" | "))
    };

    if episode > 0 {
        let ep_map = extract_series_episode_map(&doc, page_url);
        if let Some(entries) = ep_map.get(&episode) {
            let releases = build_releases_from_entries(
                entries,
                &display_title,
                default_lang.as_deref(),
                Some(season.max(1)),
                Some(episode),
            );
            if !releases.is_empty() {
                return Ok(releases);
            }
        }
    }

    // Movie links (or series fallback when only pack links exist)
    let entries = extract_movie_link_entries(&doc, page_url);
    let releases = build_releases_from_entries(
        &entries,
        &display_title,
        default_lang.as_deref(),
        (season > 0).then_some(season),
        (episode > 0).then_some(episode),
    );
    Ok(releases)
}

#[derive(Debug, Clone)]
struct ExtractedLink {
    url: String,
    label: String,
    quality: Option<String>,
    codec: Option<String>,
    size_bytes: Option<u64>,
    host_label: String,
}

fn build_releases_from_entries(
    entries: &[ExtractedLink],
    title: &str,
    default_lang: Option<&str>,
    season: Option<usize>,
    episode: Option<usize>,
) -> Vec<Release> {
    let mut releases = Vec::new();
    let mut seen_urls = HashSet::new();

    for entry in entries {
        if !seen_urls.insert(entry.url.clone()) {
            continue;
        }
        let ep_tag = match (season, episode) {
            (Some(s), Some(e)) => format!(" S{s:02}E{e:02}"),
            _ => String::new(),
        };
        let filename = if entry.label.len() >= 6 && !is_generic_button_text(&entry.label) {
            format!("{title}{ep_tag} — {}", entry.label)
        } else if let Some(q) = &entry.quality {
            format!("{title}{ep_tag} [{q}]")
        } else {
            format!("{title}{ep_tag}")
        };
        releases.push(Release {
            provider: ProviderKind::HdHub4u,
            filename,
            quality: entry.quality.clone(),
            codec: entry.codec.clone(),
            language: default_lang.map(str::to_string),
            size_bytes: entry.size_bytes,
            season,
            episode,
            mirrors: vec![SourceMirror {
                label: entry.host_label.clone(),
                resolver_url: entry.url.clone(),
                headers: Vec::new(),
                direct_file: false,
            }],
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

fn extract_movie_link_entries(doc: &Html, page_url: &Url) -> Vec<ExtractedLink> {
    let container = doc.select(&SEL_CONTENT).next();
    let mut out = Vec::new();
    let mut current_quality: Option<String> = None;
    let mut current_heading = String::new();
    let mut seen = HashSet::new();

    let elements: Vec<_> = match container {
        Some(c) => c.select(&SEL_FLOW).collect(),
        None => doc.select(&SEL_LINKS).collect(),
    };

    for el in elements {
        let tag = el.value().name();
        let text = normalize_whitespace(&el.text().collect::<Vec<_>>().join(" "));
        if tag != "a" {
            if let Some(q) = parse_quality(&text) {
                current_quality = Some(q);
                current_heading = text;
            }
            continue;
        }
        let Some(href) = el.value().attr("href") else {
            continue;
        };
        let Some(target) = resolve_supported_mirror_url(href, page_url) else {
            continue;
        };
        if !seen.insert(target.clone()) {
            continue;
        }
        let context = if !text.is_empty() && !is_generic_button_text(&text) {
            text.clone()
        } else {
            current_heading.clone()
        };
        let quality = parse_quality(&text).or_else(|| current_quality.clone());
        let codec = parse_codec(&context);
        let size_bytes = parse_size_bytes(&context);
        let host_label = classify_mirror_host(&target);
        out.push(ExtractedLink {
            url: target,
            label: context,
            quality,
            codec,
            size_bytes,
            host_label,
        });
    }
    out
}

fn extract_series_episode_map(doc: &Html, page_url: &Url) -> BTreeMap<usize, Vec<ExtractedLink>> {
    let mut episodes: BTreeMap<usize, Vec<ExtractedLink>> = BTreeMap::new();
    let Some(container) = doc.select(&SEL_CONTENT).next() else {
        return episodes;
    };

    let mut current_ep: Option<usize> = None;
    let mut section_quality: Option<String> = None;
    let mut current_quality: Option<String> = None;

    for el in container.select(&SEL_FLOW) {
        let tag = el.value().name();
        let text = normalize_whitespace(&el.text().collect::<Vec<_>>().join(" "));
        if tag != "a" {
            let lower = text.to_ascii_lowercase();
            if (lower.contains("episode") && (lower.contains("links") || lower.contains("index")))
                || lower.contains("single episode")
            {
                if extract_episode_number(&text).is_none() {
                    section_quality = parse_quality(&text);
                    current_quality = section_quality.clone();
                    current_ep = None;
                    continue;
                }
            }
            if let Some(ep) = extract_episode_number(&text) {
                current_ep = Some(ep);
                current_quality = parse_quality(&text).or_else(|| section_quality.clone());
            } else if let Some(q) = parse_quality(&text) {
                current_quality = Some(q);
            } else if matches!(tag, "h2" | "h3")
                && (lower.contains("storyline")
                    || lower.contains("review")
                    || lower.contains("screenshot")
                    || lower.contains("description"))
            {
                current_ep = None;
            }
            continue;
        }

        if let Some(ep) = extract_episode_number(&text) {
            current_ep = Some(ep);
            if let Some(q) = parse_quality(&text) {
                current_quality = Some(q);
            }
        }
        let Some(ep_num) = current_ep else {
            continue;
        };
        let Some(href) = el.value().attr("href") else {
            continue;
        };
        let Some(target) = resolve_supported_mirror_url(href, page_url) else {
            continue;
        };
        let quality = parse_quality(&text).or_else(|| current_quality.clone());
        let codec = parse_codec(&text);
        let size_bytes = parse_size_bytes(&text);
        let host_label = classify_mirror_host(&target);

        let list = episodes.entry(ep_num).or_default();
        if !list.iter().any(|e| e.url == target) {
            list.push(ExtractedLink {
                url: target,
                label: text,
                quality,
                codec,
                size_bytes,
                host_label,
            });
        }
    }

    episodes
}

fn resolve_supported_mirror_url(href: &str, page_url: &Url) -> Option<String> {
    let url = page_url.join(href.trim()).ok()?;
    if url.scheme() != "https" {
        return None;
    }
    let host = url.host_str()?.to_ascii_lowercase();
    let supported = host.contains("hubcloud.")
        || host.contains("hubdrive.")
        || host.contains("greenmotors.")
        || host.contains("greenmountmotors.")
        || host.contains("gadgetsweb.")
        || host.contains("hblinks.");
    if supported && crate::proxy::is_safe_proxy_url(url.as_str()) {
        Some(url.to_string())
    } else {
        None
    }
}

fn classify_mirror_host(url: &str) -> String {
    let lower = url.to_ascii_lowercase();
    if lower.contains("hubcloud.") {
        "HubCloud".to_string()
    } else if lower.contains("hubdrive.") {
        "HubDrive".to_string()
    } else if lower.contains("greenmotors.") || lower.contains("greenmountmotors.") {
        "GreenMotors".to_string()
    } else if lower.contains("gadgetsweb.") {
        "GadgetsWeb".to_string()
    } else if lower.contains("hblinks.") {
        "HBLinks".to_string()
    } else {
        "HDHub4u".to_string()
    }
}

fn is_generic_button_text(text: &str) -> bool {
    let lower = text.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "drive" | "hubdrive" | "hubcloud" | "instant" | "download" | "watch" | "links"
    )
}

fn extract_episode_number(text: &str) -> Option<usize> {
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    let rest = if let Some(r) = lower.strip_prefix("episodes") {
        r
    } else if let Some(r) = lower.strip_prefix("episode") {
        r
    } else if let Some(r) = lower.strip_prefix("ep") {
        r
    } else if let Some(r) = lower.strip_prefix('e')
        && r.chars().next().is_some_and(|c| c.is_ascii_digit())
    {
        r
    } else {
        return None;
    };
    let rest = rest.trim_start_matches([' ', ':', '.', '-', '#']);
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    // Reject "Episode 1-8" pack labels
    let after = rest[digits.len()..].trim_start();
    if after.starts_with('-') || after.starts_with('–') || after.starts_with("to ") {
        let after_dash = after
            .trim_start_matches(['-', '–', ' '])
            .trim_start_matches("to")
            .trim_start();
        if after_dash
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_digit())
        {
            return None;
        }
    }
    digits.parse::<usize>().ok().filter(|&n| n > 0 && n < 2000)
}

fn extract_page_title(doc: &Html) -> String {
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

fn clean_title(raw: &str) -> String {
    let filtered: String = raw
        .chars()
        .filter(|&c| !matches!(c as u32, 0xE000..=0xF8FF | 0xF0000..=0xFFFFD | 0x100000..=0x10FFFD))
        .collect();
    let mut s = decode_basic_entities(&filtered);
    s = normalize_whitespace(&s);
    for suffix in [
        "– HDHub4u Official",
        "- HDHub4u Official",
        "– HDHub4u",
        "- HDHub4u",
    ] {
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

fn short_display_title(raw: &str) -> String {
    let cleaned = clean_title(raw);
    // Keep up to the year `(YYYY)` or `(Season N)` when long release tags follow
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
        || lower.contains("full series")
        || lower.contains("nf series")
        || lower.contains("amzn series")
        || lower.contains("web series")
        || lower.contains("web-series")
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
        ("spanish", "Spanish"),
    ] {
        if lower.contains(needle) {
            langs.push(label.to_string());
        }
    }
    langs
}

fn extract_imdb_rating(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    let idx = lower.find("imdb")?;
    let window = &text[idx..text.len().min(idx + 40)];
    for token in window.split_whitespace() {
        let cleaned = token.trim_matches(|c: char| !c.is_ascii_digit() && c != '.' && c != '/');
        let num = cleaned.split('/').next().unwrap_or("");
        if let Ok(val) = num.parse::<f32>()
            && (1.0..=10.0).contains(&val)
            && num.contains('.')
        {
            return Some(num.to_string());
        }
    }
    None
}

fn extract_labeled_list(text: &str, label: &str) -> Vec<String> {
    let lower = text.to_ascii_lowercase();
    let needle = format!("{label}:");
    let Some(idx) = lower.find(&needle) else {
        return Vec::new();
    };
    let rest = &text[idx + needle.len()..];
    let slice = rest.split(['\n', '|']).next().unwrap_or("").trim();
    slice
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 40)
        .take(6)
        .map(str::to_string)
        .collect()
}

fn non_empty_http(raw: &str) -> Option<String> {
    let t = raw.trim();
    (t.starts_with("https://") || t.starts_with("http://")).then(|| t.to_string())
}

fn decode_basic_entities(s: &str) -> String {
    s.replace("&#038;", "&")
        .replace("&amp;", "&")
        .replace("&#8211;", "–")
        .replace("&#8217;", "'")
        .replace("&quot;", "\"")
        .replace("&#039;", "'")
}

fn normalize_whitespace(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pingora_search_hits() {
        let json = r#"{
            "hits": [
                {
                    "document": {
                        "post_title": "Inception (2010) BluRay [Hindi (ORG 5.1) & English] 4K 1080p Dual Audio | Full Movie",
                        "permalink": "/inception-2010-hindi-bluray-full-movie/",
                        "post_thumbnail": "https://image.tmdb.org/t/p/w500/poster.jpg",
                        "category": ["Action", "Dual Audio", "Hollywood"]
                    }
                },
                {
                    "document": {
                        "post_title": "Stranger Things (Season 1) WEB-DL [Hindi & English] 1080p | NF Series",
                        "permalink": "/stranger-things-season-1/",
                        "post_thumbnail": "https://image.tmdb.org/t/p/w500/st.jpg",
                        "category": ["NF Series"]
                    }
                }
            ]
        }"#;
        let items = parse_pingora_search(json).expect("parse search");
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].id.provider, ProviderKind::HdHub4u);
        assert_eq!(
            items[0].id.value,
            "/inception-2010-hindi-bluray-full-movie/"
        );
        assert_eq!(items[0].title, "Inception (2010)");
        assert_eq!(items[0].year.as_deref(), Some("2010"));
        assert_eq!(items[0].media_type, MediaType::Movie);
        assert_eq!(items[1].media_type, MediaType::Series);
        assert_eq!(items[1].season_count, Some(1));
    }

    #[test]
    fn parses_movie_and_series_releases() {
        let base = Url::parse("https://new18.hdhub4u.cl/inception-2010/").unwrap();
        let movie_html = r#"
        <html><head><title>Inception (2010) Dual Audio [Hindi &amp; English] – HDHub4u Official</title></head>
        <body><main class="page-body">
            <h1>Inception (2010) Dual Audio [Hindi &amp; English]</h1>
            <a href="https://greenmotors.club/?id=abc123">1080p 10bit HEVC [2.3GB]</a>
            <a href="https://hubdrive.blog/file/8435464850">4K [2160p SDR HEVC – 7GB]</a>
            <a href="https://hubcdn.wiki/file/ignored">480p [500MB]</a>
        </main></body></html>"#;

        let releases = parse_releases(&base, movie_html, 0, 0).expect("movie releases");
        assert_eq!(releases.len(), 2);
        assert_eq!(releases[0].quality.as_deref(), Some("4K"));
        assert_eq!(releases[0].mirrors[0].label, "HubDrive");
        assert_eq!(releases[1].quality.as_deref(), Some("1080p"));
        assert_eq!(releases[1].codec.as_deref(), Some("HEVC"));

        let series_html = r#"
        <html><body><main class="page-body">
            <h1>Stranger Things (Season 2) [Hindi &amp; English] NF Series</h1>
            <h4><strong>EPiSODE 1</strong></h4>
            <p><a href="https://hubdrive.blog/file/111">720p Drive</a></p>
            <h4><strong>EPiSODE 2</strong></h4>
            <p><a href="https://hubcloud.mov/drive/222">1080p Drive</a></p>
        </main></body></html>"#;

        let details = parse_details("/st-s2/", &base, series_html).expect("series details");
        assert_eq!(details.media_type, MediaType::Series);
        assert_eq!(details.seasons.len(), 1);
        assert_eq!(details.seasons[0].number, 2);
        assert_eq!(details.seasons[0].episodes.len(), 2);

        let ep2 = parse_releases(&base, series_html, 2, 2).expect("ep2 releases");
        assert_eq!(ep2.len(), 1);
        assert_eq!(ep2[0].quality.as_deref(), Some("1080p"));
        assert_eq!(
            ep2[0].mirrors[0].resolver_url,
            "https://hubcloud.mov/drive/222"
        );
    }
}
