use super::models::{MetaDetail, MetaItem, StreamItem};
use crate::providers::models::{
    CatalogItem, Episode, MediaDetails, MediaType, ProviderKind, ProviderMediaId, Release, Season,
    SourceMirror,
};
use std::collections::BTreeMap;

type SeasonEpisodeMap = BTreeMap<usize, BTreeMap<usize, (Option<String>, Option<String>)>>;

pub fn meta_to_catalog_item(item: &MetaItem) -> CatalogItem {
    let is_series = item.r#type.eq_ignore_ascii_case("series")
        || item.r#type.eq_ignore_ascii_case("tv")
        || item.r#type.eq_ignore_ascii_case("anime");
    let year: Option<String> = item
        .release_info
        .as_deref()
        .or(item.year.as_deref())
        .or(item.released.as_deref())
        .map(crate::providers::models::extract_4digit_year)
        .filter(|y| !y.is_empty());

    let title = if !item.name.trim().is_empty() {
        item.name.clone()
    } else {
        item.title.clone().unwrap_or_else(|| "Unknown".to_string())
    };

    let poster_url = item.poster.clone().or_else(|| item.cover.clone());

    let type_prefix = if is_series { "series" } else { "movie" };
    let composite_id = format!("{type_prefix}:{}", item.id);

    CatalogItem {
        id: ProviderMediaId {
            provider: ProviderKind::Addons,
            value: composite_id,
        },
        title,
        media_type: if is_series {
            MediaType::Series
        } else {
            MediaType::Movie
        },
        year,
        poster_url,
        season_count: None,
    }
}

pub fn meta_detail_to_media_details(detail: &MetaDetail) -> MediaDetails {
    let is_series = detail.r#type.eq_ignore_ascii_case("series")
        || detail.r#type.eq_ignore_ascii_case("tv")
        || detail.r#type.eq_ignore_ascii_case("anime")
        || !detail.videos.is_empty();

    let mut season_map: SeasonEpisodeMap = BTreeMap::new();
    let mut next_episode: BTreeMap<usize, usize> = BTreeMap::new();
    for video in &detail.videos {
        let s = video.season.unwrap_or(1);
        let e = match video.episode.or(video.number) {
            Some(explicit) => {
                let next = next_episode.entry(s).or_insert(1);
                *next = (*next).max(explicit + 1);
                explicit
            }
            None => {
                let next = next_episode.entry(s).or_insert(1);
                let assigned = *next;
                *next += 1;
                assigned
            }
        };
        let ep_title = video.title.clone().or_else(|| video.name.clone());
        let ep_overview = video.overview.clone().or_else(|| video.description.clone());
        season_map
            .entry(s)
            .or_default()
            .entry(e)
            .or_insert((ep_title, ep_overview));
    }

    let seasons = season_map
        .into_iter()
        .map(|(season_num, eps)| Season {
            number: season_num,
            episodes: eps
                .into_iter()
                .map(|(ep_num, (ep_title, ep_overview))| Episode {
                    season: season_num,
                    number: ep_num,
                    title: ep_title,
                    overview: ep_overview,
                })
                .collect(),
        })
        .collect::<Vec<_>>();

    let year_raw = detail
        .release_info
        .as_deref()
        .or(detail.year.as_deref())
        .or(detail.released.as_deref())
        .unwrap_or_default();
    let year = crate::providers::models::extract_4digit_year(year_raw);
    let year = if !year.is_empty() {
        Some(year)
    } else if !year_raw.is_empty() {
        Some(year_raw.to_string())
    } else {
        None
    };

    let title = if !detail.name.trim().is_empty() {
        detail.name.clone()
    } else {
        detail
            .title
            .clone()
            .unwrap_or_else(|| "Unknown".to_string())
    };

    let poster_url = detail
        .poster
        .clone()
        .or_else(|| detail.cover.clone())
        .or_else(|| detail.background.clone());

    let description = detail
        .description
        .clone()
        .or_else(|| detail.overview.clone())
        .or_else(|| detail.synopsis.clone());

    let type_prefix = if is_series { "series" } else { "movie" };
    let composite_id = format!("{type_prefix}:{}", detail.id);

    MediaDetails {
        id: ProviderMediaId {
            provider: ProviderKind::Addons,
            value: composite_id,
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
        imdb_rating: detail.imdb_rating.clone().or_else(|| detail.rating.clone()),
        director: if !detail.director.is_empty() {
            Some(detail.director.join(", "))
        } else if !detail.directors.is_empty() {
            Some(detail.directors.join(", "))
        } else if !detail.writers.is_empty() {
            Some(detail.writers.join(", "))
        } else if !detail.writer.is_empty() {
            Some(detail.writer.join(", "))
        } else {
            None
        },
        stars: if !detail.cast.is_empty() {
            Some(detail.cast.join(", "))
        } else if !detail.stars.is_empty() {
            Some(detail.stars.join(", "))
        } else {
            None
        },
        prints: None,
        audios: None,
        poster_url,
        duration: detail.runtime.clone(),
        genres: if !detail.genres.is_empty() {
            detail.genres.clone()
        } else {
            detail.genre.clone()
        },
        seasons,
        dubs: vec![],
    }
}

pub fn parse_quality(text: &str) -> Option<String> {
    crate::providers::models::parse_resolution(text).map(crate::providers::models::resolution_label)
}

pub fn parse_codec(text: &str) -> Option<String> {
    let upper = text.to_ascii_uppercase();
    if upper.contains("HEVC")
        || upper.contains("X265")
        || upper.contains("H.265")
        || upper.contains("H265")
    {
        Some("HEVC/x265".to_string())
    } else if upper.contains("X264")
        || upper.contains("H.264")
        || upper.contains("H264")
        || upper.contains("AVC")
    {
        Some("AVC/x264".to_string())
    } else if upper.contains("AV1") {
        Some("AV1".to_string())
    } else {
        None
    }
}

pub fn parse_audio_tracks(text: &str) -> Option<String> {
    let upper = text.to_ascii_uppercase();
    let mut langs = Vec::new();
    let candidates = [
        ("HINDI", "Hindi"),
        ("ENGLISH", "English"),
        ("ENG", "English"),
        ("HIN", "Hindi"),
        ("TAMIL", "Tamil"),
        ("TELUGU", "Telugu"),
        ("BENGALI", "Bengali"),
        ("BEN", "Bengali"),
        ("MALAYALAM", "Malayalam"),
        ("KANNADA", "Kannada"),
        ("MARATHI", "Marathi"),
        ("PUNJABI", "Punjabi"),
        ("GUJARATI", "Gujarati"),
        ("URDU", "Urdu"),
        ("SPANISH", "Spanish"),
        ("FRENCH", "French"),
        ("GERMAN", "German"),
        ("ITALIAN", "Italian"),
        ("JAPANESE", "Japanese"),
        ("JAP", "Japanese"),
        ("KOREAN", "Korean"),
        ("KOR", "Korean"),
        ("RUSSIAN", "Russian"),
        ("CHINESE", "Chinese"),
        ("DUAL", "Dual Audio"),
        ("MULTI", "Multi Audio"),
    ];

    for (needle, label) in candidates {
        if upper.contains(needle) && !langs.contains(&label) {
            langs.push(label);
        }
    }

    if langs.is_empty() {
        None
    } else {
        Some(langs.join(" + "))
    }
}

fn extract_domain_label(url: &str) -> Option<String> {
    let url_clean = url.trim();
    let without_proto = url_clean
        .strip_prefix("https://")
        .or_else(|| url_clean.strip_prefix("http://"))
        .unwrap_or(url_clean);

    let host = without_proto.split(['/', ':', '?', '#']).next()?.trim();
    if host.is_empty() || host.parse::<std::net::IpAddr>().is_ok() {
        return None;
    }

    let parts: Vec<&str> = host.split('.').collect();
    if parts.len() < 2 {
        return None;
    }

    let main_part = if parts.len() >= 2 {
        if (parts[parts.len() - 2] == "co" || parts[parts.len() - 2] == "com") && parts.len() >= 3 {
            parts[parts.len() - 3]
        } else {
            parts[parts.len() - 2]
        }
    } else {
        parts[0]
    };

    if main_part.is_empty() || main_part == "www" || main_part == "api" || main_part == "cdn" {
        return None;
    }

    let capitalized = main_part
        .split(['-', '_'])
        .map(|word| {
            let mut c = word.chars();
            match c.next() {
                None => String::new(),
                Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ");

    Some(capitalized)
}

pub fn detect_stream_host(
    addon_name: &str,
    stream_name: &str,
    _title: &str,
    _description: &str,
    url: &str,
) -> String {
    let mut detected_labels = Vec::new();

    for line in stream_name.lines() {
        let trimmed = line.trim().trim_matches(['[', ']', '(', ')', ' ']);
        if !trimmed.is_empty()
            && !trimmed.eq_ignore_ascii_case(addon_name)
            && !detected_labels.contains(&trimmed.to_string())
        {
            detected_labels.push(trimmed.to_string());
        }
    }

    if let Some(domain_label) = extract_domain_label(url) {
        if !domain_label.eq_ignore_ascii_case(addon_name)
            && !detected_labels
                .iter()
                .any(|l| l.eq_ignore_ascii_case(&domain_label))
        {
            detected_labels.push(domain_label);
        }
    }

    if let Some(first_tag) = detected_labels.first() {
        format!("{addon_name} · {first_tag}")
    } else {
        addon_name.to_string()
    }
}

pub fn parse_season_episode(text: &str) -> Option<(usize, usize)> {
    crate::providers::models::parse_season_episode(text)
}

fn parse_amz_date_unix(s: &str) -> Option<u64> {
    let b = s.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: u32 = s.get(4..6)?.parse().ok()?;
    let day: u32 = s.get(6..8)?.parse().ok()?;
    let hour: u64 = s.get(9..11)?.parse().ok()?;
    let min: u64 = s.get(11..13)?.parse().ok()?;
    let sec: u64 = s.get(13..15)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    // Howard Hinnant civil-from-days inverse (UTC days since 1970-01-01).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe as i64 - 719468;
    if days < 0 {
        return None;
    }
    Some(days as u64 * 86_400 + hour * 3600 + min * 60 + sec)
}

fn is_expired_aws_presigned_url_at(url: &str, now_unix: u64) -> bool {
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    let mut amz_date: Option<u64> = None;
    let mut amz_expires: Option<u64> = None;
    for (k, v) in parsed.query_pairs() {
        if k.eq_ignore_ascii_case("x-amz-date") {
            amz_date = parse_amz_date_unix(&v);
        } else if k.eq_ignore_ascii_case("x-amz-expires") {
            amz_expires = v.parse::<u64>().ok();
        }
    }
    match (amz_date, amz_expires) {
        (Some(signed_at), Some(ttl)) => now_unix >= signed_at.saturating_add(ttl),
        _ => false,
    }
}

fn is_expired_aws_presigned_url(url: &str) -> bool {
    let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
        return false;
    };
    is_expired_aws_presigned_url_at(url, now.as_secs())
}

fn is_non_playable_addon_stream(url: &str, combined_text: &str) -> bool {
    let url_lower = url.to_ascii_lowercase();
    let text_lower = combined_text.to_ascii_lowercase();
    if text_lower.contains("you must sign in")
        || text_lower.contains("10gbps download only")
        || text_lower.contains("go premium")
        || text_lower.contains("upgrade to premium")
    {
        return true;
    }
    url_lower.ends_with("/signin.mp4")
        || url_lower.contains("hubcloud.") && url_lower.contains("/drive/")
        || url_lower.contains("hubdrive.") && url_lower.contains("/file/")
        || url_lower.contains("pixel.hubcloud.")
        || url_lower.contains("gpdl.")
        || is_expired_aws_presigned_url(url)
}

const MAX_MAGNET_TRACKERS: usize = 30;

pub fn parse_torrent_seeders(text: &str) -> Option<u32> {
    if let Some(pos) = text.find('👤') {
        let after = text[pos + '👤'.len_utf8()..].trim_start();
        let digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
        if let Ok(n) = digits.parse::<u32>() {
            return Some(n);
        }
    }
    let lower = text.to_ascii_lowercase();
    for marker in ["seeders:", "seeds:"] {
        if let Some(pos) = lower.find(marker) {
            let after = lower[pos + marker.len()..].trim_start();
            let digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(n) = digits.parse::<u32>() {
                return Some(n);
            }
        }
    }
    None
}

pub fn is_valid_info_hash(hash: &str) -> bool {
    let hash = hash.trim();
    hash.len() == 40 && hash.chars().all(|c| c.is_ascii_hexdigit())
}

pub fn build_magnet_uri(info_hash: &str, display_name: Option<&str>, sources: &[String]) -> String {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

    let mut uri = format!(
        "magnet:?xt=urn:btih:{}",
        info_hash.trim().to_ascii_lowercase()
    );
    if let Some(name) = display_name.map(str::trim).filter(|n| !n.is_empty()) {
        uri.push_str("&dn=");
        uri.push_str(&utf8_percent_encode(name, NON_ALPHANUMERIC).to_string());
    }
    let mut seen: Vec<&str> = Vec::new();
    let addon_trackers = sources.iter().map(|s| {
        let s = s.trim();
        s.strip_prefix("tracker:").unwrap_or(s)
    });
    let defaults = super::torrent::DEFAULT_TRACKERS.iter().copied();
    for tracker in addon_trackers.chain(defaults) {
        if !tracker.contains("://") || seen.contains(&tracker) {
            continue;
        }
        seen.push(tracker);
        uri.push_str("&tr=");
        uri.push_str(&utf8_percent_encode(tracker, NON_ALPHANUMERIC).to_string());
        if seen.len() >= MAX_MAGNET_TRACKERS {
            break;
        }
    }
    uri
}

/// Builds the HTTP URL the built-in torrent engine serves a torrent on.
/// Stremio `fileIdx` is zero-based; the engine's `index` is one-based.
pub fn torrent_gateway_url(gateway: &str, magnet: &str, file_idx: Option<usize>) -> Option<String> {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

    let base = gateway.trim().trim_end_matches('/');
    if !crate::net::is_http_url(base) {
        return None;
    }
    let mut url = format!(
        "{base}/stream?link={}",
        utf8_percent_encode(magnet, NON_ALPHANUMERIC)
    );
    if let Some(idx) = file_idx {
        url.push_str(&format!("&index={}", idx + 1));
    }
    url.push_str("&play");
    Some(url)
}

pub fn stream_item_to_release(
    addon_name: &str,
    stream: &StreamItem,
    season: usize,
    episode: usize,
) -> Option<Release> {
    let http_url = stream
        .url
        .as_deref()
        .map(str::trim)
        .filter(|u| crate::net::is_http_url(u) && crate::proxy::is_safe_proxy_url(u));
    let mut is_torrent = false;
    let torrent_url;
    let url: &str = if let Some(u) = http_url {
        u
    } else if let Some(raw_magnet) = stream.url.as_deref().map(str::trim).filter(|u| {
        u.get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("magnet:"))
    }) && let Some(magnet) = super::torrent::normalize_magnet(
        raw_magnet,
        stream
            .behavior_hints
            .as_ref()
            .and_then(|h| h.filename.as_deref()),
        stream.title.as_deref().and_then(|t| t.lines().next()),
        &stream.sources,
    ) {
        torrent_url = torrent_gateway_url(
            &crate::config::torrent_engine_base(),
            &magnet,
            stream.file_idx,
        )?;
        is_torrent = true;
        &torrent_url
    } else if stream.url.is_none()
        && let Some(hash) = stream
            .info_hash
            .as_deref()
            .filter(|h| is_valid_info_hash(h))
    {
        let name = stream
            .behavior_hints
            .as_ref()
            .and_then(|h| h.filename.as_deref())
            .or(stream.title.as_deref().and_then(|t| t.lines().next()));
        let magnet = build_magnet_uri(hash, name, &stream.sources);
        torrent_url = torrent_gateway_url(
            &crate::config::torrent_engine_base(),
            &magnet,
            stream.file_idx,
        )?;
        is_torrent = true;
        &torrent_url
    } else {
        return None;
    };

    let stream_name_str = stream.name.as_deref().unwrap_or_default();
    let title_str = stream.title.as_deref().unwrap_or_default();
    let desc_str = stream.description.as_deref().unwrap_or_default();

    let combined_text = format!("{stream_name_str} {title_str} {desc_str}");
    if is_non_playable_addon_stream(url, &combined_text) {
        return None;
    }
    let torrent_seeders = if is_torrent {
        parse_torrent_seeders(&combined_text)
    } else {
        None
    };
    if is_torrent && torrent_seeders == Some(0) {
        return None;
    }

    if season > 0 && episode > 0 {
        if let Some((stream_s, stream_e)) = parse_season_episode(&combined_text) {
            if stream_s != season || stream_e != episode {
                return None;
            }
        }
    }

    let quality = parse_quality(&combined_text);
    let codec = parse_codec(&combined_text);
    let language = parse_audio_tracks(&combined_text);

    let size_bytes = stream
        .behavior_hints
        .as_ref()
        .and_then(|h| h.video_size)
        .or_else(|| crate::providers::models::parse_size_bytes(&combined_text));

    let raw_filename = stream
        .title
        .as_ref()
        .or(stream.description.as_ref())
        .or(stream.name.as_ref())
        .map(|s| s.lines().next().unwrap_or(s).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{addon_name} Stream"));

    let filename = crate::providers::models::clean_stream_text(&raw_filename);
    let raw_source_label = if is_torrent {
        match torrent_seeders {
            Some(seeds) => format!("{addon_name} · Torrent · {seeds}S"),
            None => format!("{addon_name} · Torrent"),
        }
    } else {
        detect_stream_host(addon_name, stream_name_str, title_str, desc_str, url)
    };
    let source_label = crate::providers::models::clean_stream_text(&raw_source_label);
    let language = language.map(|l| crate::providers::models::clean_stream_text(&l));

    let mut headers = Vec::new();
    if let Some(hints) = &stream.behavior_hints {
        const ALLOWED_HEADERS: &[&str] = &[
            "user-agent",
            "referer",
            "origin",
            "range",
            "x-forwarded-for",
            "accept",
            "accept-language",
            "cookie",
            "authorization",
        ];

        let mut candidate_map = std::collections::HashMap::new();

        if let Some(hdr_map) = &hints.headers {
            for (k, v) in hdr_map {
                candidate_map.insert(k.clone(), v.clone());
            }
        }

        if let Some(proxy_val) = &hints.proxy_headers {
            if let Some(req_map) = proxy_val.get("request").and_then(|v| v.as_object()) {
                for (k, v) in req_map {
                    if let Some(s) = v.as_str() {
                        candidate_map.insert(k.clone(), s.to_string());
                    }
                }
            } else if let Some(direct_map) = proxy_val.as_object() {
                for (k, v) in direct_map {
                    if let Some(s) = v.as_str() {
                        candidate_map.insert(k.clone(), s.to_string());
                    }
                }
            }
        }

        for (k, v) in candidate_map {
            if ALLOWED_HEADERS.contains(&k.to_ascii_lowercase().as_str()) {
                headers.push((k, v));
            }
        }
    }

    Some(Release {
        provider: ProviderKind::Addons,
        filename,
        quality,
        codec,
        language,
        size_bytes,
        season: if season > 0 { Some(season) } else { None },
        episode: if episode > 0 { Some(episode) } else { None },
        mirrors: vec![SourceMirror {
            label: source_label,
            resolver_url: url.to_string(),
            headers,
            direct_file: true,
        }],
        resource_id: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_torrent_stream_maps_to_local_engine_and_file_index() {
        let stream = StreamItem {
            name: Some("Torrentio\n1080p".to_string()),
            title: Some("Movie.2024.1080p.WEB-DL.x265\n💾 2.1 GB".to_string()),
            info_hash: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
            file_idx: Some(2),
            sources: vec![
                "tracker:udp://tracker.example:1337/announce".to_string(),
                "dht:0123456789abcdef0123456789abcdef01234567".to_string(),
            ],
            ..Default::default()
        };
        let rel = stream_item_to_release("Torrentio", &stream, 0, 0).expect("torrent release");
        let url = &rel.mirrors[0].resolver_url;
        let prefix = format!(
            "{}/stream?link=magnet",
            crate::config::torrent_engine_base()
        );
        assert!(url.starts_with(&prefix));
        assert!(url.contains("%3A0123456789abcdef0123456789abcdef01234567"));
        assert!(url.contains("tracker"));
        assert!(!url.contains("dht%3A"));
        assert!(url.ends_with("&index=3&play"));
        assert_eq!(rel.mirrors[0].label, "Torrentio · Torrent");
        assert_eq!(rel.quality.as_deref(), Some("1080p"));
    }

    #[test]
    fn test_torrent_rejects_bad_hash() {
        let stream = StreamItem {
            info_hash: Some("not-a-hash".to_string()),
            ..Default::default()
        };
        assert!(stream_item_to_release("T", &stream, 0, 0).is_none());
    }

    #[test]
    fn test_torrent_drops_zero_seeders_and_labels_seeder_count() {
        let dead = StreamItem {
            name: Some("Torrentio\n1080p".to_string()),
            title: Some("Movie.2024.1080p\n👤 0 💾 2.5 GB ⚙️ 1337x".to_string()),
            info_hash: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
            ..Default::default()
        };
        assert!(stream_item_to_release("Torrentio", &dead, 0, 0).is_none());

        let alive = StreamItem {
            name: Some("Torrentio\n1080p".to_string()),
            title: Some("Movie.2024.1080p\n👤 208 💾 2.87 GB ⚙️ MagnetDL".to_string()),
            info_hash: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
            ..Default::default()
        };
        let rel = stream_item_to_release("Torrentio", &alive, 0, 0).expect("seeded release");
        assert_eq!(rel.mirrors[0].label, "Torrentio · Torrent · 208S");
    }

    #[test]
    fn test_meta_to_catalog_item() {
        let item = MetaItem {
            id: "tt1234".to_string(),
            r#type: "movie".to_string(),
            name: "Test Movie".to_string(),
            title: None,
            poster: Some("https://example.com/poster.jpg".to_string()),
            cover: None,
            description: Some("Description".to_string()),
            overview: None,
            synopsis: None,
            release_info: Some("2022".to_string()),
            year: None,
            released: None,
            imdb_rating: Some("7.5".to_string()),
            rating: None,
            genres: vec!["Action".to_string()],
            genre: Vec::new(),
        };

        let catalog = meta_to_catalog_item(&item);
        assert_eq!(catalog.id.value, "movie:tt1234");
        assert_eq!(catalog.title, "Test Movie");
        assert_eq!(catalog.media_type, MediaType::Movie);
        assert_eq!(catalog.year.as_deref(), Some("2022"));
        assert_eq!(
            catalog.poster_url.as_deref(),
            Some("https://example.com/poster.jpg")
        );
    }

    #[test]
    fn test_meta_detail_to_media_details() {
        let detail = MetaDetail {
            id: "tt5678".to_string(),
            r#type: "series".to_string(),
            name: "Test Series".to_string(),
            title: None,
            poster: Some("https://example.com/series.jpg".to_string()),
            cover: None,
            background: None,
            logo: None,
            description: Some("Series description".to_string()),
            overview: None,
            synopsis: None,
            release_info: Some("2021".to_string()),
            year: None,
            released: None,
            imdb_rating: Some("8.2".to_string()),
            rating: None,
            genres: vec!["Drama".to_string()],
            genre: Vec::new(),
            runtime: Some("45m".to_string()),
            cast: vec!["Actor One".to_string(), "Actor Two".to_string()],
            stars: Vec::new(),
            director: vec!["Director Name".to_string()],
            directors: Vec::new(),
            writer: Vec::new(),
            writers: Vec::new(),
            videos: vec![
                super::super::models::MetaVideo {
                    id: Some("ep1".to_string()),
                    title: Some("Pilot".to_string()),
                    name: None,
                    season: Some(1),
                    episode: Some(1),
                    number: None,
                    released: None,
                    thumbnail: None,
                    overview: Some("Pilot episode overview".to_string()),
                    description: None,
                },
                super::super::models::MetaVideo {
                    id: Some("ep2".to_string()),
                    title: Some("Episode 2".to_string()),
                    name: None,
                    season: Some(1),
                    episode: Some(2),
                    number: None,
                    released: None,
                    thumbnail: None,
                    overview: None,
                    description: None,
                },
            ],
        };

        let media = meta_detail_to_media_details(&detail);
        assert_eq!(media.id.value, "series:tt5678");
        assert_eq!(media.title, "Test Series");
        assert_eq!(media.media_type, MediaType::Series);
        assert_eq!(media.year.as_deref(), Some("2021"));
        assert_eq!(media.director.as_deref(), Some("Director Name"));
        assert_eq!(media.stars.as_deref(), Some("Actor One, Actor Two"));
        assert_eq!(media.seasons.len(), 1);
        assert_eq!(media.seasons[0].number, 1);
        assert_eq!(media.seasons[0].episodes.len(), 2);
        assert_eq!(
            media.seasons[0].episodes[0].overview.as_deref(),
            Some("Pilot episode overview")
        );
        assert_eq!(media.seasons[0].episodes[0].title.as_deref(), Some("Pilot"));
    }

    #[test]
    fn test_meta_detail_movie_composite_id() {
        let detail = MetaDetail {
            id: "tt9999".to_string(),
            r#type: "movie".to_string(),
            name: "Test Movie".to_string(),
            title: None,
            poster: Some("https://example.com/movie.jpg".to_string()),
            cover: None,
            background: None,
            logo: None,
            description: Some("Movie description".to_string()),
            overview: None,
            synopsis: None,
            release_info: Some("2020".to_string()),
            year: None,
            released: None,
            imdb_rating: Some("7.9".to_string()),
            rating: None,
            genres: vec!["Sci-Fi".to_string()],
            genre: Vec::new(),
            runtime: Some("120m".to_string()),
            cast: Vec::new(),
            stars: Vec::new(),
            director: Vec::new(),
            directors: Vec::new(),
            writer: Vec::new(),
            writers: Vec::new(),
            videos: Vec::new(),
        };

        let media = meta_detail_to_media_details(&detail);
        assert_eq!(media.id.value, "movie:tt9999");
        assert_eq!(media.title, "Test Movie");
        assert_eq!(media.media_type, MediaType::Movie);
        assert!(media.seasons.is_empty());
    }

    #[test]
    fn test_stream_to_release_extracts_nested_proxy_headers() {
        let json_str = r#"{
            "name": "BanglaPlex",
            "title": "1080p [Abyss Stream]",
            "url": "https://cdn.sssrr.org/video/manifest.mp4",
            "behaviorHints": {
                "notWebReady": true,
                "proxyHeaders": {
                    "request": {
                        "Referer": "https://abyssplayer.com/",
                        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
                    }
                }
            }
        }"#;

        let stream_item: StreamItem = serde_json::from_str(json_str).expect("parse stream item");
        let release =
            stream_item_to_release("BanglaPlex", &stream_item, 0, 0).expect("build release");

        assert_eq!(release.mirrors.len(), 1);
        let mirror = &release.mirrors[0];
        assert_eq!(
            mirror.resolver_url,
            "https://cdn.sssrr.org/video/manifest.mp4"
        );

        let header_map: std::collections::HashMap<_, _> = mirror
            .headers
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
            .collect();

        assert_eq!(
            header_map.get("referer").map(String::as_str),
            Some("https://abyssplayer.com/")
        );
        assert_eq!(
            header_map.get("user-agent").map(String::as_str),
            Some("Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
        );
    }
    #[test]
    fn test_filters_non_playable_addon_streams() {
        let html_drive = StreamItem {
            name: Some("[4KHDHub 1080p]".to_string()),
            title: Some("[HubCloud] Movie.mkv".to_string()),
            description: None,
            url: Some("https://hubcloud.mov/drive/gf6vnfzrnhrmfrr".to_string()),
            behavior_hints: None,
            ..Default::default()
        };
        assert!(stream_item_to_release("HdHub", &html_drive, 0, 0).is_none());

        let signin_stub = StreamItem {
            name: Some("PenguPlay".to_string()),
            title: Some("You must sign in".to_string()),
            description: None,
            url: Some("https://pengu.uk/signin.mp4".to_string()),
            behavior_hints: None,
            ..Default::default()
        };
        assert!(stream_item_to_release("PenguPlay", &signin_stub, 0, 0).is_none());

        let r2_mkv = StreamItem {
            name: Some("[HdHub 1080p] [FSLv2]".to_string()),
            title: Some("Avengers.2018.1080p.mkv".to_string()),
            description: None,
            url: Some("https://556138dca7.r2.cloudflarestorage.com/hub3/Avengers.mkv".to_string()),
            behavior_hints: None,
            ..Default::default()
        };
        assert!(stream_item_to_release("HdHub", &r2_mkv, 0, 0).is_some());

        let hls = StreamItem {
            name: Some("1080p".to_string()),
            title: Some("Original Audio - Notorrent".to_string()),
            description: None,
            url: Some("https://addon.notorrent2.workers.dev/redirect?p=5991930.abc".to_string()),
            behavior_hints: None,
            ..Default::default()
        };
        assert!(stream_item_to_release("NoTorrent", &hls, 0, 0).is_some());

        let expired_r2 = "https://556138dca7.r2.cloudflarestorage.com/hub3/Movie.mkv?X-Amz-Date=20250101T000000Z&X-Amz-Expires=18000";
        assert!(is_expired_aws_presigned_url_at(expired_r2, 1_735_710_000));
        assert!(!is_expired_aws_presigned_url_at(expired_r2, 1_735_690_000));
        let expired_stream = StreamItem {
            name: Some("HdHub 1080p".to_string()),
            title: Some("Movie.mkv".to_string()),
            description: None,
            url: Some(expired_r2.to_string()),
            behavior_hints: None,
            ..Default::default()
        };
        assert!(stream_item_to_release("HdHub", &expired_stream, 0, 0).is_none());
    }
}
