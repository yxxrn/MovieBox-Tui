//! Built-in torrent engine.
//!
//! Plays the same role as Stremio's bundled enginefs server: a torrent client
//! (`librqbit`) plus a local loopback HTTP server that serves one file of a
//! torrent with Range support, so MPC-HC/mpv/VLC can stream and seek while
//! pieces are still downloading. It answers `/stream?link=<magnet>&index=N`
//! URLs on loopback only, so every player and download path works unchanged.

use crate::providers::addons::torrent::{
    TorrentFile, guess_file_id_with_hint, magnet_display_name,
};
use librqbit::{AddTorrent, AddTorrentOptions, ManagedTorrent, Session, SessionOptions};
use std::collections::{HashMap, HashSet};
use std::io::SeekFrom;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, OnceCell};

const METADATA_TIMEOUT: Duration = Duration::from_secs(50);
const MAX_REQUEST_HEAD: usize = 16 * 1024;
const COPY_BUF: usize = 256 * 1024;

struct Entry {
    handle: Arc<ManagedTorrent>,
    /// Files currently enabled for download (`None` = all files).
    selected: Mutex<Option<HashSet<usize>>>,
}

pub struct Engine {
    session: Arc<Session>,
    torrents: Mutex<HashMap<String, Arc<OnceCell<Entry>>>>,
}

static ENGINE: OnceCell<Arc<Engine>> = OnceCell::const_new();

/// Starts the engine (once per process): torrent session + local HTTP server.
pub async fn ensure_started() -> Result<Arc<Engine>, String> {
    ENGINE
        .get_or_try_init(|| async {
            let dir = crate::config::cache_dir().join("torrents");
            let _ = tokio::fs::remove_dir_all(&dir).await;
            tokio::fs::create_dir_all(&dir)
                .await
                .map_err(|e| format!("Cannot create torrent cache dir: {e}"))?;

            let opts = SessionOptions {
                fastresume: false,
                persistence: None,
                disable_local_service_discovery: true,
                peer_limit: Some(128),
                ..Default::default()
            };
            let session = Session::new_with_opts(dir, opts)
                .await
                .map_err(|e| format!("Cannot start torrent engine: {e}"))?;

            let port = crate::config::builtin_torrent_port();
            let listener = TcpListener::bind(("127.0.0.1", port))
                .await
                .map_err(|e| format!("Cannot listen on 127.0.0.1:{port}: {e}"))?;

            let engine = Arc::new(Engine {
                session,
                torrents: Mutex::new(HashMap::new()),
            });
            tokio::spawn(serve(listener, engine.clone()));
            log::info!("built-in torrent engine listening on 127.0.0.1:{port}");
            Ok::<_, String>(engine)
        })
        .await
        .cloned()
}

/// Adds the torrent, waits for its metadata and returns the file list.
/// `file_idx` (zero-based) limits the download to that file when known.
pub async fn prepare(magnet: &str, file_idx: Option<usize>) -> Result<Vec<TorrentFile>, String> {
    let engine = ensure_started().await?;
    let handle = engine.handle_for(magnet, file_idx).await?;
    files_of(&handle)
}

/// Narrows an already-initialized torrent to a specific file index (e.g., after
/// guessing the episode/movie file from metadata or switching episodes).
pub async fn select_file(magnet: &str, file_idx: usize) -> Result<(), String> {
    let engine = ensure_started().await?;
    let _ = engine.handle_for(magnet, Some(file_idx)).await?;
    Ok(())
}

/// Deletes downloaded pieces. Called on exit; the next start also clears them.
pub fn cleanup() {
    let _ = std::fs::remove_dir_all(crate::config::cache_dir().join("torrents"));
}

impl Engine {
    async fn handle_for(
        &self,
        magnet: &str,
        file_idx: Option<usize>,
    ) -> Result<Arc<ManagedTorrent>, String> {
        let key = info_hash_from_magnet(magnet).ok_or("Invalid magnet link")?;
        // One cell per torrent: players fire several parallel Range requests,
        // and they must all wait for a single add instead of each adding it.
        let cell = {
            let mut map = self.torrents.lock().await;
            map.entry(key).or_default().clone()
        };
        let entry = cell
            .get_or_try_init(|| async {
                let handle = self.add_and_init(magnet, file_idx).await?;
                let selected = file_idx.map(|i| HashSet::from([i]));
                Ok::<_, String>(Entry {
                    handle,
                    selected: Mutex::new(selected),
                })
            })
            .await?;

        if let Some(want) = file_idx {
            let mut selected = entry.selected.lock().await;
            let needs_update = match selected.as_ref() {
                None => true,
                Some(set) => !set.contains(&want),
            };
            if needs_update {
                let new_set = HashSet::from([want]);
                self.session
                    .update_only_files(&entry.handle, &new_set)
                    .await
                    .map_err(|e| format!("Cannot switch torrent file {want}: {e}"))?;
                *selected = Some(new_set);
            }
        }
        Ok(entry.handle.clone())
    }

    async fn add_and_init(
        &self,
        magnet: &str,
        file_idx: Option<usize>,
    ) -> Result<Arc<ManagedTorrent>, String> {
        let opts = AddTorrentOptions {
            overwrite: true,
            only_files: file_idx.map(|i| vec![i]),
            ..Default::default()
        };
        log::info!("torrent engine: adding torrent, looking for peers");
        let started = std::time::Instant::now();
        // A single deadline for add + init, kept below the 60s playback timeout
        // so the user sees a real error instead of a generic one.
        let handle = tokio::time::timeout(METADATA_TIMEOUT, async {
            let added = self
                .session
                .add_torrent(AddTorrent::from_url(magnet.to_string()), Some(opts))
                .await
                .map_err(|e| format!("Cannot add torrent: {e}"))?;
            let handle = added
                .into_handle()
                .ok_or("Torrent engine returned no handle")?;
            handle
                .wait_until_initialized()
                .await
                .map_err(|e| format!("Torrent failed to start: {e}"))?;
            Ok::<_, String>(handle)
        })
        .await
        .map_err(|_| "Timed out finding peers for this torrent".to_string())??;
        log::info!(
            "torrent engine: torrent ready after {:?}",
            started.elapsed()
        );
        Ok(handle)
    }
}

fn files_of(handle: &Arc<ManagedTorrent>) -> Result<Vec<TorrentFile>, String> {
    handle
        .with_metadata(|m| {
            m.file_infos
                .iter()
                .enumerate()
                .map(|(i, fi)| TorrentFile {
                    id: i + 1,
                    path: fi.relative_filename.to_string_lossy().replace('\\', "/"),
                    length: fi.len,
                })
                .collect::<Vec<_>>()
        })
        .map_err(|e| format!("Torrent info unavailable: {e}"))
}

fn info_hash_from_magnet(magnet: &str) -> Option<String> {
    let rest = magnet.split("xt=urn:btih:").nth(1)?;
    let hash: String = rest.chars().take_while(|c| c.is_ascii_hexdigit()).collect();
    (hash.len() == 40).then(|| hash.to_ascii_lowercase())
}

fn content_type(path: &str) -> &'static str {
    match path
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .as_deref()
    {
        Some("mkv") => "video/x-matroska",
        Some("mp4") | Some("m4v") => "video/mp4",
        Some("webm") => "video/webm",
        Some("avi") => "video/x-msvideo",
        Some("mov") => "video/quicktime",
        Some("ts") => "video/mp2t",
        _ => "application/octet-stream",
    }
}

/// Parses a `Range` header into an inclusive `(start, end)`. `Ok(None)` means
/// "serve the whole file"; `Err(())` means unsatisfiable (HTTP 416).
fn parse_range(header: Option<&str>, total: u64) -> Result<Option<(u64, u64)>, ()> {
    let Some(spec) = header.and_then(|h| h.trim().strip_prefix("bytes=")) else {
        return Ok(None);
    };
    if total == 0 {
        return Err(());
    }
    let first = spec.split(',').next().unwrap_or("").trim();
    let (a, b) = first.split_once('-').ok_or(())?;
    let (start, end) = if a.is_empty() {
        let n: u64 = b.parse().map_err(|_| ())?;
        (total.saturating_sub(n), total - 1)
    } else {
        let start: u64 = a.parse().map_err(|_| ())?;
        let end = if b.is_empty() {
            total - 1
        } else {
            b.parse::<u64>().map_err(|_| ())?.min(total - 1)
        };
        (start, end)
    };
    if start >= total || start > end {
        return Err(());
    }
    Ok(Some((start, end)))
}

async fn serve(listener: TcpListener, engine: Arc<Engine>) {
    loop {
        match listener.accept().await {
            Ok((sock, _)) => {
                let _ = sock.set_nodelay(true);
                let engine = engine.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_conn(sock, engine).await {
                        log::debug!("torrent stream connection ended: {e}");
                    }
                });
            }
            Err(e) => {
                log::warn!("torrent engine accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

async fn write_status(sock: &mut TcpStream, code: u16, text: &str) -> std::io::Result<()> {
    let body = format!("{code} {text}");
    let head = format!(
        "HTTP/1.1 {code} {text}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    sock.write_all(head.as_bytes()).await
}

async fn handle_conn(mut sock: TcpStream, engine: Arc<Engine>) -> Result<(), String> {
    let io = |e: std::io::Error| e.to_string();

    let mut buf = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        let n = sock.read(&mut chunk).await.map_err(io)?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if buf.len() > MAX_REQUEST_HEAD {
            write_status(&mut sock, 431, "Request Header Fields Too Large")
                .await
                .map_err(io)?;
            return Ok(());
        }
    }

    let head = String::from_utf8_lossy(&buf).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let headers: Vec<(&str, &str)> = lines
        .filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim(), v.trim())))
        .collect();
    let header = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| *v)
    };
    let range = header("range").map(str::to_string);
    // Reject requests aimed at another hostname (DNS-rebinding from a web
    // page): players always address this server as 127.0.0.1 or localhost.
    let port = crate::config::builtin_torrent_port();
    let host_ok = header("host")
        .is_none_or(|h| h == format!("127.0.0.1:{port}") || h == format!("localhost:{port}"));

    if method != "GET" && method != "HEAD" {
        write_status(&mut sock, 405, "Method Not Allowed")
            .await
            .map_err(io)?;
        return Ok(());
    }
    if !host_ok {
        write_status(&mut sock, 403, "Forbidden")
            .await
            .map_err(io)?;
        return Ok(());
    }
    let Ok(parsed) = url::Url::parse(&format!("http://localhost{target}")) else {
        write_status(&mut sock, 400, "Bad Request")
            .await
            .map_err(io)?;
        return Ok(());
    };
    if parsed.path() != "/stream" {
        write_status(&mut sock, 404, "Not Found")
            .await
            .map_err(io)?;
        return Ok(());
    }
    let mut magnet = None;
    let mut index = None;
    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "link" => magnet = Some(v.into_owned()),
            "index" => index = v.parse::<usize>().ok().map(|i| i.saturating_sub(1)),
            _ => {}
        }
    }
    let Some(magnet) = magnet.filter(|m| m.starts_with("magnet:")) else {
        write_status(&mut sock, 400, "Missing magnet link")
            .await
            .map_err(io)?;
        return Ok(());
    };

    log::info!("torrent engine: stream request received");
    let handle = match engine.handle_for(&magnet, index).await {
        Ok(h) => h,
        Err(e) => {
            log::warn!("torrent stream failed: {e}");
            write_status(&mut sock, 502, "Torrent unavailable")
                .await
                .map_err(io)?;
            return Ok(());
        }
    };
    let files = files_of(&handle)?;
    let file_idx = match index {
        Some(i) => i,
        None => {
            guess_file_id_with_hint(&files, magnet_display_name(&magnet).as_deref(), None, None)
                .map(|id| id - 1)
                .ok_or("No video file in torrent")?
        }
    };
    let Some(file) = files.get(file_idx) else {
        write_status(&mut sock, 404, "No such file in torrent")
            .await
            .map_err(io)?;
        return Ok(());
    };
    let total = file.length;
    log::info!("torrent engine: serving file {file_idx}, {total} bytes");

    let (start, end, partial) = match parse_range(range.as_deref(), total) {
        Ok(Some((s, e))) => (s, e, true),
        Ok(None) => (0, total.saturating_sub(1), false),
        Err(()) => {
            let head = format!(
                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            sock.write_all(head.as_bytes()).await.map_err(io)?;
            return Ok(());
        }
    };
    let len = if total == 0 { 0 } else { end - start + 1 };

    let mut response = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nAccept-Ranges: bytes\r\nContent-Length: {len}\r\nCache-Control: no-cache\r\nConnection: close\r\n",
        if partial {
            "206 Partial Content"
        } else {
            "200 OK"
        },
        content_type(&file.path),
    );
    if partial {
        response.push_str(&format!("Content-Range: bytes {start}-{end}/{total}\r\n"));
    }
    response.push_str("\r\n");
    sock.write_all(response.as_bytes()).await.map_err(io)?;
    if method == "HEAD" || len == 0 {
        return Ok(());
    }

    let stream = handle
        .clone()
        .stream(file_idx)
        .await
        .map_err(|e| format!("Cannot open torrent file: {e}"))?;
    let mut stream = Box::pin(stream);
    stream.seek(SeekFrom::Start(start)).await.map_err(io)?;

    let mut remaining = len;
    let mut buf = vec![0u8; COPY_BUF];
    while remaining > 0 {
        let want = remaining.min(buf.len() as u64) as usize;
        let n = stream.read(&mut buf[..want]).await.map_err(io)?;
        if n == 0 {
            break;
        }
        sock.write_all(&buf[..n]).await.map_err(io)?;
        remaining -= n as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_parsing() {
        assert_eq!(parse_range(None, 100), Ok(None));
        assert_eq!(parse_range(Some("bytes=0-9"), 100), Ok(Some((0, 9))));
        assert_eq!(parse_range(Some("bytes=10-"), 100), Ok(Some((10, 99))));
        assert_eq!(parse_range(Some("bytes=-20"), 100), Ok(Some((80, 99))));
        assert_eq!(parse_range(Some("bytes=90-500"), 100), Ok(Some((90, 99))));
        assert_eq!(parse_range(Some("bytes=100-"), 100), Err(()));
        assert_eq!(parse_range(Some("bytes=abc"), 100), Err(()));
    }

    #[test]
    fn magnet_hash_extraction() {
        let m = "magnet:?xt=urn:btih:0123456789ABCDEF0123456789abcdef01234567&dn=x";
        assert_eq!(
            info_hash_from_magnet(m).as_deref(),
            Some("0123456789abcdef0123456789abcdef01234567")
        );
        assert_eq!(info_hash_from_magnet("magnet:?dn=x"), None);
    }
}
