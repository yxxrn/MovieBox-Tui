//! Built-in torrent engine.
//!
//! Plays the same role as Stremio's bundled enginefs server: a torrent client
//! (`librqbit`) plus a local loopback HTTP server that serves one file of a
//! torrent with Range support, so MPC-HC/mpv/VLC can stream and seek while
//! pieces are still downloading. It answers `/stream?link=<magnet>&index=N`
//! URLs on loopback only, so every player and download path works unchanged.

use crate::providers::addons::torrent::{
    SESSION_TRACKERS, TorrentFile, guess_file_id_with_hint, magnet_display_name,
};
use librqbit::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, ListenerMode, ListenerOptions,
    ManagedTorrent, PeerConnectionOptions, Session, SessionOptions,
};
use std::collections::{HashMap, HashSet};
use std::io::SeekFrom;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify, OnceCell};

const METADATA_TIMEOUT: Duration = Duration::from_secs(45);
const PREBUFFER_TIMEOUT: Duration = Duration::from_secs(14);
const PREBUFFER_MIN_BYTES: u64 = 4 * 1024 * 1024;
const PREBUFFER_MAX_BYTES: u64 = 12 * 1024 * 1024;
const PREBUFFER_TAIL_BYTES: u64 = 64 * 1024;
const WARM_HANDOFF_TTL: Duration = Duration::from_secs(6);
const MAX_REQUEST_HEAD: usize = 16 * 1024;
const COPY_BUF: usize = 256 * 1024;

/// High-throughput peer settings tuned for video streaming:
/// - `PEER_LIMIT = 500`: prevents dead/NAT'd connecting peers from starving the
///   shared peer semaphore (128 filled up with 120+ connecting peers on large swarms).
/// - `CONNECT_TIMEOUT = 3s`: drops unreachable NAT peers 3.3x faster than the 10s default.
/// - `RW_TIMEOUT = 60s` + `KEEP_ALIVE = 30s`: keeps healthy seeders alive across
///   their 15-30s optimistic-unchoke cycle instead of dropping them at 10s.
/// - `MAX_REQUEST_WINDOW = 256`: 4 MiB in flight per fast peer to fill high-RTT links.
/// - `BLOCKING_THREADS = 64`: prevents open `FileStream`s from starving disk/hash permits.
const PEER_LIMIT: usize = 500;
const BLOCKING_THREADS: usize = 64;
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const PEER_RW_TIMEOUT: Duration = Duration::from_secs(25);
const PEER_KEEP_ALIVE: Duration = Duration::from_secs(15);
const PEER_MAX_REQUEST_WINDOW: usize = 64;

/// Secondary lookahead stream offset/step (matching librqbit's 32 MiB per-stream window).
const LOOKAHEAD_OFFSET: u64 = 32 * 1024 * 1024;
const LOOKAHEAD_STEP: u64 = 8 * 1024 * 1024;
const LOOKAHEAD_MIN_REQUEST_LEN: u64 = 16 * 1024 * 1024;
const LOOKAHEAD_MIN_PIECE_LEN: u64 = 2 * 1024 * 1024;
const LOOKAHEAD_WARM_BYTES: u64 = 2 * 1024 * 1024;
const LOOKAHEAD_STALL_DROP: Duration = Duration::from_millis(1500);

struct Entry {
    handle: Arc<ManagedTorrent>,
    /// Files currently enabled for download (`None` = all files).
    selected: Mutex<Option<HashSet<usize>>>,
}

pub struct Engine {
    session: Arc<Session>,
    torrents: Mutex<HashMap<String, Arc<OnceCell<Entry>>>>,
    active_http_streams: Arc<AtomicUsize>,
    stream_started_notify: Arc<Notify>,
}

struct ActiveStreamGuard {
    counter: Arc<AtomicUsize>,
}

impl ActiveStreamGuard {
    fn enter(counter: Arc<AtomicUsize>, notify: &Notify) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        notify.notify_waiters();
        Self { counter }
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

static ENGINE: OnceCell<Arc<Engine>> = OnceCell::const_new();

fn default_tracker_urls() -> HashSet<url::Url> {
    SESSION_TRACKERS
        .iter()
        .filter_map(|raw| url::Url::parse(raw).ok())
        .collect()
}

fn build_session_opts(listen: Option<ListenerOptions>) -> SessionOptions {
    SessionOptions {
        fastresume: false,
        persistence: None,
        disable_local_service_discovery: true,
        peer_limit: Some(PEER_LIMIT),
        runtime_worker_threads: Some(BLOCKING_THREADS),
        listen,
        connect: Some(ConnectionOptions {
            enable_tcp: true,
            proxy_url: None,
            peer_opts: Some(PeerConnectionOptions {
                connect_timeout: Some(PEER_CONNECT_TIMEOUT),
                read_write_timeout: Some(PEER_RW_TIMEOUT),
                keep_alive_interval: Some(PEER_KEEP_ALIVE),
                max_request_window: Some(PEER_MAX_REQUEST_WINDOW),
            }),
        }),
        trackers: default_tracker_urls(),
        ..Default::default()
    }
}

async fn start_session_with_fallback(dir: std::path::PathBuf) -> Result<Arc<Session>, String> {
    let candidates = [
        Some(ListenerOptions {
            mode: ListenerMode::TcpAndUtp,
            enable_upnp_port_forwarding: true,
            ..Default::default()
        }),
        Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            enable_upnp_port_forwarding: true,
            ..Default::default()
        }),
        None,
    ];

    let mut last_err = String::new();
    for listen in candidates {
        match Session::new_with_opts(dir.clone(), build_session_opts(listen)).await {
            Ok(session) => return Ok(session),
            Err(e) => {
                log::warn!("torrent session start fallback: {e}");
                last_err = e.to_string();
            }
        }
    }
    Err(format!("Cannot start torrent engine: {last_err}"))
}

/// Starts the engine (once per process): torrent session + local HTTP server.
pub async fn ensure_started() -> Result<Arc<Engine>, String> {
    ENGINE
        .get_or_try_init(|| async {
            let dir = crate::config::cache_dir().join("torrents");
            let _ = tokio::fs::remove_dir_all(&dir).await;
            tokio::fs::create_dir_all(&dir)
                .await
                .map_err(|e| format!("Cannot create torrent cache dir: {e}"))?;

            let session = start_session_with_fallback(dir).await?;

            let port = crate::config::builtin_torrent_port();
            let listener = TcpListener::bind(("127.0.0.1", port))
                .await
                .map_err(|e| format!("Cannot listen on 127.0.0.1:{port}: {e}"))?;

            let engine = Arc::new(Engine {
                session,
                torrents: Mutex::new(HashMap::new()),
                active_http_streams: Arc::new(AtomicUsize::new(0)),
                stream_started_notify: Arc::new(Notify::new()),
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

/// Pre-buffers both the start of the video (4-12 MiB) and the final piece
/// (MKV Cues / MP4 moov atom) before launching the player so playback starts
/// cleanly without hitting player HTTP read timeouts (premature EOF jumps).
pub async fn prebuffer(magnet: &str, file_idx: usize) -> Result<(), String> {
    let engine = ensure_started().await?;
    let handle = engine.handle_for(magnet, Some(file_idx)).await?;
    engine.prebuffer_file(handle, file_idx).await;
    Ok(())
}

/// Pauses all active torrents when no player/downloader HTTP connection is open.
/// Prevents background cache growth and bandwidth use after closing the player.
pub async fn pause_if_idle() {
    let Some(engine) = ENGINE.get() else {
        return;
    };
    if engine.active_http_streams.load(Ordering::Acquire) > 0 {
        return;
    }
    let cells: Vec<Arc<OnceCell<Entry>>> = {
        let map = engine.torrents.lock().await;
        map.values().cloned().collect()
    };
    for cell in cells {
        if let Some(entry) = cell.get()
            && !entry.handle.is_paused()
        {
            let _ = engine.session.pause(&entry.handle).await;
        }
    }
}

/// Deletes downloaded pieces. Called on exit; the next start also clears them.
pub fn cleanup() {
    let _ = std::fs::remove_dir_all(crate::config::cache_dir().join("torrents"));
}

impl Engine {
    async fn pause_other_torrents(&self, keep_key: &str) {
        let others: Vec<Arc<OnceCell<Entry>>> = {
            let map = self.torrents.lock().await;
            map.iter()
                .filter(|(k, _)| k.as_str() != keep_key)
                .map(|(_, cell)| cell.clone())
                .collect()
        };
        for cell in others {
            if let Some(entry) = cell.get()
                && !entry.handle.is_paused()
            {
                let _ = self.session.pause(&entry.handle).await;
            }
        }
    }

    async fn handle_for(
        &self,
        magnet: &str,
        file_idx: Option<usize>,
    ) -> Result<Arc<ManagedTorrent>, String> {
        let key = info_hash_from_magnet(magnet).ok_or("Invalid magnet link")?;
        // Focus all peer slots and bandwidth on the torrent currently being played.
        self.pause_other_torrents(&key).await;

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

        if entry.handle.is_paused() {
            let _ = self.session.unpause(&entry.handle).await;
        }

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
        let started = Instant::now();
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

    async fn prebuffer_file(&self, handle: Arc<ManagedTorrent>, file_idx: usize) {
        let meta_info = handle.with_metadata(|m| {
            let total = m.file_infos.get(file_idx).map(|f| f.len).unwrap_or(0);
            let piece_len = m.lengths().default_piece_length() as u64;
            (total, piece_len)
        });
        let Ok((total, piece_len)) = meta_info else {
            return;
        };
        if total == 0 {
            return;
        }

        let head_target = prebuffer_head_target(total, piece_len);
        let tail_start = total.saturating_sub(PREBUFFER_TAIL_BYTES);
        let started = Instant::now();

        let head_handle = handle.clone();
        let head_fut = async move {
            let Ok(stream) = head_handle.stream(file_idx).await else {
                return 0u64;
            };
            let mut stream = Box::pin(stream);
            let mut buf = vec![0u8; COPY_BUF];
            let mut got = 0u64;
            while got < head_target {
                let want = (head_target - got).min(buf.len() as u64) as usize;
                match stream.read(&mut buf[..want]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => got += n as u64,
                }
            }
            got
        };

        let tail_handle = handle.clone();
        let tail_fut = async move {
            if tail_start == 0 {
                return true;
            }
            let Ok(stream) = tail_handle.stream(file_idx).await else {
                return false;
            };
            let mut stream = Box::pin(stream);
            if stream.seek(SeekFrom::Start(tail_start)).await.is_err() {
                return false;
            }
            let mut buf = vec![0u8; 64 * 1024];
            let mut got = 0u64;
            let want_total = total - tail_start;
            while got < want_total {
                let want = (want_total - got).min(buf.len() as u64) as usize;
                match stream.read(&mut buf[..want]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => got += n as u64,
                }
            }
            got >= want_total
        };

        let res = tokio::time::timeout(PREBUFFER_TIMEOUT, async {
            tokio::join!(head_fut, tail_fut)
        })
        .await;
        match res {
            Ok((head_bytes, tail_ok)) => {
                log::info!(
                    "torrent prebuffer done in {:?}: head={}KiB tail={tail_ok}",
                    started.elapsed(),
                    head_bytes / 1024
                );
            }
            Err(_) => {
                log::info!(
                    "torrent prebuffer reached {:?} deadline, handing off to player",
                    PREBUFFER_TIMEOUT
                );
            }
        }

        // Keep sequential priority warm during the brief handoff while the player starts.
        let active_http = self.active_http_streams.clone();
        let notify = self.stream_started_notify.clone();
        tokio::spawn(async move {
            if active_http.load(Ordering::Acquire) > 0 {
                return;
            }
            let Ok(warm_stream) = handle.stream(file_idx).await else {
                return;
            };
            let notified = notify.notified();
            if active_http.load(Ordering::Acquire) > 0 {
                return;
            }
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(WARM_HANDOFF_TTL) => {}
            }
            drop(warm_stream);
        });
    }
}

fn prebuffer_head_target(total: u64, piece_len: u64) -> u64 {
    let target = piece_len
        .saturating_mul(2)
        .clamp(PREBUFFER_MIN_BYTES, PREBUFFER_MAX_BYTES);
    target.min(total)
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

async fn write_status(sock: &mut OwnedWriteHalf, code: u16, text: &str) -> std::io::Result<()> {
    let body = format!("{code} {text}");
    let head = format!(
        "HTTP/1.1 {code} {text}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    sock.write_all(head.as_bytes()).await
}

/// Resolves as soon as the player closes or aborts its HTTP socket, so blocked
/// `FileStream::read` calls drop immediately instead of leaking zombie streams.
async fn wait_client_eof(rx: &mut OwnedReadHalf) {
    let mut scratch = [0u8; 64];
    loop {
        match rx.read(&mut scratch).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// Extends librqbit's 32 MiB per-stream lookahead to 64 MiB on large-piece files
/// (e.g. 4-8 MiB 4K remuxes) once the primary stream is flowing smoothly, and
/// immediately releases itself if the primary stream ever stalls.
struct SlidingLookahead {
    handle: Arc<ManagedTorrent>,
    file_idx: usize,
    total: u64,
    enabled: bool,
    stream: Option<Pin<Box<dyn tokio::io::AsyncSeek + Send>>>,
    positioned_at: u64,
}

impl SlidingLookahead {
    fn new(handle: Arc<ManagedTorrent>, file_idx: usize, total: u64, enabled: bool) -> Self {
        Self {
            handle,
            file_idx,
            total,
            enabled,
            stream: None,
            positioned_at: 0,
        }
    }

    async fn advance(&mut self, cursor: u64) {
        if !self.enabled {
            return;
        }
        let target = cursor.saturating_add(LOOKAHEAD_OFFSET);
        if target >= self.total {
            self.stream = None;
            return;
        }
        if let Some(st) = &mut self.stream {
            if target >= self.positioned_at.saturating_add(LOOKAHEAD_STEP) {
                let _ = st.seek(SeekFrom::Start(target)).await;
                self.positioned_at = target;
            }
            return;
        }
        if let Ok(st) = self.handle.clone().stream(self.file_idx).await {
            let mut st = Box::pin(st);
            if st.seek(SeekFrom::Start(target)).await.is_ok() {
                self.positioned_at = target;
                self.stream = Some(st as Pin<Box<dyn tokio::io::AsyncSeek + Send>>);
            }
        }
    }

    fn release(&mut self) {
        self.stream = None;
    }
}

async fn handle_conn(sock: TcpStream, engine: Arc<Engine>) -> Result<(), String> {
    let io = |e: std::io::Error| e.to_string();
    let (mut sock_rx, mut sock_tx) = sock.into_split();

    let mut buf = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        let n = sock_rx.read(&mut chunk).await.map_err(io)?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if buf.len() > MAX_REQUEST_HEAD {
            write_status(&mut sock_tx, 431, "Request Header Fields Too Large")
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
        write_status(&mut sock_tx, 405, "Method Not Allowed")
            .await
            .map_err(io)?;
        return Ok(());
    }
    if !host_ok {
        write_status(&mut sock_tx, 403, "Forbidden")
            .await
            .map_err(io)?;
        return Ok(());
    }
    let Ok(parsed) = url::Url::parse(&format!("http://localhost{target}")) else {
        write_status(&mut sock_tx, 400, "Bad Request")
            .await
            .map_err(io)?;
        return Ok(());
    };
    if parsed.path() != "/stream" {
        write_status(&mut sock_tx, 404, "Not Found")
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
        write_status(&mut sock_tx, 400, "Missing magnet link")
            .await
            .map_err(io)?;
        return Ok(());
    };

    log::info!("torrent engine: stream request received");
    let handle = match engine.handle_for(&magnet, index).await {
        Ok(h) => h,
        Err(e) => {
            log::warn!("torrent stream failed: {e}");
            write_status(&mut sock_tx, 502, "Torrent unavailable")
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
        write_status(&mut sock_tx, 404, "No such file in torrent")
            .await
            .map_err(io)?;
        return Ok(());
    };
    let total = file.length;
    let piece_len = handle
        .with_metadata(|m| m.lengths().default_piece_length() as u64)
        .unwrap_or(0);
    log::info!("torrent engine: serving file {file_idx}, {total} bytes");

    let (start, end, partial) = match parse_range(range.as_deref(), total) {
        Ok(Some((s, e))) => (s, e, true),
        Ok(None) => (0, total.saturating_sub(1), false),
        Err(()) => {
            let head = format!(
                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            sock_tx.write_all(head.as_bytes()).await.map_err(io)?;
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
    if method == "HEAD" || len == 0 {
        sock_tx.write_all(response.as_bytes()).await.map_err(io)?;
        return Ok(());
    }

    let _active_guard = ActiveStreamGuard::enter(
        engine.active_http_streams.clone(),
        &engine.stream_started_notify,
    );

    let stream = tokio::select! {
        res = handle.clone().stream(file_idx) => {
            res.map_err(|e| format!("Cannot open torrent file: {e}"))?
        }
        _ = wait_client_eof(&mut sock_rx) => return Ok(()),
    };
    let mut stream = Box::pin(stream);
    stream.seek(SeekFrom::Start(start)).await.map_err(io)?;

    let mut buf = vec![0u8; COPY_BUF];
    let first_want = len.min(buf.len() as u64) as usize;

    // Wait for the first chunk before sending 206/200 headers so a cancelled
    // probe or failed read never emits a truncated 0-byte response (which makes
    // LAV Splitter / MPC-HC treat the stream as EOF and jump to the end).
    let first_n = tokio::select! {
        res = stream.read(&mut buf[..first_want]) => {
            match res {
                Ok(n) if n > 0 => n,
                Ok(_) => {
                    write_status(&mut sock_tx, 502, "Torrent stream ended unexpectedly")
                        .await
                        .map_err(io)?;
                    return Ok(());
                }
                Err(e) => {
                    let _ = write_status(&mut sock_tx, 502, "Torrent read failed").await;
                    return Err(e.to_string());
                }
            }
        }
        _ = wait_client_eof(&mut sock_rx) => return Ok(()),
    };

    sock_tx.write_all(response.as_bytes()).await.map_err(io)?;
    sock_tx.write_all(&buf[..first_n]).await.map_err(io)?;

    let mut remaining = len - first_n as u64;
    let mut cursor = start + first_n as u64;
    let mut delivered = first_n as u64;

    let use_lookahead = len >= LOOKAHEAD_MIN_REQUEST_LEN && piece_len >= LOOKAHEAD_MIN_PIECE_LEN;
    let mut lookahead = SlidingLookahead::new(handle.clone(), file_idx, total, use_lookahead);

    while remaining > 0 {
        if delivered >= LOOKAHEAD_WARM_BYTES {
            lookahead.advance(cursor).await;
        }
        let want = remaining.min(buf.len() as u64) as usize;
        let read_fut = stream.read(&mut buf[..want]);
        tokio::pin!(read_fut);

        let n = loop {
            if lookahead.stream.is_some() {
                tokio::select! {
                    res = &mut read_fut => break res.map_err(io)?,
                    _ = wait_client_eof(&mut sock_rx) => return Ok(()),
                    _ = tokio::time::sleep(LOOKAHEAD_STALL_DROP) => {
                        // Primary stream waited >1.5s for a piece: drop lookahead
                        // so 100% of peer priority snaps back onto `cursor`.
                        lookahead.release();
                    }
                }
            } else {
                tokio::select! {
                    res = &mut read_fut => break res.map_err(io)?,
                    _ = wait_client_eof(&mut sock_rx) => return Ok(()),
                }
            }
        };

        if n == 0 {
            log::warn!(
                "torrent stream EOF with {remaining} bytes remaining at offset {cursor}/{total}"
            );
            break;
        }
        sock_tx.write_all(&buf[..n]).await.map_err(io)?;
        remaining -= n as u64;
        cursor += n as u64;
        delivered += n as u64;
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

    #[test]
    fn prebuffer_target_scales_with_piece_size() {
        // 512 KiB pieces -> 4 MiB floor
        assert_eq!(
            prebuffer_head_target(7 * 1024 * 1024 * 1024, 512 * 1024),
            4 * 1024 * 1024
        );
        // 4 MiB pieces -> 2 pieces = 8 MiB
        assert_eq!(
            prebuffer_head_target(30 * 1024 * 1024 * 1024, 4 * 1024 * 1024),
            8 * 1024 * 1024
        );
        // 8 MiB pieces -> capped at 12 MiB
        assert_eq!(
            prebuffer_head_target(60 * 1024 * 1024 * 1024, 8 * 1024 * 1024),
            12 * 1024 * 1024
        );
        // Tiny file -> clamped to total file length
        assert_eq!(prebuffer_head_target(1024 * 1024, 512 * 1024), 1024 * 1024);
    }

    #[test]
    fn session_opts_use_high_throughput_peer_tuning() {
        let opts = build_session_opts(None);
        assert_eq!(opts.peer_limit, Some(PEER_LIMIT));
        assert_eq!(opts.runtime_worker_threads, Some(BLOCKING_THREADS));
        assert!(opts.trackers.len() >= 15);
        let peer = opts.connect.unwrap().peer_opts.unwrap();
        assert_eq!(peer.connect_timeout, Some(PEER_CONNECT_TIMEOUT));
        assert_eq!(peer.read_write_timeout, Some(PEER_RW_TIMEOUT));
        assert_eq!(peer.keep_alive_interval, Some(PEER_KEEP_ALIVE));
        assert_eq!(peer.max_request_window, Some(PEER_MAX_REQUEST_WINDOW));
    }
}
