use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const MAX_LINE_BYTES: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_MANIFEST_BYTES: usize = 10 * 1024 * 1024;
const CHUNK_IDLE_TIMEOUT_SECS: u64 = 60;
const WATCHDOG_IDLE_SECS: u64 = 600;
const DASH_RANGE_CHUNK_BYTES: usize = 95 * 1024;
const MAX_CACHED_SEGMENTS: usize = 48;
const MAX_SEGMENT_BYTES: usize = 16 * 1024 * 1024;
const MAX_FULL_SEGMENT_BYTES: usize = 128 * 1024 * 1024;
const PREFETCH_LOOKAHEAD: u32 = 6;
const HLS_PREFETCH_LOOKAHEAD: usize = 6;
const HLS_STARTUP_PREFETCH: usize = 4;
#[cfg(target_os = "android")]
const DIRECT_CACHE_MAX_BYTES: usize = 48 * 1024 * 1024;
#[cfg(not(target_os = "android"))]
const DIRECT_CACHE_MAX_BYTES: usize = 160 * 1024 * 1024;
const DIRECT_CACHE_MAX_CHUNKS: usize = 16_384;
const DIRECT_CACHE_MAX_SINGLE_CHUNK: usize = 4 * 1024 * 1024;
const DIRECT_CACHE_PIN_HEAD_BYTES: u64 = 512 * 1024;
const DIRECT_CACHE_PIN_TAIL_BYTES: u64 = 1024 * 1024;
const READAHEAD_MIN_FILE_SIZE: u64 = 4 * 1024 * 1024;
const READAHEAD_BLOCK_BYTES: u64 = 2 * 1024 * 1024;
#[cfg(target_os = "android")]
const READAHEAD_WINDOW_BYTES: u64 = 32 * 1024 * 1024;
#[cfg(not(target_os = "android"))]
const READAHEAD_WINDOW_BYTES: u64 = 128 * 1024 * 1024;
const READAHEAD_BEHIND_KEEP_BYTES: u64 = 16 * 1024 * 1024;
const READAHEAD_COALESCE_LEADING_BYTES: usize = 64 * 1024;
const READAHEAD_COALESCE_BACKGROUND_BYTES: usize = 512 * 1024;
const READAHEAD_TAIL_PROBE_BYTES: u64 = 4 * 1024 * 1024;
const READAHEAD_SMALL_RANGE_PROBE_BYTES: u64 = 2 * 1024 * 1024;
const LOCAL_WRITER_CAPACITY: usize = 512 * 1024;

type CachedSegment = (String, String, Arc<[u8]>);
type CachedManifest = (String, Arc<[u8]>);

#[derive(Default)]
struct SegmentCache {
    completed: Mutex<std::collections::VecDeque<CachedSegment>>,
    in_flight: Mutex<std::collections::HashMap<String, Arc<tokio::sync::Notify>>>,
}

impl SegmentCache {
    fn get(&self, url: &str) -> Option<(String, Arc<[u8]>)> {
        let lock = self.completed.lock().ok()?;
        lock.iter()
            .find(|(u, _, _)| u == url)
            .map(|(_, ct, b)| (ct.clone(), b.clone()))
    }

    fn contains_or_in_flight(&self, url: &str) -> bool {
        if let Ok(lock) = self.completed.lock() {
            if lock.iter().any(|(u, _, _)| u == url) {
                return true;
            }
        }
        if let Ok(lock) = self.in_flight.lock() {
            if lock.contains_key(url) {
                return true;
            }
        }
        false
    }

    fn insert(&self, url: String, content_type: String, data: Arc<[u8]>) {
        if let Ok(mut lock) = self.completed.lock() {
            if lock.iter().any(|(u, _, _)| u == &url) {
                return;
            }
            if lock.len() >= MAX_CACHED_SEGMENTS {
                lock.pop_front();
            }
            lock.push_back((url, content_type, data));
        }
    }
}

struct InFlightGuard {
    cache: Arc<SegmentCache>,
    url: String,
    notify: Arc<tokio::sync::Notify>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut lock) = self.cache.in_flight.lock() {
            lock.remove(&self.url);
        }
        self.notify.notify_waiters();
    }
}

#[derive(Default)]
struct DirectRangeState {
    url: String,
    content_type: String,
    total_size: u64,
    accepts_ranges: bool,
    read_cursor: u64,
    chunks: std::collections::BTreeMap<u64, Arc<[u8]>>,
    cached_bytes: usize,
}

struct DirectRangeCache {
    state: Mutex<DirectRangeState>,
    notify: Arc<tokio::sync::Notify>,
}

impl Default for DirectRangeCache {
    fn default() -> Self {
        Self {
            state: Mutex::new(DirectRangeState::default()),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

struct DirectCacheHit {
    content_type: String,
    total_size: u64,
    req_start: u64,
    req_end: u64,
    next_offset: u64,
    slices: Vec<(Arc<[u8]>, usize, usize)>,
}

impl DirectRangeCache {
    fn record_meta(&self, url: &str, content_type: &str, total_size: u64, accepts_ranges: bool) {
        if total_size == 0 {
            return;
        }
        {
            let Ok(mut st) = self.state.lock() else {
                return;
            };
            if st.url != url {
                st.url = url.to_string();
                st.content_type = content_type.to_string();
                st.total_size = total_size;
                st.accepts_ranges = accepts_ranges;
                st.read_cursor = 0;
                st.chunks.clear();
                st.cached_bytes = 0;
            } else {
                if !content_type.is_empty() {
                    st.content_type = content_type.to_string();
                }
                st.total_size = total_size;
                st.accepts_ranges |= accepts_ranges;
            }
        }
        self.notify.notify_waiters();
    }

    fn meta(&self, url: &str) -> Option<(String, u64, bool)> {
        let st = self.state.lock().ok()?;
        if st.url == url && st.total_size > 0 {
            Some((st.content_type.clone(), st.total_size, st.accepts_ranges))
        } else {
            None
        }
    }

    fn set_read_cursor(&self, url: &str, cursor: u64) {
        if let Ok(mut st) = self.state.lock()
            && st.url == url
        {
            st.read_cursor = cursor;
        }
    }

    fn contiguous_end_from(&self, url: &str, start: u64, limit_excl: u64) -> u64 {
        let Ok(st) = self.state.lock() else {
            return start;
        };
        if st.url != url || st.total_size == 0 {
            return start;
        }
        let cap = limit_excl.min(st.total_size);
        let mut cursor = start;
        while cursor < cap {
            let Some((&chunk_start, buf)) = st.chunks.range(..=cursor).next_back() else {
                break;
            };
            let chunk_end_excl = chunk_start.saturating_add(buf.len() as u64);
            if cursor >= chunk_end_excl {
                break;
            }
            cursor = chunk_end_excl.min(cap);
        }
        cursor
    }

    fn next_cached_start_after(&self, url: &str, start: u64, limit_excl: u64) -> Option<u64> {
        let st = self.state.lock().ok()?;
        if st.url != url {
            return None;
        }
        st.chunks
            .range((
                std::ops::Bound::Excluded(start),
                std::ops::Bound::Excluded(limit_excl),
            ))
            .next()
            .map(|(&s, _)| s)
    }

    fn insert(&self, url: &str, offset: u64, data: &[u8]) {
        if data.is_empty() || data.len() > DIRECT_CACHE_MAX_SINGLE_CHUNK {
            return;
        }
        self.insert_arc(url, offset, Arc::from(data));
    }

    fn insert_arc(&self, url: &str, offset: u64, data: Arc<[u8]>) {
        if data.is_empty() || data.len() > DIRECT_CACHE_MAX_SINGLE_CHUNK {
            return;
        }
        {
            let Ok(mut st) = self.state.lock() else {
                return;
            };
            if st.url != url || st.total_size == 0 {
                return;
            }
            let end_exclusive = offset.saturating_add(data.len() as u64);
            if let Some((&prev_start, prev)) = st.chunks.range(..=offset).next_back()
                && prev_start.saturating_add(prev.len() as u64) >= end_exclusive
            {
                return;
            }
            // Maintain strictly increasing right endpoints so range(..=cursor).next_back()
            // always yields the furthest-reaching entry covering cursor.
            let dominated: Vec<u64> = st
                .chunks
                .range(offset..end_exclusive)
                .filter(|&(&s, b)| s.saturating_add(b.len() as u64) <= end_exclusive)
                .map(|(&s, _)| s)
                .collect();
            for key in dominated {
                if let Some(removed) = st.chunks.remove(&key) {
                    st.cached_bytes = st.cached_bytes.saturating_sub(removed.len());
                }
            }
            let added = data.len();
            st.chunks.insert(offset, data);
            st.cached_bytes = st.cached_bytes.saturating_add(added);

            // Cursor-aware eviction: keep head/tail pins and [cursor - 16 MiB .. cursor + window],
            // evicting played data behind cursor first, then stale seek remnants furthest away.
            let tail_pin = st.total_size.saturating_sub(DIRECT_CACHE_PIN_TAIL_BYTES);
            let keep_behind = st.read_cursor.saturating_sub(READAHEAD_BEHIND_KEEP_BYTES);
            let protect_ahead_end = st.read_cursor.saturating_add(16 * 1024 * 1024);
            let window_end = st.read_cursor.saturating_add(READAHEAD_WINDOW_BYTES);

            while st.cached_bytes > DIRECT_CACHE_MAX_BYTES
                || st.chunks.len() > DIRECT_CACHE_MAX_CHUNKS
            {
                let allow_pin_evict = st.cached_bytes > DIRECT_CACHE_MAX_BYTES + 4 * 1024 * 1024;
                let mut victim: Option<u64> = None;

                // 1. Oldest played chunk behind (cursor - 16 MiB)
                for (&s, b) in st.chunks.range(..keep_behind) {
                    let e = s.saturating_add(b.len() as u64);
                    let pinned = s < DIRECT_CACHE_PIN_HEAD_BYTES || e > tail_pin;
                    if !pinned || allow_pin_evict {
                        victim = Some(s);
                        break;
                    }
                }
                // 2. Furthest chunk beyond (cursor + read-ahead window)
                if victim.is_none() {
                    for (&s, b) in st.chunks.range(window_end..).rev() {
                        let e = s.saturating_add(b.len() as u64);
                        let pinned = s < DIRECT_CACHE_PIN_HEAD_BYTES || e > tail_pin;
                        if !pinned || allow_pin_evict {
                            victim = Some(s);
                            break;
                        }
                    }
                }
                // 3. Fallback: furthest chunk outside [cursor .. cursor + 16 MiB]
                if victim.is_none() {
                    let cur = st.read_cursor;
                    victim = st
                        .chunks
                        .iter()
                        .filter(|&(&s, b)| {
                            let e = s.saturating_add(b.len() as u64);
                            let in_hot = e > cur && s < protect_ahead_end;
                            let pinned = s < DIRECT_CACHE_PIN_HEAD_BYTES || e > tail_pin;
                            !in_hot && (!pinned || allow_pin_evict)
                        })
                        .max_by_key(|&(&s, _)| s.abs_diff(cur))
                        .map(|(&s, _)| s);
                }
                let Some(key) = victim else {
                    break;
                };
                if let Some(removed) = st.chunks.remove(&key) {
                    st.cached_bytes = st.cached_bytes.saturating_sub(removed.len());
                } else {
                    break;
                }
            }
        }
        self.notify.notify_waiters();
    }

    fn read_contiguous(
        &self,
        url: &str,
        req_start: u64,
        req_end: Option<u64>,
    ) -> Option<DirectCacheHit> {
        let st = self.state.lock().ok()?;
        if st.url != url || !st.accepts_ranges || st.total_size == 0 || req_start >= st.total_size {
            return None;
        }
        let end = req_end
            .map(|e| e.min(st.total_size - 1))
            .unwrap_or(st.total_size - 1);
        if req_start > end {
            return None;
        }
        let mut slices = Vec::new();
        let mut cursor = req_start;
        while cursor <= end {
            let Some((&chunk_start, buf)) = st.chunks.range(..=cursor).next_back() else {
                break;
            };
            let chunk_end_excl = chunk_start.saturating_add(buf.len() as u64);
            if cursor >= chunk_end_excl {
                break;
            }
            let rel_start = (cursor - chunk_start) as usize;
            let avail = (chunk_end_excl - cursor) as usize;
            let want = (end - cursor + 1).min(avail as u64) as usize;
            slices.push((Arc::clone(buf), rel_start, rel_start + want));
            cursor = cursor.saturating_add(want as u64);
        }
        if cursor == req_start {
            return None;
        }
        Some(DirectCacheHit {
            content_type: st.content_type.clone(),
            total_size: st.total_size,
            req_start,
            req_end: end,
            next_offset: cursor,
            slices,
        })
    }
}

/// Adaptive upstream concurrency & bandwidth guard.
/// Keeps healthy streams uncapped, but serializes handshakes on rate-sensitive
/// hosts (R2, workers.dev, Google Drive, PixelDrain) and engages a smooth
/// 3.5 MiB/s (~28 Mbps) pacing cap whenever upstream returns HTTP 429 so
/// rate-limited 4K/1080p streams remain watchable instead of failing.
#[derive(Default)]
struct RateGuard {
    handshake_gate: tokio::sync::Mutex<Option<Instant>>,
    throttle_state: Mutex<ThrottleState>,
    rate_limit_events: AtomicUsize,
}

#[derive(Default)]
struct ThrottleState {
    throttled_until: Option<Instant>,
    next_budget_at: Option<Instant>,
    hits_in_window: u32,
}

const THROTTLE_WINDOW_SECS: u64 = 40;
const THROTTLED_BYTES_PER_SEC_LIGHT: u64 = 8_000_000; // ~64 Mbps after 1st 429 (safe for 4K DV/HDR)
const THROTTLED_BYTES_PER_SEC_STRICT: u64 = 3_800_000; // ~30 Mbps on repeated 429s
const RATE_SENSITIVE_HANDSHAKE_GAP_MS: u64 = 60;
const THROTTLED_HANDSHAKE_GAP_MS: u64 = 250;

impl RateGuard {
    fn is_rate_sensitive_url(url: &str) -> bool {
        let lower = url.to_ascii_lowercase();
        lower.contains("r2.cloudflarestorage.com")
            || lower.contains(".workers.dev")
            || lower.contains("googleusercontent.com")
            || lower.contains("hubcloud.")
    }

    fn note_rate_limited(&self) {
        self.rate_limit_events.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut st) = self.throttle_state.lock() {
            let now = Instant::now();
            if st.throttled_until.is_some_and(|u| now < u) {
                st.hits_in_window = st.hits_in_window.saturating_add(1);
            } else {
                st.hits_in_window = 1;
            }
            st.throttled_until = Some(now + Duration::from_secs(THROTTLE_WINDOW_SECS));
        }
    }

    fn rate_limited_count(&self) -> usize {
        self.rate_limit_events.load(Ordering::Relaxed)
    }

    fn is_throttled(&self) -> bool {
        self.throttle_state
            .lock()
            .ok()
            .and_then(|st| st.throttled_until)
            .is_some_and(|until| Instant::now() < until)
    }

    async fn wait_handshake_slot(&self, url: &str) {
        let throttled = self.is_throttled();
        if !throttled && !Self::is_rate_sensitive_url(url) {
            return;
        }
        let gap = Duration::from_millis(if throttled {
            THROTTLED_HANDSHAKE_GAP_MS
        } else {
            RATE_SENSITIVE_HANDSHAKE_GAP_MS
        });
        let mut last = self.handshake_gate.lock().await;
        if let Some(prev) = *last {
            let elapsed = prev.elapsed();
            if elapsed < gap {
                tokio::time::sleep(gap - elapsed).await;
            }
        }
        *last = Some(Instant::now());
    }

    async fn pace_bytes(&self, len: usize) {
        if len == 0 {
            return;
        }
        let sleep_dur = {
            let Ok(mut st) = self.throttle_state.lock() else {
                return;
            };
            let now = Instant::now();
            if !st.throttled_until.is_some_and(|until| now < until) {
                st.throttled_until = None;
                st.next_budget_at = None;
                st.hits_in_window = 0;
                return;
            }
            let cap = if st.hits_in_window <= 1 {
                THROTTLED_BYTES_PER_SEC_LIGHT
            } else {
                THROTTLED_BYTES_PER_SEC_STRICT
            };
            let chunk_dur = Duration::from_nanos(
                (len as u64)
                    .saturating_mul(1_000_000_000)
                    .saturating_div(cap)
                    .max(1),
            );
            let start = st.next_budget_at.map_or(now, |t| t.max(now));
            let next = start + chunk_dur;
            st.next_budget_at = Some(next);
            start.checked_duration_since(now)
        };
        if let Some(dur) = sleep_dur
            && dur >= Duration::from_millis(2)
        {
            tokio::time::sleep(dur.min(Duration::from_millis(500))).await;
        }
    }
}

/// Ordered HLS media playlists seen by the proxy so the segment handler can
/// prefetch upcoming segments concurrently even when segment URLs are opaque hashes.
#[derive(Default)]
struct HlsPlaylistTracker {
    playlists: Mutex<std::collections::VecDeque<Vec<String>>>,
}

impl HlsPlaylistTracker {
    fn record_segments(&self, segments: Vec<String>) {
        if segments.is_empty() {
            return;
        }
        let Ok(mut lock) = self.playlists.lock() else {
            return;
        };
        if let Some(existing) = lock.iter_mut().find(|p| p.first() == segments.first()) {
            *existing = segments;
            return;
        }
        if lock.len() >= 4 {
            lock.pop_front();
        }
        lock.push_back(segments);
    }

    fn lookup_and_next(&self, url: &str, count: usize) -> Option<Vec<String>> {
        let lock = self.playlists.lock().ok()?;
        for list in lock.iter().rev() {
            if let Some(idx) = list.iter().position(|u| u == url) {
                let end = (idx + 1 + count).min(list.len());
                return Some(list[idx + 1..end].to_vec());
            }
        }
        None
    }
}

struct ReadAheadState {
    url: String,
    total_size: u64,
    forward_all_headers: bool,
    cursor: u64,
    generation: u64,
    target_workers: usize,
    max_workers: usize,
    active_workers: usize,
    in_flight_ranges: Vec<(u64, u64)>,
    completed_since_ramp: u32,
    consecutive_failures: u32,
    last_429_count: usize,
    fatal_error: Option<String>,
    coordinator_running: bool,
    active_readers: usize,
    last_reader_activity: Instant,
    cancel_notify: Arc<tokio::sync::Notify>,
}

impl Default for ReadAheadState {
    fn default() -> Self {
        Self {
            url: String::new(),
            total_size: 0,
            forward_all_headers: true,
            cursor: 0,
            generation: 0,
            target_workers: 4,
            max_workers: 8,
            active_workers: 0,
            in_flight_ranges: Vec::new(),
            completed_since_ramp: 0,
            consecutive_failures: 0,
            last_429_count: 0,
            fatal_error: None,
            coordinator_running: false,
            active_readers: 0,
            last_reader_activity: Instant::now(),
            cancel_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

/// Multi-connection segmented read-ahead scheduler for direct Range-capable
/// streams. Keeps up to 128 MiB buffered ahead of the player cursor in
/// DirectRangeCache, scales worker concurrency up on per-connection-throttled
/// hosts (e.g. PixelDrain, slow R2 edges), and immediately scales down on 429.
struct ReadAheadEngine {
    inner: Mutex<ReadAheadState>,
    wake_coordinator: Arc<tokio::sync::Notify>,
}

impl Default for ReadAheadEngine {
    fn default() -> Self {
        Self {
            inner: Mutex::new(ReadAheadState::default()),
            wake_coordinator: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

struct ReaderGuard {
    engine: Arc<ReadAheadEngine>,
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        if let Ok(mut st) = self.engine.inner.lock() {
            st.active_readers = st.active_readers.saturating_sub(1);
            st.last_reader_activity = Instant::now();
        }
        self.engine.wake_coordinator.notify_one();
    }
}

struct InFlightRangeGuard {
    engine: Arc<ReadAheadEngine>,
    cache_notify: Arc<tokio::sync::Notify>,
    range: (u64, u64),
    count_as_worker: bool,
}

impl Drop for InFlightRangeGuard {
    fn drop(&mut self) {
        if let Ok(mut st) = self.engine.inner.lock() {
            if let Some(pos) = st.in_flight_ranges.iter().position(|&r| r == self.range) {
                st.in_flight_ranges.swap_remove(pos);
            }
            if self.count_as_worker {
                st.active_workers = st.active_workers.saturating_sub(1);
            }
        }
        self.engine.wake_coordinator.notify_one();
        self.cache_notify.notify_waiters();
    }
}

impl ReadAheadEngine {
    fn host_concurrency_profile(url: &str) -> (usize, usize) {
        let lower = url.to_ascii_lowercase();
        let (init, max) = if lower.contains("pixeldrain.") {
            // PixelDrain enforces a 4-concurrent-TCP-socket limit over HTTP/1.1
            // (socket #5 returns 403); 4 parallel sockets maximize speed cleanly.
            (4, 4)
        } else if lower.contains("r2.cloudflarestorage.com") {
            // Start at 4 workers after warm chunk 0 succeeds, ramping up to 8 on
            // healthy edges (3.5x-4x speedup); immediately halves on any 429.
            (4, 8)
        } else if lower.contains(".workers.dev") || lower.contains("googleusercontent.com") {
            (2, 4)
        } else {
            (6, 8)
        };
        if cfg!(target_os = "android") {
            (init.min(4), max.min(4))
        } else {
            (init, max)
        }
    }

    fn register_external_in_flight(
        self: &Arc<Self>,
        url: &str,
        total_size: u64,
        range: (u64, u64),
        cache_notify: Arc<tokio::sync::Notify>,
    ) -> InFlightRangeGuard {
        if let Ok(mut st) = self.inner.lock() {
            if st.url != url {
                let (init, max) = Self::host_concurrency_profile(url);
                st.url = url.to_string();
                st.total_size = total_size;
                st.cursor = 0;
                st.generation = st.generation.wrapping_add(1);
                st.target_workers = init;
                st.max_workers = max;
                st.in_flight_ranges.clear();
                st.completed_since_ramp = 0;
                st.consecutive_failures = 0;
                st.fatal_error = None;
                st.cancel_notify.notify_waiters();
                st.cancel_notify = Arc::new(tokio::sync::Notify::new());
            }
            st.in_flight_ranges.push(range);
        }
        InFlightRangeGuard {
            engine: Arc::clone(self),
            cache_notify,
            range,
            count_as_worker: false,
        }
    }

    fn attach_reader(
        self: &Arc<Self>,
        ctx: &ProxyContext,
        url: &str,
        total_size: u64,
        forward_all_headers: bool,
        start_cursor: u64,
    ) -> ReaderGuard {
        let should_spawn = {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            let same_url = st.url == url && st.total_size == total_size;
            let far_seek = !same_url
                || start_cursor < st.cursor.saturating_sub(READAHEAD_BEHIND_KEEP_BYTES)
                || start_cursor > st.cursor.saturating_add(READAHEAD_WINDOW_BYTES / 2);

            if !same_url {
                let (init, max) = Self::host_concurrency_profile(url);
                st.url = url.to_string();
                st.total_size = total_size;
                st.forward_all_headers = forward_all_headers;
                st.target_workers = init;
                st.max_workers = max;
                st.last_429_count = ctx.rate_guard.rate_limited_count();
                st.completed_since_ramp = 0;
                st.consecutive_failures = 0;
                st.fatal_error = None;
                st.cursor = start_cursor;
                st.generation = st.generation.wrapping_add(1);
                st.cancel_notify.notify_waiters();
                st.cancel_notify = Arc::new(tokio::sync::Notify::new());
            } else {
                st.forward_all_headers = forward_all_headers;
                st.fatal_error = None;
                st.consecutive_failures = 0;
                if far_seek {
                    st.cursor = start_cursor;
                    st.generation = st.generation.wrapping_add(1);
                    st.cancel_notify.notify_waiters();
                    st.cancel_notify = Arc::new(tokio::sync::Notify::new());
                } else {
                    st.cursor = start_cursor;
                }
            }
            st.active_readers = st.active_readers.saturating_add(1);
            st.last_reader_activity = now;
            if !st.coordinator_running {
                st.coordinator_running = true;
                true
            } else {
                false
            }
        };
        ctx.direct_cache.set_read_cursor(url, start_cursor);
        if should_spawn {
            let engine = Arc::clone(self);
            let ctx_clone = ctx.clone();
            tokio::spawn(async move {
                engine.run_coordinator(ctx_clone).await;
            });
        }
        self.wake_coordinator.notify_one();
        ReaderGuard {
            engine: Arc::clone(self),
        }
    }

    fn advance_cursor(&self, cache: &DirectRangeCache, url: &str, cursor: u64) {
        let should_wake = {
            let Ok(mut st) = self.inner.lock() else {
                return;
            };
            if st.url != url {
                return;
            }
            st.last_reader_activity = Instant::now();
            if cursor > st.cursor {
                let stride = READAHEAD_BLOCK_BYTES / 2;
                let crossed = cursor / stride != st.cursor / stride;
                st.cursor = cursor;
                crossed
            } else {
                false
            }
        };
        cache.set_read_cursor(url, cursor);
        if should_wake {
            self.wake_coordinator.notify_one();
        }
    }

    fn fatal_error(&self, url: &str) -> Option<String> {
        let st = self.inner.lock().ok()?;
        if st.url == url {
            st.fatal_error.clone()
        } else {
            None
        }
    }

    fn next_unassigned_block(cache: &DirectRangeCache, st: &ReadAheadState) -> Option<(u64, u64)> {
        if st.total_size == 0 || st.cursor >= st.total_size {
            return None;
        }
        let window_end = st
            .cursor
            .saturating_add(READAHEAD_WINDOW_BYTES)
            .min(st.total_size);
        let mut scan = st.cursor;
        while scan < window_end {
            let cached_end = cache.contiguous_end_from(&st.url, scan, window_end);
            if cached_end > scan {
                scan = cached_end;
                continue;
            }
            if let Some(&(_, inf_end)) = st
                .in_flight_ranges
                .iter()
                .find(|&&(s, e)| s <= scan && scan < e)
            {
                scan = inf_end;
                continue;
            }
            let next_boundary = ((scan / READAHEAD_BLOCK_BYTES) + 1)
                .saturating_mul(READAHEAD_BLOCK_BYTES)
                .min(st.total_size)
                .min(window_end);
            let mut block_end = next_boundary;
            if let Some(next_cached) = cache.next_cached_start_after(&st.url, scan, block_end) {
                block_end = block_end.min(next_cached);
            }
            for &(s, _) in &st.in_flight_ranges {
                if s > scan && s < block_end {
                    block_end = s;
                }
            }
            if block_end > scan {
                return Some((scan, block_end));
            }
            scan = scan.saturating_add(1);
        }
        None
    }

    async fn run_coordinator(self: Arc<Self>, ctx: ProxyContext) {
        loop {
            let mut to_spawn: Vec<(String, u64, u64, u64, bool, Arc<tokio::sync::Notify>)> =
                Vec::new();
            let idle_shutdown = {
                let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                let cur_429 = ctx.rate_guard.rate_limited_count();
                if cur_429 > st.last_429_count {
                    st.last_429_count = cur_429;
                    st.target_workers = (st.target_workers / 2).max(1);
                    st.completed_since_ramp = 0;
                }

                if st.fatal_error.is_some()
                    || (st.active_readers == 0
                        && st.last_reader_activity.elapsed() > Duration::from_secs(20))
                {
                    st.coordinator_running = false;
                    true
                } else {
                    while st.active_workers < st.target_workers {
                        let Some((b_start, b_end)) =
                            Self::next_unassigned_block(&ctx.direct_cache, &st)
                        else {
                            break;
                        };
                        st.in_flight_ranges.push((b_start, b_end));
                        st.active_workers += 1;
                        to_spawn.push((
                            st.url.clone(),
                            b_start,
                            b_end,
                            st.generation,
                            st.forward_all_headers,
                            Arc::clone(&st.cancel_notify),
                        ));
                    }
                    false
                }
            };

            if idle_shutdown {
                break;
            }

            for (url, b_start, b_end, epoch, forward_all, cancel) in to_spawn {
                let engine_clone = Arc::clone(&self);
                let ctx_clone = ctx.clone();
                tokio::spawn(async move {
                    engine_clone
                        .fetch_block_worker(
                            ctx_clone,
                            url,
                            b_start,
                            b_end,
                            epoch,
                            forward_all,
                            cancel,
                        )
                        .await;
                });
            }

            let _ = tokio::time::timeout(Duration::from_secs(5), self.wake_coordinator.notified())
                .await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_block_worker(
        self: Arc<Self>,
        ctx: ProxyContext,
        url: String,
        block_start: u64,
        block_end_excl: u64,
        epoch: u64,
        forward_all_headers: bool,
        cancel: Arc<tokio::sync::Notify>,
    ) {
        let _guard = InFlightRangeGuard {
            engine: Arc::clone(&self),
            cache_notify: Arc::clone(&ctx.direct_cache.notify),
            range: (block_start, block_end_excl),
            count_as_worker: true,
        };

        let range_hdr = format!("bytes={block_start}-{}", block_end_excl - 1);
        let resp = tokio::select! {
            r = send_upstream_with_retry(
                &ctx.client,
                "GET",
                &url,
                &ctx.auth_headers,
                forward_all_headers,
                Some(&range_hdr),
                &ctx.rate_guard,
            ) => r,
            _ = cancel.notified() => return,
        };

        let upstream = match resp {
            Ok(r) => r,
            Err(e) => {
                let mut st = self.inner.lock().unwrap_or_else(|err| err.into_inner());
                if st.generation == epoch && st.url == url {
                    st.consecutive_failures = st.consecutive_failures.saturating_add(1);
                    if st.consecutive_failures >= 8 {
                        st.fatal_error = Some(e);
                    }
                }
                return;
            }
        };

        let status = upstream.status();
        let valid_206 = status == reqwest::StatusCode::PARTIAL_CONTENT
            && upstream
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_content_range_start_end_u64)
                .is_some_and(|(rs, _)| rs == block_start);

        if !valid_206 {
            let mut st = self.inner.lock().unwrap_or_else(|err| err.into_inner());
            if st.generation == epoch && st.url == url {
                // Many CDNs (e.g. PixelDrain over HTTP/1.1) reject excess
                // concurrent connections with 403/429/503 while existing
                // streams continue healthy. Auto-discover and clamp max_workers
                // instead of aborting the active playback stream.
                let is_concurrency_reject = matches!(
                    status,
                    reqwest::StatusCode::FORBIDDEN
                        | reqwest::StatusCode::TOO_MANY_REQUESTS
                        | reqwest::StatusCode::SERVICE_UNAVAILABLE
                );
                if is_concurrency_reject && st.target_workers > 1 {
                    let capped = st
                        .active_workers
                        .saturating_sub(1)
                        .min(st.target_workers / 2)
                        .max(1);
                    st.max_workers = st.max_workers.min(capped).max(1);
                    st.target_workers = st.target_workers.min(st.max_workers);
                    st.completed_since_ramp = 0;
                    return;
                }
                st.consecutive_failures = st.consecutive_failures.saturating_add(1);
                let is_fatal_status = matches!(
                    status,
                    reqwest::StatusCode::UNAUTHORIZED
                        | reqwest::StatusCode::FORBIDDEN
                        | reqwest::StatusCode::NOT_FOUND
                        | reqwest::StatusCode::GONE
                        | reqwest::StatusCode::RANGE_NOT_SATISFIABLE
                );
                if (is_fatal_status
                    && st.target_workers == 1
                    && block_start <= st.cursor + READAHEAD_BLOCK_BYTES
                    && st.consecutive_failures >= 3)
                    || st.consecutive_failures >= 10
                {
                    st.fatal_error = Some(format!("HTTP {}", status.as_u16()));
                }
            }
            return;
        }

        let mut stream = upstream.bytes_stream();
        let mut cursor = block_start;
        let mut pending = Vec::with_capacity(READAHEAD_COALESCE_LEADING_BYTES);
        let mut pending_start = block_start;

        while cursor < block_end_excl {
            let next = tokio::select! {
                c = tokio::time::timeout(
                    Duration::from_secs(CHUNK_IDLE_TIMEOUT_SECS),
                    stream.next(),
                ) => c,
                _ = cancel.notified() => break,
            };
            match next {
                Ok(Some(Ok(chunk))) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    let remaining = (block_end_excl - cursor) as usize;
                    let take = chunk.len().min(remaining);
                    if pending.is_empty() {
                        pending_start = cursor;
                    }
                    pending.extend_from_slice(&chunk[..take]);
                    cursor = cursor.saturating_add(take as u64);

                    let (stale, near_reader) = {
                        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                        let is_stale = st.generation != epoch || block_end_excl <= st.cursor;
                        let is_near =
                            pending_start <= st.cursor.saturating_add(READAHEAD_BLOCK_BYTES);
                        (is_stale, is_near)
                    };
                    if stale {
                        break;
                    }

                    let flush_threshold = if near_reader {
                        READAHEAD_COALESCE_LEADING_BYTES
                    } else {
                        READAHEAD_COALESCE_BACKGROUND_BYTES
                    };
                    if pending.len() >= flush_threshold || cursor >= block_end_excl {
                        ctx.direct_cache.insert(&url, pending_start, &pending);
                        pending.clear();
                    }
                    ctx.rate_guard.pace_bytes(take).await;
                }
                Ok(Some(Err(_))) | Ok(None) | Err(_) => break,
            }
        }

        if !pending.is_empty() {
            ctx.direct_cache.insert(&url, pending_start, &pending);
        }

        if cursor > block_start {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if st.generation == epoch && st.url == url {
                st.consecutive_failures = 0;
                if cursor >= block_end_excl && !ctx.rate_guard.is_throttled() {
                    st.completed_since_ramp = st.completed_since_ramp.saturating_add(1);
                    if st.completed_since_ramp >= 2 && st.target_workers < st.max_workers {
                        st.target_workers += 1;
                        st.completed_since_ramp = 0;
                    }
                }
            }
        }
    }
}

enum WarmReady {
    Stream {
        res: reqwest::Response,
        stream_offset: u64,
    },
    /// Block 0 (0..2 MiB) is actively draining into DirectRangeCache; players
    /// should read directly from DirectRangeCache + ReadAheadEngine.
    Draining,
}

enum WarmState {
    InFlight {
        url: String,
        rx: tokio::sync::oneshot::Receiver<Result<WarmReady, String>>,
        abort: tokio::task::AbortHandle,
    },
    Ready {
        url: String,
        ready: WarmReady,
    },
}

#[derive(Clone)]
struct ProxyContext {
    proxy_port: u16,
    token: String,
    client: reqwest::Client,
    auth_headers: Arc<Vec<(String, String)>>,
    target_host: Option<String>,
    subtitle_url: Option<String>,
    max_height: Option<u64>,
    segment_cache: Arc<SegmentCache>,
    manifest_cache: Arc<Mutex<Option<CachedManifest>>>,
    extra_hosts: Arc<Mutex<Vec<String>>>,
    warm_direct: Arc<tokio::sync::Mutex<Option<WarmState>>>,
    direct_cache: Arc<DirectRangeCache>,
    rate_guard: Arc<RateGuard>,
    read_ahead: Arc<ReadAheadEngine>,
    hls_tracker: Arc<HlsPlaylistTracker>,
}
struct ConnectionGuard {
    conns: Arc<AtomicUsize>,
    activity: Arc<Mutex<Instant>>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.conns.fetch_sub(1, Ordering::Relaxed);
        if let Ok(mut lock) = self.activity.lock() {
            *lock = Instant::now();
        }
    }
}

pub fn spawn_sidecar(
    target_url: &str,
    headers: &[(String, String)],
    subtitle_url: Option<&str>,
    max_height: Option<u64>,
) -> Result<(String, std::process::Child), String> {
    let exe = std::env::current_exe()
        .ok()
        .or_else(|| std::env::args().next().map(PathBuf::from))
        .ok_or_else(|| "unable to locate current executable".to_string())?;

    let token = {
        use rand::RngExt;
        format!("{:032x}", rand::rng().random::<u128>())
    };
    let headers_json = serde_json::json!({"token": token, "headers": headers}).to_string();
    let sub_arg = subtitle_url.unwrap_or("");
    let height_arg = max_height.map(|h| h.to_string()).unwrap_or_default();

    let mut cmd = Command::new(exe);
    cmd.args(["--proxy-for-vlc", target_url, sub_arg, &height_arg]);
    cmd.stdin(Stdio::piped());
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::null());
    crate::player::configure_detached_process(&mut cmd);

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn proxy sidecar: {e}"))?;

    {
        use std::io::Write as _;
        let Some(mut stdin) = child.stdin.take() else {
            let _ = child.kill();
            let _ = child.wait();
            return Err("failed to capture sidecar stdin".to_string());
        };
        if stdin.write_all(headers_json.as_bytes()).is_err() || stdin.write_all(b"\n").is_err() {
            let _ = child.kill();
            let _ = child.wait();
            return Err("failed to send headers to proxy sidecar".to_string());
        }
    }

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "failed to capture sidecar stdout".to_string())?;

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        let mut line = String::new();
        let _ = std::io::BufReader::new(stdout).read_line(&mut line);
        let _ = tx.send(line);
    });

    let line = rx.recv_timeout(Duration::from_secs(8)).map_err(|_| {
        let _ = child.kill();
        let _ = child.wait();
        "proxy sidecar timed out waiting for PORT line".to_string()
    })?;

    let port: u16 = line
        .trim()
        .strip_prefix("PORT ")
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            format!("proxy sidecar returned unexpected output: {line:?}")
        })?;

    let encoded_target = encode_proxy_path_only(target_url);
    let proxy_path = if let Some(rest) = encoded_target.strip_prefix("https://") {
        format!("/https/{rest}")
    } else if let Some(rest) = encoded_target.strip_prefix("http://") {
        format!("/http/{rest}")
    } else {
        format!("/https/{encoded_target}")
    };

    Ok((
        format!("http://127.0.0.1:{port}/{token}{proxy_path}"),
        child,
    ))
}

pub async fn run_sidecar(
    target_url: String,
    subtitle_url: Option<String>,
    max_height: Option<u64>,
) {
    if !target_url.contains("://") {
        log::error!("proxy sidecar requires a target URL, got: {target_url}");
        return;
    }
    let headers_line = tokio::task::spawn_blocking(|| {
        use std::io::BufRead as _;
        let mut line = String::new();
        let _ = std::io::stdin().lock().read_line(&mut line);
        line
    })
    .await
    .unwrap_or_default();
    let (token, headers): (String, Vec<(String, String)>) =
        match serde_json::from_str::<serde_json::Value>(headers_line.trim()) {
            Ok(serde_json::Value::Object(map)) => {
                let token = map
                    .get("token")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let headers = map
                    .get("headers")
                    .map(|v| serde_json::from_value(v.clone()).unwrap_or_default())
                    .unwrap_or_default();
                (token, headers)
            }
            _ => (String::new(), Vec::new()),
        };
    if token.is_empty() {
        log::error!("proxy sidecar received no token on stdin; exiting");
        return;
    }

    let is_dash = crate::player::is_dash_url(&target_url);
    let client = crate::net::build_http_client(|| {
        let builder = crate::net::http_client_builder_base()
            .user_agent(crate::net::DEFAULT_BROWSER_USER_AGENT)
            .pool_max_idle_per_host(32)
            .connect_timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                if attempt.previous().len() >= 10 {
                    attempt.error("too many redirects")
                } else if (attempt.url().scheme() == "http"
                    && attempt
                        .previous()
                        .last()
                        .is_some_and(|u| u.scheme() == "https"))
                    || !is_safe_proxy_url(attempt.url().as_str())
                {
                    attempt.stop()
                } else {
                    attempt.follow()
                }
            }));
        // Use distinct pooled HTTP/1.1 TCP sockets for both DASH and segmented
        // direct read-ahead workers: each parallel worker gets its own TCP cwnd
        // (proven 1.5x-2.1x faster than single-TCP HTTP/2 on high-RTT links)
        // while pool_max_idle_per_host(32) reuses warm TLS sockets on seeks.
        builder.http1_only()
    });

    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(_) => return,
    };

    let port = match listener.local_addr() {
        Ok(addr) => addr.port(),
        Err(_) => return,
    };

    println!("PORT {port}");
    use std::io::Write;
    let _ = std::io::stdout().flush();

    let active_connections = Arc::new(AtomicUsize::new(0));
    let last_activity = Arc::new(Mutex::new(Instant::now()));

    let watchdog_conns = Arc::clone(&active_connections);
    let watchdog_activity = Arc::clone(&last_activity);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let conns = watchdog_conns.load(Ordering::Relaxed);
            let elapsed = match watchdog_activity.lock() {
                Ok(lock) => lock.elapsed(),
                Err(poisoned) => poisoned.into_inner().elapsed(),
            };
            if conns == 0 && elapsed > Duration::from_secs(WATCHDOG_IDLE_SECS) {
                std::process::exit(0);
            }
        }
    });

    let ctx = ProxyContext {
        proxy_port: port,
        token: token.clone(),
        client,
        auth_headers: Arc::new(headers),
        target_host: extract_host_authority(&target_url),
        subtitle_url,
        max_height,
        segment_cache: Arc::new(SegmentCache::default()),
        manifest_cache: Arc::new(Mutex::new(None)),
        extra_hosts: Arc::new(Mutex::new(Vec::new())),
        warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
        direct_cache: Arc::new(DirectRangeCache::default()),
        rate_guard: Arc::new(RateGuard::default()),
        read_ahead: Arc::new(ReadAheadEngine::default()),
        hls_tracker: Arc::new(HlsPlaylistTracker::default()),
    };

    if is_dash {
        let warm_ctx = ctx.clone();
        let warm_url = target_url.clone();
        tokio::spawn(async move {
            warmup_dash_sidecar(&warm_ctx, &warm_url).await;
        });
    } else if is_safe_proxy_url(&target_url) {
        // Pre-connect once with GET Range: bytes=0-2097151 while the player boots.
        // For Range-capable files >= 4 MiB, seed the first chunk into DirectRangeCache
        // and continue draining block 0 (0..2 MiB) in the background so MPC-HC's probe
        // and Lavf's Range: bytes=0- read immediately from RAM while ReadAheadEngine
        // saturates blocks 1..N in parallel.
        let (tx, rx) = tokio::sync::oneshot::channel();
        let warm_url = encode_proxy_path_only(&target_url);
        let warm_client = ctx.client.clone();
        let warm_headers = Arc::clone(&ctx.auth_headers);
        let warm_cache = Arc::clone(&ctx.direct_cache);
        let warm_guard = Arc::clone(&ctx.rate_guard);
        let warm_engine = Arc::clone(&ctx.read_ahead);
        let warm_slot = Arc::clone(&ctx.warm_direct);
        let warm_url_task = warm_url.clone();
        let handle = tokio::spawn(async move {
            let init_range = format!("bytes=0-{}", READAHEAD_BLOCK_BYTES - 1);
            let mut res = send_upstream_with_retry(
                &warm_client,
                "GET",
                &warm_url_task,
                &warm_headers,
                true,
                Some(&init_range),
                &warm_guard,
            )
            .await;
            if let Ok(ref r) = res
                && r.status() == reqwest::StatusCode::RANGE_NOT_SATISFIABLE
            {
                res = send_upstream_with_retry(
                    &warm_client,
                    "GET",
                    &warm_url_task,
                    &warm_headers,
                    true,
                    Some("bytes=0-"),
                    &warm_guard,
                )
                .await;
            }
            let out = match res {
                Ok(mut resp) if resp.status().is_success() => {
                    let is_hls = is_hls_response(&resp, &warm_url_task);
                    let mut stream_offset = 0u64;
                    let mut drain_target: Option<(u64, u64)> = None;
                    if !is_hls && !is_subtitle_url(&warm_url_task) {
                        let ct = resp
                            .headers()
                            .get(reqwest::header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("application/octet-stream")
                            .to_string();
                        let is_206 = resp.status() == reqwest::StatusCode::PARTIAL_CONTENT;
                        let total = if is_206 {
                            resp.headers()
                                .get(reqwest::header::CONTENT_RANGE)
                                .and_then(|v| v.to_str().ok())
                                .and_then(parse_content_range_total_u64)
                        } else {
                            resp.content_length()
                        };
                        let range_end_excl = if is_206 {
                            resp.headers()
                                .get(reqwest::header::CONTENT_RANGE)
                                .and_then(|v| v.to_str().ok())
                                .and_then(parse_content_range_start_end_u64)
                                .map(|(_, end)| end.saturating_add(1))
                        } else {
                            None
                        };
                        let accepts = is_206
                            || resp
                                .headers()
                                .get(reqwest::header::ACCEPT_RANGES)
                                .and_then(|v| v.to_str().ok())
                                .is_some_and(|v| v.eq_ignore_ascii_case("bytes"));
                        if let Some(total_size) = total
                            && total_size > 0
                        {
                            warm_cache.record_meta(&warm_url_task, &ct, total_size, accepts);
                            if let Ok(Ok(Some(first_chunk))) =
                                tokio::time::timeout(Duration::from_secs(6), resp.chunk()).await
                                && !first_chunk.is_empty()
                            {
                                warm_cache.insert(&warm_url_task, 0, &first_chunk);
                                stream_offset = first_chunk.len() as u64;
                            }
                            if is_206 && total_size >= READAHEAD_MIN_FILE_SIZE {
                                let end_excl = range_end_excl
                                    .unwrap_or(READAHEAD_BLOCK_BYTES)
                                    .min(total_size);
                                drain_target = Some((total_size, end_excl));
                            }
                        }
                    }
                    if let Some((total_size, end_excl)) = drain_target {
                        if stream_offset < end_excl {
                            let in_flight_guard = warm_engine.register_external_in_flight(
                                &warm_url_task,
                                total_size,
                                (stream_offset, end_excl),
                                Arc::clone(&warm_cache.notify),
                            );
                            let drain_cache = Arc::clone(&warm_cache);
                            let drain_guard = Arc::clone(&warm_guard);
                            let drain_url = warm_url_task.clone();
                            tokio::spawn(async move {
                                let _g = in_flight_guard;
                                let mut stream = resp.bytes_stream();
                                let mut cursor = stream_offset;
                                let mut pending =
                                    Vec::with_capacity(READAHEAD_COALESCE_LEADING_BYTES);
                                let mut pending_start = cursor;
                                while cursor < end_excl {
                                    match tokio::time::timeout(
                                        Duration::from_secs(CHUNK_IDLE_TIMEOUT_SECS),
                                        stream.next(),
                                    )
                                    .await
                                    {
                                        Ok(Some(Ok(chunk))) => {
                                            if chunk.is_empty() {
                                                continue;
                                            }
                                            let take =
                                                chunk.len().min((end_excl - cursor) as usize);
                                            if pending.is_empty() {
                                                pending_start = cursor;
                                            }
                                            pending.extend_from_slice(&chunk[..take]);
                                            cursor = cursor.saturating_add(take as u64);
                                            if pending.len() >= READAHEAD_COALESCE_LEADING_BYTES
                                                || cursor >= end_excl
                                            {
                                                drain_cache.insert(
                                                    &drain_url,
                                                    pending_start,
                                                    &pending,
                                                );
                                                pending.clear();
                                            }
                                            drain_guard.pace_bytes(take).await;
                                        }
                                        _ => break,
                                    }
                                }
                                if !pending.is_empty() {
                                    drain_cache.insert(&drain_url, pending_start, &pending);
                                }
                            });
                        }
                        Ok(WarmReady::Draining)
                    } else {
                        Ok(WarmReady::Stream {
                            res: resp,
                            stream_offset,
                        })
                    }
                }
                Ok(resp) => Err(format!("HTTP {}", resp.status().as_u16())),
                Err(e) => Err(e),
            };
            let _ = tx.send(out);
            tokio::time::sleep(Duration::from_secs(12)).await;
            let mut guard = warm_slot.lock().await;
            let matches = match guard.as_ref() {
                Some(WarmState::InFlight { url, .. } | WarmState::Ready { url, .. }) => {
                    url == &warm_url_task
                }
                None => false,
            };
            if matches {
                *guard = None;
            }
        });
        let abort = handle.abort_handle();
        let mut guard = ctx.warm_direct.lock().await;
        *guard = Some(WarmState::InFlight {
            url: warm_url,
            rx,
            abort,
        });
    }
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(conn) => {
                let _ = conn.0.set_nodelay(true);
                conn
            }
            Err(err) => {
                log::warn!("transient proxy accept error: {err}");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let conn_ctx = ctx.clone();
        let active_conns = Arc::clone(&active_connections);
        let activity = Arc::clone(&last_activity);

        active_conns.fetch_add(1, Ordering::Relaxed);
        {
            if let Ok(mut lock) = activity.lock() {
                *lock = Instant::now();
            }
        }

        tokio::spawn(async move {
            let _guard = ConnectionGuard {
                conns: active_conns,
                activity,
            };
            let _ = handle_connection(stream, &conn_ctx).await;
        });
    }
}

pub(crate) fn is_safe_proxy_url(raw_url: &str) -> bool {
    let Ok(parsed) = url::Url::parse(raw_url) else {
        return false;
    };
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return false;
    }
    let Some(host) = parsed.host() else {
        return false;
    };
    if crate::config::is_test_environment() {
        return true;
    }
    !is_forbidden_proxy_host(&host)
}

fn is_forbidden_proxy_host(host: &url::Host<&str>) -> bool {
    match host {
        url::Host::Domain(domain) => {
            let lower = domain.to_ascii_lowercase();
            lower == "localhost"
                || lower.ends_with(".localhost")
                || lower.ends_with(".local")
                || lower.ends_with(".internal")
        }
        url::Host::Ipv4(ip) => {
            ip.is_loopback()
                || ip.is_private()
                || ip.is_link_local()
                || ip.is_unspecified()
                || ip.is_broadcast()
                || ip.is_documentation()
        }
        url::Host::Ipv6(ip) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
                || ip.to_ipv4_mapped().is_some_and(|v4| {
                    v4.is_loopback() || v4.is_private() || v4.is_link_local() || v4.is_unspecified()
                })
        }
    }
}

pub(crate) fn extract_host_authority(url: &str) -> Option<String> {
    let after_scheme = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let authority = after_scheme.split('/').next()?;
    if authority.is_empty() {
        None
    } else {
        Some(authority.to_string())
    }
}

pub(crate) fn should_forward_header(forward_all: bool, name: &str) -> bool {
    forward_all || name.eq_ignore_ascii_case("user-agent") || name.eq_ignore_ascii_case("referer")
}

async fn read_line_capped(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> std::io::Result<Option<String>> {
    let mut buf = Vec::new();
    let mut limited = tokio::io::AsyncReadExt::take(&mut *reader, MAX_LINE_BYTES as u64 + 2);
    let n = limited.read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > MAX_LINE_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "request line too large",
        ));
    }
    Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
}

fn is_too_large(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::InvalidData
}

async fn handle_connection(
    stream: TcpStream,
    ctx: &ProxyContext,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let proxy_port = ctx.proxy_port;
    let client = &ctx.client;
    let auth_headers = ctx.auth_headers.as_slice();
    let target_host = ctx.target_host.as_deref();
    let subtitle_url = ctx.subtitle_url.as_deref();
    let max_height = ctx.max_height;
    let (reader, writer) = stream.into_split();
    let mut buf_reader = BufReader::new(reader);
    let mut writer = tokio::io::BufWriter::with_capacity(LOCAL_WRITER_CAPACITY, writer);

    loop {
        let request_line = match read_line_capped(&mut buf_reader).await {
            Ok(Some(line)) => line,
            Ok(None) => return Ok(()),
            Err(e) if is_too_large(&e) => {
                writer
                    .write_all(b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await?;
                writer.flush().await?;
                return Ok(());
            }
            Err(e) => return Err(Box::new(e)),
        };

        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("GET");
        let path_and_query_raw = parts.next().unwrap_or("/");
        let path_and_query_owned;
        let path_and_query: &str = if ctx.token.is_empty() {
            path_and_query_raw
        } else {
            let expected = format!("/{}/", ctx.token);
            match path_and_query_raw.strip_prefix(expected.as_str()) {
                Some(rest) => {
                    path_and_query_owned = format!("/{rest}");
                    &path_and_query_owned
                }
                None => {
                    let response =
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    writer.write_all(response.as_bytes()).await?;
                    writer.flush().await?;
                    return Ok(());
                }
            }
        };

        let mut range_header = None;
        let mut user_agent_header = None;
        let mut client_close = false;
        let mut header_count = 0usize;
        loop {
            let header_line = match read_line_capped(&mut buf_reader).await {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(e) if is_too_large(&e) => {
                    writer
                        .write_all(b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await?;
                    writer.flush().await?;
                    return Ok(());
                }
                Err(e) => return Err(Box::new(e)),
            };
            let trimmed = header_line.trim();
            if trimmed.is_empty() {
                break;
            }
            header_count += 1;
            if header_count > MAX_HEADERS {
                writer
                    .write_all(b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await?;
                writer.flush().await?;
                return Ok(());
            }
            if let Some((name, val)) = trimmed.split_once(':') {
                if name.trim().eq_ignore_ascii_case("range") {
                    range_header = Some(val.trim().to_string());
                } else if name.trim().eq_ignore_ascii_case("user-agent") {
                    user_agent_header = Some(val.trim().to_string());
                } else if name.trim().eq_ignore_ascii_case("connection") {
                    if val.trim().eq_ignore_ascii_case("close") {
                        client_close = true;
                    }
                }
            }
        }

        if !matches!(method, "GET" | "HEAD") {
            let response = "HTTP/1.1 405 Method Not Allowed\r\nAllow: GET, HEAD\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            writer.write_all(response.as_bytes()).await?;
            writer.flush().await?;
            return Ok(());
        }

        let target_url = match extract_target_url(path_and_query) {
            Some(url) => url,
            None => {
                let response =
                    "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                writer.write_all(response.as_bytes()).await?;
                writer.flush().await?;
                return Ok(());
            }
        };
        let extracted_host = extract_host_authority(&target_url);
        let sub_host = subtitle_url.and_then(extract_host_authority);
        let extra_hosts_snapshot: Vec<String> = ctx
            .extra_hosts
            .lock()
            .map(|hosts| hosts.clone())
            .unwrap_or_default();
        let is_allowed = is_safe_proxy_url(&target_url)
            && proxy_host_allowed(
                extracted_host.as_deref(),
                target_host,
                sub_host.as_deref(),
                &extra_hosts_snapshot,
            );
        if !is_allowed {
            let response =
                "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            writer.write_all(response.as_bytes()).await?;
            writer.flush().await?;
            return Ok(());
        }

        let forward_all_headers = extracted_host.as_deref() == target_host;

        if method == "GET" && crate::player::is_dash_url(&target_url) {
            let cached_mpd = ctx.manifest_cache.lock().ok().and_then(|g| {
                g.as_ref()
                    .filter(|(u, _)| u == &target_url)
                    .map(|(_, b)| Arc::clone(b))
            });
            if let Some(rewritten_bytes) = cached_mpd {
                let conn_header = if client_close {
                    "Connection: close\r\n"
                } else {
                    "Connection: keep-alive\r\n"
                };
                let headers_out = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/dash+xml\r\nContent-Length: {}\r\n{conn_header}\r\n",
                    rewritten_bytes.len()
                );
                writer.write_all(headers_out.as_bytes()).await?;
                writer.write_all(&rewritten_bytes).await?;
                writer.flush().await?;
                if client_close {
                    return Ok(());
                }
                continue;
            }
        }

        if method == "GET" && is_m4s_segment(&target_url) {
            for next_url in next_dash_segment_urls(&target_url, PREFETCH_LOOKAHEAD) {
                if !ctx.segment_cache.contains_or_in_flight(&next_url) {
                    let cache_clone = Arc::clone(&ctx.segment_cache);
                    let client_clone = client.clone();
                    let headers_clone = Arc::clone(&ctx.auth_headers);
                    tokio::spawn(async move {
                        let _ = fetch_or_get_segment(
                            &cache_clone,
                            &client_clone,
                            &next_url,
                            &headers_clone,
                            forward_all_headers,
                        )
                        .await;
                    });
                }
            }

            match fetch_or_get_segment(
                &ctx.segment_cache,
                client,
                &target_url,
                auth_headers,
                forward_all_headers,
            )
            .await
            {
                Ok((seg_status, content_type, seg_bytes)) => {
                    let conn_hdr = if client_close { "close" } else { "keep-alive" };
                    let total = seg_bytes.len();
                    let parsed_range = range_header
                        .as_deref()
                        .and_then(|r| parse_byte_range_request(r, total));
                    let (out_status, content_range_hdr, body_slice) = if seg_status.is_success()
                        && let Some((start, end)) = parsed_range
                    {
                        (
                            reqwest::StatusCode::PARTIAL_CONTENT,
                            format!("Content-Range: bytes {start}-{end}/{total}\r\n"),
                            &seg_bytes[start..=end],
                        )
                    } else {
                        (seg_status, String::new(), seg_bytes.as_ref())
                    };
                    let response_hdr = format!(
                        "HTTP/1.1 {} {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{content_range_hdr}Accept-Ranges: bytes\r\nConnection: {conn_hdr}\r\n\r\n",
                        out_status.as_u16(),
                        out_status.canonical_reason().unwrap_or("OK"),
                        body_slice.len()
                    );
                    writer.write_all(response_hdr.as_bytes()).await?;
                    writer.write_all(body_slice).await?;
                    writer.flush().await?;
                    if client_close {
                        return Ok(());
                    }
                    continue;
                }
                Err(e) => {
                    let body = format!("Gateway Error: {e}");
                    let response = format!(
                        "HTTP/1.1 502 Bad Gateway\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    writer.write_all(response.as_bytes()).await?;
                    writer.flush().await?;
                    return Ok(());
                }
            }
        }

        if method == "GET"
            && let Some(next_hls_urls) = ctx
                .hls_tracker
                .lookup_and_next(&target_url, HLS_PREFETCH_LOOKAHEAD)
        {
            for next_url in next_hls_urls {
                if !ctx.segment_cache.contains_or_in_flight(&next_url) {
                    let cache_clone = Arc::clone(&ctx.segment_cache);
                    let client_clone = client.clone();
                    let headers_clone = Arc::clone(&ctx.auth_headers);
                    let guard_clone = Arc::clone(&ctx.rate_guard);
                    let fwd = extract_host_authority(&next_url).as_deref() == target_host;
                    tokio::spawn(async move {
                        let _ = fetch_or_get_hls_segment(
                            &cache_clone,
                            &client_clone,
                            &next_url,
                            &headers_clone,
                            fwd,
                            &guard_clone,
                        )
                        .await;
                    });
                }
            }

            match fetch_or_get_hls_segment(
                &ctx.segment_cache,
                client,
                &target_url,
                auth_headers,
                forward_all_headers,
                &ctx.rate_guard,
            )
            .await
            {
                Ok((seg_status, content_type, seg_bytes)) => {
                    let conn_hdr = if client_close { "close" } else { "keep-alive" };
                    let total = seg_bytes.len();
                    let parsed_range = range_header
                        .as_deref()
                        .and_then(|r| parse_byte_range_request(r, total));
                    let (out_status, content_range_hdr, body_slice) = if seg_status.is_success()
                        && let Some((start, end)) = parsed_range
                    {
                        (
                            reqwest::StatusCode::PARTIAL_CONTENT,
                            format!("Content-Range: bytes {start}-{end}/{total}\r\n"),
                            &seg_bytes[start..=end],
                        )
                    } else {
                        (seg_status, String::new(), seg_bytes.as_ref())
                    };
                    let response_hdr = format!(
                        "HTTP/1.1 {} {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{content_range_hdr}Accept-Ranges: bytes\r\nConnection: {conn_hdr}\r\n\r\n",
                        out_status.as_u16(),
                        out_status.canonical_reason().unwrap_or("OK"),
                        body_slice.len()
                    );
                    writer.write_all(response_hdr.as_bytes()).await?;
                    writer.write_all(body_slice).await?;
                    writer.flush().await?;
                    if client_close {
                        return Ok(());
                    }
                    continue;
                }
                Err(e) => {
                    let body = format!("Gateway Error: {e}");
                    let response = format!(
                        "HTTP/1.1 502 Bad Gateway\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    writer.write_all(response.as_bytes()).await?;
                    writer.flush().await?;
                    return Ok(());
                }
            }
        }

        let range_is_open_start = range_header
            .as_deref()
            .is_some_and(|r| r.trim().eq_ignore_ascii_case("bytes=0-"));
        let range_starts_at_zero = range_header
            .as_deref()
            .and_then(parse_open_or_closed_range_u64)
            .is_some_and(|(s, _)| s == 0);
        let is_mpc_probe = range_header.is_none()
            && user_agent_header
                .as_deref()
                .is_some_and(|ua| ua.starts_with("MPC-HC"));

        // If the single startup warm request is still connecting for this URL,
        // wait for it to populate DirectRangeCache before issuing any request so
        // MPC-HC's opening probe (GET without Range) + Lavf's Range: bytes=0-...
        // share ONE upstream connection instead of duplicating block 0 or 429ing.
        if method == "GET"
            && !is_subtitle_url(&target_url)
            && !crate::player::is_dash_url(&target_url)
            && (range_header.is_none() || range_starts_at_zero)
        {
            await_warm_direct_ready(&ctx.warm_direct, &target_url).await;
        }

        // Serve initial GET without Range (e.g. MPC-HC's header probe) straight
        // from DirectRangeCache when offset 0 is already cached. If MPC-HC closes
        // right after reading headers (within 35ms), the warm upstream stream is
        // preserved untouched for Lavf's Range: bytes=0- connection 5ms later.
        if method == "GET"
            && range_header.is_none()
            && !is_subtitle_url(&target_url)
            && !crate::player::is_dash_url(&target_url)
            && let Some(hit) = ctx.direct_cache.read_contiguous(&target_url, 0, None)
        {
            let keep_alive = !client_close;
            let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
            let ct = if hit.content_type.is_empty() {
                "application/octet-stream"
            } else {
                hit.content_type.as_str()
            };
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: {conn_hdr}\r\n\r\n",
                hit.total_size
            );
            if writer.write_all(hdr.as_bytes()).await.is_err() || writer.flush().await.is_err() {
                return Ok(());
            }
            for (buf, s, e) in hit.slices {
                if writer.write_all(&buf[s..e]).await.is_err() {
                    return Ok(());
                }
            }
            if writer.flush().await.is_err() {
                return Ok(());
            }
            if hit.next_offset > hit.req_end {
                if !keep_alive {
                    return Ok(());
                }
                continue;
            }
            // MPC-HC's initial header probe always disconnects right after
            // reading the response headers + first few KB. Briefly watch for
            // EOF before claiming the warm stream or attaching read-ahead workers.
            if is_mpc_probe {
                tokio::select! {
                    _ = wait_client_eof(&mut buf_reader) => return Ok(()),
                    _ = tokio::time::sleep(Duration::from_millis(35)) => {}
                }
            }
            if hit.total_size >= READAHEAD_MIN_FILE_SIZE {
                let ok = stream_from_read_ahead(
                    ctx,
                    &target_url,
                    hit.total_size,
                    forward_all_headers,
                    hit.next_offset,
                    hit.req_end,
                    &mut writer,
                    &mut buf_reader,
                    !keep_alive,
                )
                .await?;
                if !ok || !keep_alive {
                    return Ok(());
                }
                continue;
            }
            if let Some(warm_res) =
                take_ready_warm_at(&ctx.warm_direct, &target_url, hit.next_offset).await
            {
                let ok = stream_response_body(
                    warm_res,
                    &mut writer,
                    &mut buf_reader,
                    !keep_alive,
                    Some((&ctx.direct_cache, &target_url, hit.next_offset)),
                    &ctx.rate_guard,
                )
                .await?;
                if !ok || !keep_alive {
                    return Ok(());
                }
                continue;
            }
            let cont_range = format!("bytes={}-", hit.next_offset);
            let Ok(upstream_cont) = send_upstream_with_retry(
                client,
                "GET",
                &target_url,
                auth_headers,
                forward_all_headers,
                Some(&cont_range),
                &ctx.rate_guard,
            )
            .await
            else {
                return Ok(());
            };
            let valid_offset = upstream_cont.status() == reqwest::StatusCode::PARTIAL_CONTENT
                && upstream_cont
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range_start_end_u64)
                    .is_some_and(|(rs, _)| rs == hit.next_offset);
            if !valid_offset {
                return Ok(());
            }
            let ok = stream_response_body(
                upstream_cont,
                &mut writer,
                &mut buf_reader,
                !keep_alive,
                Some((&ctx.direct_cache, &target_url, hit.next_offset)),
                &ctx.rate_guard,
            )
            .await?;
            if !ok || !keep_alive {
                return Ok(());
            }
            continue;
        }

        // Accelerated multi-connection read-ahead path for Range-capable media
        // files >= 4 MiB. Keeps up to 128 MiB buffered ahead of playback in RAM
        // across parallel Range workers so per-connection throttled CDNs saturate
        // the full internet link without buffering. Small closed probes & MKV
        // tail Cues probes skip this path so they never reset the playback cursor.
        if method == "GET"
            && !is_subtitle_url(&target_url)
            && !crate::player::is_dash_url(&target_url)
            && let Some(range_str) = range_header.as_deref()
            && let Some((req_start, req_end_opt)) = parse_open_or_closed_range_u64(range_str)
            && let Some((cached_ct, total_size, true)) = ctx.direct_cache.meta(&target_url)
            && total_size >= READAHEAD_MIN_FILE_SIZE
            && req_start < total_size
        {
            let req_end = req_end_opt
                .map(|e| e.min(total_size - 1))
                .unwrap_or(total_size - 1);
            let req_len = req_end.saturating_sub(req_start).saturating_add(1);
            let is_tail_probe = req_start >= total_size.saturating_sub(READAHEAD_TAIL_PROBE_BYTES);
            let is_small_closed_probe =
                req_end_opt.is_some() && req_len <= READAHEAD_SMALL_RANGE_PROBE_BYTES;
            if !is_tail_probe && !is_small_closed_probe {
                if req_start > 0 {
                    clear_warm_direct(&ctx.warm_direct).await;
                }
                let keep_alive = !client_close;
                let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
                let ct = if cached_ct.is_empty() {
                    "application/octet-stream"
                } else {
                    cached_ct.as_str()
                };
                // Attach reader + wait for the first byte at req_start before
                // committing HTTP 206 headers so an expired URL returns 502 cleanly.
                let _reader_guard = ctx.read_ahead.attach_reader(
                    ctx,
                    &target_url,
                    total_size,
                    forward_all_headers,
                    req_start,
                );
                let first_ready = wait_for_read_ahead_first_byte(
                    ctx,
                    &target_url,
                    req_start,
                    &mut buf_reader,
                    !keep_alive,
                )
                .await;
                match first_ready {
                    Ok(true) => {}
                    Ok(false) => return Ok(()),
                    Err(err_msg) => {
                        let body = format!("Gateway Error: {err_msg}");
                        let response = format!(
                            "HTTP/1.1 502 Bad Gateway\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        writer.write_all(response.as_bytes()).await?;
                        writer.flush().await?;
                        return Ok(());
                    }
                }
                let hdr = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Type: {ct}\r\nContent-Length: {req_len}\r\nContent-Range: bytes {req_start}-{req_end}/{total_size}\r\nAccept-Ranges: bytes\r\nConnection: {conn_hdr}\r\n\r\n"
                );
                if writer.write_all(hdr.as_bytes()).await.is_err() {
                    return Ok(());
                }
                let ok = stream_from_read_ahead_attached(
                    ctx,
                    &target_url,
                    req_start,
                    req_end,
                    &mut writer,
                    &mut buf_reader,
                    !keep_alive,
                )
                .await?;
                if !ok || !keep_alive {
                    return Ok(());
                }
                continue;
            }
        }

        // Serve recently streamed byte ranges directly from RAM (rolling cache
        // with pinned MKV header/EOF cues) and either attach the live pre-warmed
        // stream (0 extra requests!) or pre-open the upstream continuation in
        // parallel. Makes probes, audio-track switches, and short seeks instant.
        if method == "GET"
            && !is_subtitle_url(&target_url)
            && !crate::player::is_dash_url(&target_url)
            && let Some(range_str) = range_header.as_deref()
            && let Some((req_start, req_end_opt)) = parse_open_or_closed_range_u64(range_str)
            && let Some(hit) = ctx
                .direct_cache
                .read_contiguous(&target_url, req_start, req_end_opt)
        {
            if req_start > 0 {
                clear_warm_direct(&ctx.warm_direct).await;
            }
            let total_resp_len = hit.req_end - hit.req_start + 1;
            let keep_alive = !client_close;
            let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
            let ct = if hit.content_type.is_empty() {
                "application/octet-stream"
            } else {
                hit.content_type.as_str()
            };
            let need_continuation = hit.next_offset <= hit.req_end;
            let warm_cont = if need_continuation && req_start == 0 && req_end_opt.is_none() {
                take_ready_warm_at(&ctx.warm_direct, &target_url, hit.next_offset).await
            } else {
                None
            };
            let cont_handle = if need_continuation && warm_cont.is_none() {
                let cont_range = if req_end_opt.is_none() {
                    format!("bytes={}-", hit.next_offset)
                } else {
                    format!("bytes={}-{}", hit.next_offset, hit.req_end)
                };
                let c_client = client.clone();
                let c_url = target_url.clone();
                let c_headers = Arc::clone(&ctx.auth_headers);
                let c_guard = Arc::clone(&ctx.rate_guard);
                Some(tokio::spawn(async move {
                    send_upstream_with_retry(
                        &c_client,
                        "GET",
                        &c_url,
                        &c_headers,
                        forward_all_headers,
                        Some(&cont_range),
                        &c_guard,
                    )
                    .await
                }))
            } else {
                None
            };

            let hdr = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Type: {ct}\r\nContent-Length: {total_resp_len}\r\nContent-Range: bytes {}-{}/{}\r\nAccept-Ranges: bytes\r\nConnection: {conn_hdr}\r\n\r\n",
                hit.req_start, hit.req_end, hit.total_size
            );
            if writer.write_all(hdr.as_bytes()).await.is_err() || writer.flush().await.is_err() {
                if let Some(h) = cont_handle {
                    h.abort();
                }
                return Ok(());
            }
            for (buf, s, e) in hit.slices {
                if writer.write_all(&buf[s..e]).await.is_err() {
                    if let Some(h) = cont_handle {
                        h.abort();
                    }
                    return Ok(());
                }
            }
            if writer.flush().await.is_err() {
                if let Some(h) = cont_handle {
                    h.abort();
                }
                return Ok(());
            }
            if let Some(warm_res) = warm_cont {
                let ok = stream_response_body(
                    warm_res,
                    &mut writer,
                    &mut buf_reader,
                    !keep_alive,
                    Some((&ctx.direct_cache, &target_url, hit.next_offset)),
                    &ctx.rate_guard,
                )
                .await?;
                if !ok || !keep_alive {
                    return Ok(());
                }
                continue;
            }
            if let Some(mut handle) = cont_handle {
                let cont_res = if !keep_alive {
                    tokio::select! {
                        res = &mut handle => res,
                        _ = wait_client_eof(&mut buf_reader) => {
                            handle.abort();
                            return Ok(());
                        }
                    }
                } else {
                    handle.await
                };
                let Ok(Ok(upstream_cont)) = cont_res else {
                    return Ok(());
                };
                let valid_offset = upstream_cont.status() == reqwest::StatusCode::PARTIAL_CONTENT
                    && upstream_cont
                        .headers()
                        .get(reqwest::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(parse_content_range_start_end_u64)
                        .is_some_and(|(rs, _)| rs == hit.next_offset);
                if !valid_offset {
                    return Ok(());
                }
                let ok = stream_response_body(
                    upstream_cont,
                    &mut writer,
                    &mut buf_reader,
                    !keep_alive,
                    Some((&ctx.direct_cache, &target_url, hit.next_offset)),
                    &ctx.rate_guard,
                )
                .await?;
                if !ok || !keep_alive {
                    return Ok(());
                }
                continue;
            }
            if !keep_alive {
                return Ok(());
            }
            continue;
        }

        let warmed_res = if method == "GET" && (range_header.is_none() || range_is_open_start) {
            take_ready_warm_at(&ctx.warm_direct, &target_url, 0).await
        } else {
            if method == "GET" {
                clear_warm_direct(&ctx.warm_direct).await;
            }
            None
        };

        let upstream_res = if let Some(res) = warmed_res {
            res
        } else {
            match send_upstream_with_retry(
                client,
                method,
                &target_url,
                auth_headers,
                forward_all_headers,
                range_header.as_deref(),
                &ctx.rate_guard,
            )
            .await
            {
                Ok(res) => res,
                Err(e) => {
                    let body = format!("Gateway Error: {e}");
                    let response = format!(
                        "HTTP/1.1 502 Bad Gateway\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    writer.write_all(response.as_bytes()).await?;
                    writer.flush().await?;
                    return Ok(());
                }
            }
        };

        // S3/R2 AWS4-presigned URLs are signed exclusively for GET and return
        // 403/405/501 to HEAD. Synthesize a clean HEAD response from a 1-byte
        // Range GET so players probing metadata never fail with 403.
        if method == "HEAD"
            && matches!(
                upstream_res.status(),
                reqwest::StatusCode::FORBIDDEN
                    | reqwest::StatusCode::METHOD_NOT_ALLOWED
                    | reqwest::StatusCode::NOT_IMPLEMENTED
            )
        {
            drop(upstream_res);
            if let Ok(probe_res) = send_upstream_with_retry(
                client,
                "GET",
                &target_url,
                auth_headers,
                forward_all_headers,
                Some("bytes=0-0"),
                &ctx.rate_guard,
            )
            .await
                && probe_res.status().is_success()
            {
                let total_len = probe_res
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range_total_u64)
                    .or_else(|| {
                        (probe_res.status() == reqwest::StatusCode::OK)
                            .then(|| probe_res.content_length())
                            .flatten()
                    });
                let ct = probe_res
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("application/octet-stream");
                let accept_ranges = probe_res.status() == reqwest::StatusCode::PARTIAL_CONTENT
                    || probe_res
                        .headers()
                        .get(reqwest::header::ACCEPT_RANGES)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.eq_ignore_ascii_case("bytes"));
                let keep_alive = !client_close && total_len.is_some();
                let mut hdr = String::from("HTTP/1.1 200 OK\r\n");
                hdr.push_str(&format!("Content-Type: {ct}\r\n"));
                if let Some(len) = total_len {
                    hdr.push_str(&format!("Content-Length: {len}\r\n"));
                }
                if accept_ranges {
                    hdr.push_str("Accept-Ranges: bytes\r\n");
                }
                hdr.push_str(if keep_alive {
                    "Connection: keep-alive\r\n\r\n"
                } else {
                    "Connection: close\r\n\r\n"
                });
                writer.write_all(hdr.as_bytes()).await?;
                writer.flush().await?;
                if !keep_alive {
                    return Ok(());
                }
                continue;
            }
            let response =
                "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            writer.write_all(response.as_bytes()).await?;
            writer.flush().await?;
            return Ok(());
        }

        let status = upstream_res.status();

        let content_length = upstream_res
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());

        let is_dash_manifest = crate::player::is_dash_url(&target_url)
            || upstream_res
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .map(|ct| ct.contains("dash+xml") || ct.contains("xml"))
                .unwrap_or(false);

        let within_manifest_limit =
            content_length.is_none_or(|len| len <= MAX_MANIFEST_BYTES as u64);

        if is_dash_manifest && status.is_success() && within_manifest_limit {
            let manifest_bytes = upstream_res.bytes().await?;
            if manifest_bytes.len() > MAX_MANIFEST_BYTES {
                let body = "Manifest too large";
                writer
                .write_all(
                    format!(
                        "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await?;
                writer.flush().await?;
                return Ok(());
            }
            let manifest_str = String::from_utf8_lossy(&manifest_bytes);
            let mpd_scheme = if target_url.starts_with("https://") {
                Some("https")
            } else if target_url.starts_with("http://") {
                Some("http")
            } else {
                None
            };
            let (rewritten, foreign_authorities) = rewrite_dash_manifest(
                &manifest_str,
                proxy_port,
                &ctx.token,
                target_host,
                mpd_scheme,
                subtitle_url,
                max_height,
            );
            register_extra_hosts(ctx, &foreign_authorities);
            let rewritten_bytes = rewritten.as_bytes();
            if !is_dynamic_mpd(&manifest_bytes)
                && let Ok(mut lock) = ctx.manifest_cache.lock()
            {
                *lock = Some((target_url.clone(), Arc::from(rewritten_bytes)));
            }

            let conn_header = if client_close {
                "Connection: close\r\n"
            } else {
                "Connection: keep-alive\r\n"
            };
            let headers_out = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/dash+xml\r\nContent-Length: {}\r\n{conn_header}\r\n",
                rewritten_bytes.len()
            );
            writer.write_all(headers_out.as_bytes()).await?;
            writer.write_all(rewritten_bytes).await?;
            writer.flush().await?;
            if client_close {
                return Ok(());
            }
            continue;
        }
        if method == "GET"
            && status.is_success()
            && within_manifest_limit
            && is_hls_response(&upstream_res, &target_url)
        {
            let final_url = upstream_res.url().clone();
            let playlist_bytes = upstream_res.bytes().await?;
            if playlist_bytes.len() <= MAX_MANIFEST_BYTES && playlist_bytes.starts_with(b"#EXTM3U")
            {
                let playlist_str = String::from_utf8_lossy(&playlist_bytes);
                let (rewritten, foreign_hosts) =
                    rewrite_hls_playlist(&playlist_str, &final_url, proxy_port, &ctx.token);
                register_extra_hosts(ctx, &foreign_hosts);
                let media_segments = extract_hls_media_segments(&playlist_str, &final_url);
                if !media_segments.is_empty() {
                    let startup_prefetch: Vec<String> = media_segments
                        .iter()
                        .take(HLS_STARTUP_PREFETCH)
                        .cloned()
                        .collect();
                    ctx.hls_tracker.record_segments(media_segments);
                    for seg_url in startup_prefetch {
                        if !ctx.segment_cache.contains_or_in_flight(&seg_url) {
                            let cache_clone = Arc::clone(&ctx.segment_cache);
                            let client_clone = client.clone();
                            let headers_clone = Arc::clone(&ctx.auth_headers);
                            let guard_clone = Arc::clone(&ctx.rate_guard);
                            let fwd = extract_host_authority(&seg_url).as_deref() == target_host;
                            tokio::spawn(async move {
                                let _ = fetch_or_get_hls_segment(
                                    &cache_clone,
                                    &client_clone,
                                    &seg_url,
                                    &headers_clone,
                                    fwd,
                                    &guard_clone,
                                )
                                .await;
                            });
                        }
                    }
                }
                let rewritten_bytes = rewritten.as_bytes();
                let conn_header = if client_close {
                    "Connection: close\r\n"
                } else {
                    "Connection: keep-alive\r\n"
                };
                let headers_out = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nContent-Length: {}\r\n{conn_header}\r\n",
                    rewritten_bytes.len()
                );
                writer.write_all(headers_out.as_bytes()).await?;
                writer.write_all(rewritten_bytes).await?;
                writer.flush().await?;
                if client_close {
                    return Ok(());
                }
                continue;
            }
            let conn_header = if client_close {
                "Connection: close\r\n"
            } else {
                "Connection: keep-alive\r\n"
            };
            let headers_out = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nContent-Length: {}\r\n{conn_header}\r\n",
                playlist_bytes.len()
            );
            writer.write_all(headers_out.as_bytes()).await?;
            writer.write_all(&playlist_bytes).await?;
            writer.flush().await?;
            if client_close {
                return Ok(());
            }
            continue;
        }

        let status_line = format!(
            "HTTP/1.1 {} {}\r\n",
            status.as_u16(),
            status.canonical_reason().unwrap_or("OK")
        );
        writer.write_all(status_line.as_bytes()).await?;
        let keep_alive = !client_close && content_length.is_some();
        let headers_bytes =
            format_proxy_response_headers(upstream_res.headers(), &target_url, keep_alive);
        writer.write_all(&headers_bytes).await?;
        writer.flush().await?;
        if method == "HEAD" {
            if !keep_alive {
                return Ok(());
            }
            continue;
        }
        let cache_offset = if method == "GET" && !is_subtitle_url(&target_url) {
            let ct = upstream_res
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream");
            if status == reqwest::StatusCode::PARTIAL_CONTENT {
                let cr = upstream_res
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok());
                if let Some((start, _)) = cr.and_then(parse_content_range_start_end_u64)
                    && let Some(total) = cr.and_then(parse_content_range_total_u64)
                {
                    ctx.direct_cache.record_meta(&target_url, ct, total, true);
                    Some(start)
                } else {
                    None
                }
            } else if status == reqwest::StatusCode::OK
                && range_header.is_none()
                && let Some(total) = content_length
            {
                let accepts = upstream_res
                    .headers()
                    .get(reqwest::header::ACCEPT_RANGES)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.eq_ignore_ascii_case("bytes"));
                ctx.direct_cache
                    .record_meta(&target_url, ct, total, accepts);
                Some(0)
            } else {
                None
            }
        } else {
            None
        };

        // If this was a cold playback GET on a Range-capable file >= 4 MiB,
        // stream the first 2 MiB from the live socket while immediately spinning
        // up parallel ReadAheadEngine workers behind it, then seamlessly switch
        // to the RAM buffer on the same HTTP response!
        let handoff_plan = if method == "GET"
            && !is_subtitle_url(&target_url)
            && !crate::player::is_dash_url(&target_url)
            && let Some(start_off) = cache_offset
            && let Some((_, total_size, true)) = ctx.direct_cache.meta(&target_url)
            && total_size >= READAHEAD_MIN_FILE_SIZE
        {
            let req_end = if status == reqwest::StatusCode::PARTIAL_CONTENT {
                upstream_res
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range_start_end_u64)
                    .map(|(_, e)| e)
                    .unwrap_or(total_size - 1)
            } else {
                total_size - 1
            };
            let span = req_end.saturating_sub(start_off).saturating_add(1);
            let is_tail = start_off >= total_size.saturating_sub(READAHEAD_TAIL_PROBE_BYTES);
            if !is_tail && span > READAHEAD_BLOCK_BYTES {
                Some((start_off, req_end, total_size))
            } else {
                None
            }
        } else {
            None
        };

        let completed = if let Some((start_off, req_end, total_size)) = handoff_plan {
            let block0_end = start_off
                .saturating_add(READAHEAD_BLOCK_BYTES)
                .min(req_end.saturating_add(1));
            let in_flight_guard = ctx.read_ahead.register_external_in_flight(
                &target_url,
                total_size,
                (start_off, block0_end),
                Arc::clone(&ctx.direct_cache.notify),
            );
            let _reader_guard = ctx.read_ahead.attach_reader(
                ctx,
                &target_url,
                total_size,
                forward_all_headers,
                start_off,
            );
            let first_bytes_limit = block0_end - start_off;
            let (ok, streamed) = stream_response_body_limited(
                upstream_res,
                &mut writer,
                &mut buf_reader,
                !keep_alive,
                Some((&ctx.direct_cache, target_url.as_str(), start_off)),
                &ctx.rate_guard,
                first_bytes_limit,
            )
            .await?;
            drop(in_flight_guard);
            if !ok {
                false
            } else {
                let next_off = start_off.saturating_add(streamed);
                if next_off <= req_end {
                    stream_from_read_ahead_attached(
                        ctx,
                        &target_url,
                        next_off,
                        req_end,
                        &mut writer,
                        &mut buf_reader,
                        !keep_alive,
                    )
                    .await?
                } else {
                    writer.flush().await?;
                    true
                }
            }
        } else {
            let cache_sink = cache_offset.map(|off| (&ctx.direct_cache, target_url.as_str(), off));
            stream_response_body(
                upstream_res,
                &mut writer,
                &mut buf_reader,
                !keep_alive,
                cache_sink,
                &ctx.rate_guard,
            )
            .await?
        };

        if !completed || !keep_alive {
            return Ok(());
        }
    }
}

fn is_m4s_segment(url: &str) -> bool {
    let clean = url
        .split('?')
        .next()
        .unwrap_or("")
        .split('#')
        .next()
        .unwrap_or("");
    clean.to_ascii_lowercase().ends_with(".m4s")
}

async fn warmup_dash_sidecar(ctx: &ProxyContext, mpd_url: &str) {
    if !is_safe_proxy_url(mpd_url) {
        log::warn!(
            "warmup blocked unsafe manifest URL: {}",
            crate::logging::sanitize_url(mpd_url)
        );
        return;
    }
    if let (Some(allowed), Some(actual)) = (
        ctx.target_host.as_deref(),
        extract_host_authority(mpd_url).as_deref(),
    ) && allowed != actual
    {
        log::warn!(
            "warmup blocked manifest URL off target host: {}",
            crate::logging::sanitize_url(mpd_url)
        );
        return;
    }
    let mut req = ctx.client.get(mpd_url);
    for (name, val) in ctx.auth_headers.iter() {
        req = req.header(name.as_str(), val.as_str());
    }
    let Ok(res) = req.send().await else {
        return;
    };
    if !res.status().is_success() {
        return;
    }
    let Ok(manifest_bytes) = res.bytes().await else {
        return;
    };
    if manifest_bytes.len() > MAX_MANIFEST_BYTES {
        return;
    }
    let manifest_str = String::from_utf8_lossy(&manifest_bytes);
    let mpd_scheme = if mpd_url.starts_with("https://") {
        Some("https")
    } else if mpd_url.starts_with("http://") {
        Some("http")
    } else {
        None
    };
    let (rewritten, foreign_authorities) = rewrite_dash_manifest(
        &manifest_str,
        ctx.proxy_port,
        &ctx.token,
        ctx.target_host.as_deref(),
        mpd_scheme,
        ctx.subtitle_url.as_deref(),
        ctx.max_height,
    );
    register_extra_hosts(ctx, &foreign_authorities);
    if !is_dynamic_mpd(&manifest_bytes)
        && let Ok(mut lock) = ctx.manifest_cache.lock()
    {
        *lock = Some((mpd_url.to_string(), Arc::from(rewritten.as_bytes())));
    }
    let Some((base_dir, _)) = mpd_url.rsplit_once('/') else {
        return;
    };
    let vid_id = if rewritten.contains("id=\"0\"") {
        "0"
    } else if rewritten.contains("id=\"1\"") {
        "1"
    } else {
        "2"
    };
    for rel in [
        format!("init-stream{vid_id}.m4s"),
        "init-stream3.m4s".to_string(),
        format!("chunk-stream{vid_id}-00001.m4s"),
        "chunk-stream3-00001.m4s".to_string(),
    ] {
        let seg_url = format!("{base_dir}/{rel}");
        let seg_host_ok = match (
            ctx.target_host.as_deref(),
            extract_host_authority(&seg_url).as_deref(),
        ) {
            (Some(allowed), Some(actual)) => allowed == actual,
            _ => true,
        };
        if seg_host_ok && !ctx.segment_cache.contains_or_in_flight(&seg_url) {
            let cache_clone = Arc::clone(&ctx.segment_cache);
            let client_clone = ctx.client.clone();
            let headers_clone = Arc::clone(&ctx.auth_headers);
            tokio::spawn(async move {
                let _ = fetch_or_get_segment(
                    &cache_clone,
                    &client_clone,
                    &seg_url,
                    &headers_clone,
                    true,
                )
                .await;
            });
        }
    }
}

fn next_dash_segment_urls(url: &str, count: u32) -> Vec<String> {
    let (base, query_suffix) = match url.find('?') {
        Some(idx) => (&url[..idx], &url[idx..]),
        None => (url, ""),
    };
    if !base.to_ascii_lowercase().ends_with(".m4s") {
        return Vec::new();
    }
    let without_ext = &base[..base.len() - 4];
    let file_stem = without_ext.rsplit('/').next().unwrap_or(without_ext);
    if let Some(init_id) = file_stem.strip_prefix("init-stream") {
        let dir_prefix = &without_ext[..without_ext.len() - file_stem.len()];
        return if init_id == "3" {
            vec![format!("{dir_prefix}init-stream0.m4s{query_suffix}")]
        } else {
            vec![format!("{dir_prefix}init-stream3.m4s{query_suffix}")]
        };
    }
    if file_stem.to_ascii_lowercase().starts_with("init") {
        return Vec::new();
    }
    let digit_count = without_ext
        .bytes()
        .rev()
        .take_while(|b| b.is_ascii_digit())
        .count();
    if digit_count == 0 || digit_count > 9 {
        return Vec::new();
    }
    let split_pos = without_ext.len() - digit_count;
    let prefix = &without_ext[..split_pos];
    if !prefix.ends_with(['-', '_', '/']) {
        return Vec::new();
    }
    let digits = &without_ext[split_pos..];
    let Ok(num) = digits.parse::<u64>() else {
        return Vec::new();
    };
    let mut out: Vec<String> = (1..=u64::from(count))
        .map(|step| {
            let next_num = num.saturating_add(step);
            format!("{prefix}{next_num:0digit_count$}.m4s{query_suffix}")
        })
        .collect();

    for vid_tag in ["chunk-stream0-", "chunk-stream1-", "chunk-stream2-"] {
        if let Some(dir_prefix) = prefix.strip_suffix(vid_tag) {
            out.push(format!(
                "{dir_prefix}chunk-stream3-{num:0digit_count$}.m4s{query_suffix}"
            ));
            let next_num = num.saturating_add(1);
            out.push(format!(
                "{dir_prefix}chunk-stream3-{next_num:0digit_count$}.m4s{query_suffix}"
            ));
            break;
        }
    }
    out
}

fn parse_content_range_total(header_val: &str) -> Option<usize> {
    let (_, total_str) = header_val.trim().split_once('/')?;
    total_str.trim().parse::<usize>().ok()
}

fn parse_content_range_total_u64(header_val: &str) -> Option<u64> {
    let (_, total_str) = header_val.trim().split_once('/')?;
    total_str.trim().parse::<u64>().ok()
}

fn parse_content_range_start_end_u64(header_val: &str) -> Option<(u64, u64)> {
    let spec = header_val.trim().strip_prefix("bytes ")?;
    let (range, _) = spec.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    Some((
        start.trim().parse::<u64>().ok()?,
        end.trim().parse::<u64>().ok()?,
    ))
}

fn parse_open_or_closed_range_u64(header_val: &str) -> Option<(u64, Option<u64>)> {
    let spec = header_val.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (start_str, end_str) = spec.split_once('-')?;
    let start = start_str.trim().parse::<u64>().ok()?;
    let end = if end_str.trim().is_empty() {
        None
    } else {
        Some(end_str.trim().parse::<u64>().ok()?)
    };
    if let Some(e) = end
        && start > e
    {
        return None;
    }
    Some((start, end))
}

fn is_subtitle_url(url: &str) -> bool {
    let clean = url
        .split('?')
        .next()
        .unwrap_or("")
        .split('#')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    clean.ends_with(".srt") || clean.ends_with(".vtt")
}

async fn wait_client_eof(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) {
    loop {
        match reader.fill_buf().await {
            Ok(&[]) | Err(_) => return,
            Ok(buf) => {
                let len = buf.len();
                reader.consume(len);
            }
        }
    }
}

async fn await_warm_direct_ready(
    slot: &Arc<tokio::sync::Mutex<Option<WarmState>>>,
    target_url: &str,
) {
    let in_flight = {
        let mut guard = slot.lock().await;
        match guard.as_ref() {
            Some(WarmState::InFlight { url, .. }) if url == target_url => guard.take(),
            _ => None,
        }
    };
    if let Some(WarmState::InFlight { url, rx, .. }) = in_flight
        && let Ok(Ok(ready)) = rx.await
    {
        let mut guard = slot.lock().await;
        if guard.is_none() {
            *guard = Some(WarmState::Ready { url, ready });
        }
    }
}

async fn take_ready_warm_at(
    slot: &Arc<tokio::sync::Mutex<Option<WarmState>>>,
    target_url: &str,
    expected_offset: u64,
) -> Option<reqwest::Response> {
    await_warm_direct_ready(slot, target_url).await;
    let mut guard = slot.lock().await;
    let matches = matches!(
        guard.as_ref(),
        Some(WarmState::Ready {
            url,
            ready: WarmReady::Stream { stream_offset, .. },
        }) if url == target_url && *stream_offset == expected_offset
    );
    if matches {
        if let Some(WarmState::Ready {
            ready: WarmReady::Stream { res, .. },
            ..
        }) = guard.take()
        {
            return Some(res);
        }
    }
    None
}

async fn wait_for_read_ahead_first_byte(
    ctx: &ProxyContext,
    target_url: &str,
    req_start: u64,
    buf_reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    watch_client_eof: bool,
) -> Result<bool, String> {
    let deadline = Instant::now() + Duration::from_secs(CHUNK_IDLE_TIMEOUT_SECS);
    loop {
        let notified = ctx.direct_cache.notify.notified();
        if ctx
            .direct_cache
            .contiguous_end_from(target_url, req_start, req_start.saturating_add(1))
            > req_start
        {
            return Ok(true);
        }
        if let Some(err) = ctx.read_ahead.fatal_error(target_url) {
            return Err(err);
        }
        let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
            return Err("read-ahead timed out waiting for initial bytes".to_string());
        };
        if watch_client_eof {
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rem.min(Duration::from_millis(250))) => {}
                _ = wait_client_eof(buf_reader) => return Ok(false),
            }
        } else {
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rem.min(Duration::from_millis(250))) => {}
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn stream_from_read_ahead(
    ctx: &ProxyContext,
    target_url: &str,
    total_size: u64,
    forward_all_headers: bool,
    start_offset: u64,
    end_inclusive: u64,
    writer: &mut tokio::io::BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    buf_reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    watch_client_eof: bool,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let _reader_guard = ctx.read_ahead.attach_reader(
        ctx,
        target_url,
        total_size,
        forward_all_headers,
        start_offset,
    );
    stream_from_read_ahead_attached(
        ctx,
        target_url,
        start_offset,
        end_inclusive,
        writer,
        buf_reader,
        watch_client_eof,
    )
    .await
}

async fn stream_from_read_ahead_attached(
    ctx: &ProxyContext,
    target_url: &str,
    start_offset: u64,
    end_inclusive: u64,
    writer: &mut tokio::io::BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    buf_reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    watch_client_eof: bool,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let mut cursor = start_offset;
    let mut last_progress = Instant::now();

    while cursor <= end_inclusive {
        let notified = ctx.direct_cache.notify.notified();
        if let Some(hit) = ctx
            .direct_cache
            .read_contiguous(target_url, cursor, Some(end_inclusive))
        {
            for (buf, s, e) in hit.slices {
                if watch_client_eof {
                    let write_res = tokio::select! {
                        r = writer.write_all(&buf[s..e]) => Some(r),
                        _ = wait_client_eof(buf_reader) => None,
                    };
                    match write_res {
                        Some(Ok(())) => {}
                        _ => return Ok(false),
                    }
                } else if writer.write_all(&buf[s..e]).await.is_err() {
                    return Ok(false);
                }
            }
            cursor = hit.next_offset;
            last_progress = Instant::now();
            ctx.read_ahead
                .advance_cursor(&ctx.direct_cache, target_url, cursor);
            continue;
        }

        // Flush everything buffered so far before waiting for the next network chunk.
        if writer.flush().await.is_err() {
            return Ok(false);
        }
        if ctx.read_ahead.fatal_error(target_url).is_some() {
            return Ok(false);
        }
        if last_progress.elapsed() >= Duration::from_secs(CHUNK_IDLE_TIMEOUT_SECS) {
            return Ok(false);
        }
        ctx.read_ahead.wake_coordinator.notify_one();

        if watch_client_eof {
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                _ = wait_client_eof(buf_reader) => return Ok(false),
            }
        } else {
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }
    writer.flush().await?;
    Ok(true)
}

async fn clear_warm_direct(slot: &Arc<tokio::sync::Mutex<Option<WarmState>>>) {
    let mut guard = slot.lock().await;
    if let Some(WarmState::InFlight { abort, .. }) = guard.take() {
        abort.abort();
    }
}

fn is_hls_response(res: &reqwest::Response, fallback_url: &str) -> bool {
    if let Some(ct) = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        let lower = ct.to_ascii_lowercase();
        if lower.contains("mpegurl") {
            return true;
        }
    }
    let path_lower = res.url().path().to_ascii_lowercase();
    if path_lower.ends_with(".m3u8") {
        return true;
    }
    fallback_url
        .split(['?', '#'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
        .ends_with(".m3u8")
}

fn wrap_proxy_abs_url(
    abs: &reqwest::Url,
    proxy_port: u16,
    token: &str,
    foreign_hosts: &mut Vec<String>,
) -> Option<String> {
    let abs_str = abs.as_str();
    if !is_safe_proxy_url(abs_str) {
        return None;
    }
    if let Some(auth) = extract_host_authority(abs_str)
        && !foreign_hosts.iter().any(|h| h == &auth)
    {
        foreign_hosts.push(auth);
    }
    let encoded = encode_proxy_path_only(abs_str);
    let path = if let Some(rest) = encoded.strip_prefix("https://") {
        format!("/https/{rest}")
    } else if let Some(rest) = encoded.strip_prefix("http://") {
        format!("/http/{rest}")
    } else {
        return None;
    };
    if token.is_empty() {
        Some(format!("http://127.0.0.1:{proxy_port}{path}"))
    } else {
        Some(format!("http://127.0.0.1:{proxy_port}/{token}{path}"))
    }
}

fn rewrite_hls_uri_attr(
    line: &str,
    base: &reqwest::Url,
    proxy_port: u16,
    token: &str,
    foreign_hosts: &mut Vec<String>,
) -> String {
    let Some(uri_pos) = line.find("URI=\"") else {
        return line.to_string();
    };
    let val_start = uri_pos + 5;
    let Some(rel_end) = line[val_start..].find('"') else {
        return line.to_string();
    };
    let raw_uri = &line[val_start..val_start + rel_end];
    let Ok(resolved) = base.join(raw_uri) else {
        return line.to_string();
    };
    let Some(proxied) = wrap_proxy_abs_url(&resolved, proxy_port, token, foreign_hosts) else {
        return line.to_string();
    };
    format!(
        "{}{}{}",
        &line[..val_start],
        proxied,
        &line[val_start + rel_end..]
    )
}

fn rewrite_hls_playlist(
    playlist: &str,
    base_url: &reqwest::Url,
    proxy_port: u16,
    token: &str,
) -> (String, Vec<String>) {
    let mut foreign_hosts = Vec::new();
    let mut out = String::with_capacity(playlist.len() + 256);
    for line in playlist.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            out.push('\n');
            continue;
        }
        if trimmed.starts_with('#') {
            out.push_str(&rewrite_hls_uri_attr(
                trimmed,
                base_url,
                proxy_port,
                token,
                &mut foreign_hosts,
            ));
            out.push('\n');
            continue;
        }
        if let Ok(resolved) = base_url.join(trimmed)
            && let Some(proxied) =
                wrap_proxy_abs_url(&resolved, proxy_port, token, &mut foreign_hosts)
        {
            out.push_str(&proxied);
        } else {
            out.push_str(trimmed);
        }
        out.push('\n');
    }
    (out, foreign_hosts)
}

fn extract_hls_media_segments(playlist: &str, base_url: &reqwest::Url) -> Vec<String> {
    if !playlist.contains("#EXTINF") {
        return Vec::new();
    }
    let mut out = Vec::new();
    for line in playlist.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Ok(resolved) = base_url.join(trimmed) {
            let abs = resolved.as_str();
            let path_lower = resolved.path().to_ascii_lowercase();
            if is_safe_proxy_url(abs) && !path_lower.ends_with(".m3u8") {
                out.push(abs.to_string());
            }
        }
    }
    out
}

async fn stream_response_body_limited(
    upstream_res: reqwest::Response,
    writer: &mut tokio::io::BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    buf_reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    watch_client_eof: bool,
    mut cache_sink: Option<(&Arc<DirectRangeCache>, &str, u64)>,
    rate_guard: &RateGuard,
    max_bytes: u64,
) -> Result<(bool, u64), Box<dyn std::error::Error + Send + Sync>> {
    let mut stream = upstream_res.bytes_stream();
    let mut sent = 0u64;
    while sent < max_bytes {
        let next_chunk = if watch_client_eof {
            tokio::select! {
                chunk = tokio::time::timeout(
                    Duration::from_secs(CHUNK_IDLE_TIMEOUT_SECS),
                    stream.next(),
                ) => chunk,
                _ = wait_client_eof(buf_reader) => {
                    return Ok((false, sent));
                }
            }
        } else {
            tokio::time::timeout(Duration::from_secs(CHUNK_IDLE_TIMEOUT_SECS), stream.next()).await
        };
        match next_chunk {
            Ok(Some(Ok(chunk))) => {
                let take = chunk.len().min((max_bytes - sent) as usize);
                if take == 0 {
                    break;
                }
                let slice = &chunk[..take];
                if let Some((cache, url, ref mut offset)) = cache_sink {
                    cache.insert(url, *offset, slice);
                    *offset = offset.saturating_add(take as u64);
                }
                if writer.write_all(slice).await.is_err() {
                    return Ok((false, sent));
                }
                sent = sent.saturating_add(take as u64);
                rate_guard.pace_bytes(take).await;
            }
            Ok(Some(Err(e))) => return Err(Box::new(e)),
            Ok(None) => break,
            Err(_elapsed) => {
                let _ = writer.flush().await;
                return Ok((false, sent));
            }
        }
    }
    writer.flush().await?;
    Ok((true, sent))
}

async fn stream_response_body(
    upstream_res: reqwest::Response,
    writer: &mut tokio::io::BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    buf_reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    watch_client_eof: bool,
    cache_sink: Option<(&Arc<DirectRangeCache>, &str, u64)>,
    rate_guard: &RateGuard,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    // Decouple upstream network reads from downstream player writes via a
    // bounded channel (256 chunks ≈ 4-16 MiB) so upstream TCP cwnd stays hot
    // even while the player pauses between decode frames. Flush only when the
    // channel has no immediately queued chunks.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Arc<[u8]>, String>>(256);
    let cache_owned = cache_sink.map(|(c, u, off)| (Arc::clone(c), u.to_string(), off));
    let reader_task = tokio::spawn(async move {
        let mut stream = upstream_res.bytes_stream();
        let mut sink = cache_owned;
        loop {
            match tokio::time::timeout(Duration::from_secs(CHUNK_IDLE_TIMEOUT_SECS), stream.next())
                .await
            {
                Ok(Some(Ok(chunk))) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    let data: Arc<[u8]> = Arc::from(chunk.as_ref());
                    if let Some((ref cache, ref url, ref mut offset)) = sink {
                        cache.insert_arc(url, *offset, Arc::clone(&data));
                        *offset = offset.saturating_add(data.len() as u64);
                    }
                    if tx.send(Ok(data)).await.is_err() {
                        break;
                    }
                }
                Ok(Some(Err(e))) => {
                    let _ = tx.send(Err(e.to_string())).await;
                    break;
                }
                Ok(None) => break,
                Err(_) => {
                    let _ = tx
                        .send(Err("upstream chunk idle timeout".to_string()))
                        .await;
                    break;
                }
            }
        }
    });

    let mut completed = true;
    loop {
        let next_item = if let Ok(item) = rx.try_recv() {
            Some(item)
        } else {
            if writer.flush().await.is_err() {
                completed = false;
                break;
            }
            if watch_client_eof {
                tokio::select! {
                    item = rx.recv() => item,
                    _ = wait_client_eof(buf_reader) => {
                        completed = false;
                        break;
                    }
                }
            } else {
                rx.recv().await
            }
        };
        match next_item {
            Some(Ok(chunk)) => {
                let len = chunk.len();
                if writer.write_all(&chunk).await.is_err() {
                    completed = false;
                    break;
                }
                rate_guard.pace_bytes(len).await;
            }
            Some(Err(_)) => {
                completed = false;
                break;
            }
            None => break,
        }
    }
    drop(rx);
    reader_task.abort();
    if completed {
        writer.flush().await?;
    }
    Ok(completed)
}

fn encode_proxy_path_only(raw_url: &str) -> String {
    let (before_query, query_and_frag) = match raw_url.find(['?', '#']) {
        Some(idx) => (&raw_url[..idx], &raw_url[idx..]),
        None => (raw_url, ""),
    };
    let mut out = String::with_capacity(raw_url.len() + 16);
    for ch in before_query.chars() {
        match ch {
            ' ' => out.push_str("%20"),
            '[' => out.push_str("%5B"),
            ']' => out.push_str("%5D"),
            '"' => out.push_str("%22"),
            '<' => out.push_str("%3C"),
            '>' => out.push_str("%3E"),
            '{' => out.push_str("%7B"),
            '}' => out.push_str("%7D"),
            '|' => out.push_str("%7C"),
            '\\' => out.push_str("%5C"),
            '^' => out.push_str("%5E"),
            '\x60' => out.push_str("%60"),
            _ => out.push(ch),
        }
    }
    out.push_str(query_and_frag);
    out
}

fn is_retryable_upstream_status(status: reqwest::StatusCode) -> bool {
    matches!(
        status,
        reqwest::StatusCode::TOO_MANY_REQUESTS
            | reqwest::StatusCode::BAD_GATEWAY
            | reqwest::StatusCode::SERVICE_UNAVAILABLE
    )
}

async fn send_upstream_with_retry(
    client: &reqwest::Client,
    method: &str,
    target_url: &str,
    auth_headers: &[(String, String)],
    forward_all_headers: bool,
    range_header: Option<&str>,
    rate_guard: &RateGuard,
) -> Result<reqwest::Response, String> {
    const BACKOFFS: [Option<u64>; 5] = [Some(250), Some(600), Some(1200), Some(2200), None];
    let is_worker = target_url.to_ascii_lowercase().contains(".workers.dev/");
    for (attempt, backoff_ms) in BACKOFFS.into_iter().enumerate() {
        rate_guard.wait_handshake_slot(target_url).await;
        let mut req = match method {
            "HEAD" => client.head(target_url),
            _ => client.get(target_url),
        };
        for (name, val) in auth_headers {
            if should_forward_header(forward_all_headers, name) {
                req = req.header(name.as_str(), val.as_str());
            }
        }
        if let Some(range) = range_header {
            req = req.header("Range", range);
        }
        match req.send().await {
            Ok(res) => {
                let status = res.status();
                if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    rate_guard.note_rate_limited();
                }
                // Cloudflare workers.dev Drive proxies rotate service accounts per
                // request and return intermittent 403 downloadQuotaExceeded; retry
                // up to 3 times on GET to land on a healthy account.
                let retry_worker_quota = is_worker
                    && method == "GET"
                    && status == reqwest::StatusCode::FORBIDDEN
                    && attempt < 3;
                if let Some(default_wait) = backoff_ms
                    && (is_retryable_upstream_status(status) || retry_worker_quota)
                {
                    let wait_ms = res
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .map(|secs| secs.saturating_mul(1000).clamp(150, 5000))
                        .unwrap_or(if retry_worker_quota {
                            200 + (attempt as u64) * 150
                        } else {
                            default_wait
                        });
                    drop(res);
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                    continue;
                }
                return Ok(res);
            }
            Err(err) => {
                if let Some(wait_ms) = backoff_ms
                    && !err.is_builder()
                {
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                    continue;
                }
                return Err(err.to_string());
            }
        }
    }
    Err("upstream retries exhausted".to_string())
}

fn parse_content_range_start_end(header_val: &str) -> Option<(usize, usize)> {
    let spec = header_val.trim().strip_prefix("bytes ")?;
    let (range, _) = spec.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    Some((
        start.trim().parse::<usize>().ok()?,
        end.trim().parse::<usize>().ok()?,
    ))
}

fn parse_byte_range_request(header_val: &str, total: usize) -> Option<(usize, usize)> {
    if total == 0 {
        return None;
    }
    let spec = header_val.trim().strip_prefix("bytes=")?;
    let (start_str, end_str) = spec.split_once('-')?;
    let start = start_str.trim().parse::<usize>().ok()?;
    if start >= total {
        return None;
    }
    let end = if end_str.trim().is_empty() {
        total - 1
    } else {
        end_str.trim().parse::<usize>().ok()?.min(total - 1)
    };
    if start <= end {
        Some((start, end))
    } else {
        None
    }
}

type SegmentResult =
    Result<(reqwest::StatusCode, String, Arc<[u8]>), Box<dyn std::error::Error + Send + Sync>>;

async fn fetch_or_get_segment(
    cache: &Arc<SegmentCache>,
    client: &reqwest::Client,
    url: &str,
    auth_headers: &[(String, String)],
    forward_all_headers: bool,
) -> SegmentResult {
    if let Some((ct, data)) = cache.get(url) {
        return Ok((reqwest::StatusCode::OK, ct, data));
    }

    let (is_owner, notify, notified_fut) = match cache.in_flight.lock() {
        Ok(mut lock) => {
            if let Some(existing) = lock.get(url) {
                let n = Arc::clone(existing);
                (false, Arc::clone(&n), Some(n.notified_owned()))
            } else {
                let n = Arc::new(tokio::sync::Notify::new());
                lock.insert(url.to_string(), Arc::clone(&n));
                (true, n, None)
            }
        }
        Err(_) => (true, Arc::new(tokio::sync::Notify::new()), None),
    };

    if let Some(fut) = notified_fut {
        let _ = tokio::time::timeout(Duration::from_secs(15), fut).await;
        if let Some((ct, data)) = cache.get(url) {
            return Ok((reqwest::StatusCode::OK, ct, data));
        }
    }

    let _guard = if is_owner {
        Some(InFlightGuard {
            cache: Arc::clone(cache),
            url: url.to_string(),
            notify,
        })
    } else {
        None
    };

    let (status, content_type, data) =
        fetch_m4s_chunked(client, url, auth_headers, forward_all_headers).await?;
    if status.is_success() && !data.is_empty() && data.len() <= MAX_SEGMENT_BYTES {
        cache.insert(url.to_string(), content_type.clone(), Arc::clone(&data));
    }
    Ok((status, content_type, data))
}

async fn fetch_or_get_hls_segment(
    cache: &Arc<SegmentCache>,
    client: &reqwest::Client,
    url: &str,
    auth_headers: &[(String, String)],
    forward_all_headers: bool,
    rate_guard: &RateGuard,
) -> SegmentResult {
    if let Some((ct, data)) = cache.get(url) {
        return Ok((reqwest::StatusCode::OK, ct, data));
    }

    let (is_owner, notify, notified_fut) = match cache.in_flight.lock() {
        Ok(mut lock) => {
            if let Some(existing) = lock.get(url) {
                let n = Arc::clone(existing);
                (false, Arc::clone(&n), Some(n.notified_owned()))
            } else {
                let n = Arc::new(tokio::sync::Notify::new());
                lock.insert(url.to_string(), Arc::clone(&n));
                (true, n, None)
            }
        }
        Err(_) => (true, Arc::new(tokio::sync::Notify::new()), None),
    };

    if let Some(fut) = notified_fut {
        let _ = tokio::time::timeout(Duration::from_secs(15), fut).await;
        if let Some((ct, data)) = cache.get(url) {
            return Ok((reqwest::StatusCode::OK, ct, data));
        }
    }

    let _guard = if is_owner {
        Some(InFlightGuard {
            cache: Arc::clone(cache),
            url: url.to_string(),
            notify,
        })
    } else {
        None
    };

    let res = send_upstream_with_retry(
        client,
        "GET",
        url,
        auth_headers,
        forward_all_headers,
        None,
        rate_guard,
    )
    .await
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(std::io::Error::other(e))
    })?;
    let status = res.status();
    let content_type = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("video/mp2t")
        .to_string();
    if !status.is_success() {
        let body = crate::net::read_capped(res, 64 * 1024)
            .await
            .unwrap_or_default();
        return Ok((status, content_type, Arc::from(body.as_slice())));
    }
    let body = crate::net::read_capped(res, MAX_FULL_SEGMENT_BYTES)
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
            Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, e))
        })?;
    let data: Arc<[u8]> = Arc::from(body.as_slice());
    if !data.is_empty() && data.len() <= MAX_SEGMENT_BYTES {
        cache.insert(url.to_string(), content_type.clone(), Arc::clone(&data));
    }
    Ok((reqwest::StatusCode::OK, content_type, data))
}

fn build_segment_request(
    client: &reqwest::Client,
    url: &str,
    range: Option<String>,
    auth_headers: &[(String, String)],
    forward_all_headers: bool,
) -> reqwest::RequestBuilder {
    let mut req = client.get(url);
    if let Some(range) = range {
        req = req.header("Range", range);
    }
    for (name, val) in auth_headers {
        if should_forward_header(forward_all_headers, name) {
            req = req.header(name.as_str(), val.as_str());
        }
    }
    req
}

async fn fetch_segment_full(
    client: &reqwest::Client,
    url: &str,
    auth_headers: &[(String, String)],
    forward_all_headers: bool,
) -> SegmentResult {
    let res = build_segment_request(client, url, None, auth_headers, forward_all_headers)
        .send()
        .await?;
    let status = res.status();
    let content_type = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    if !status.is_success() {
        let body = crate::net::read_capped(res, 64 * 1024)
            .await
            .unwrap_or_default();
        return Ok((status, content_type, Arc::from(body.as_slice())));
    }
    let body = crate::net::read_capped(res, MAX_FULL_SEGMENT_BYTES)
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
            Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, e))
        })?;
    Ok((
        reqwest::StatusCode::OK,
        content_type,
        Arc::from(body.as_slice()),
    ))
}

async fn fetch_m4s_chunked(
    client: &reqwest::Client,
    url: &str,
    auth_headers: &[(String, String)],
    forward_all_headers: bool,
) -> SegmentResult {
    let first_end = DASH_RANGE_CHUNK_BYTES - 1;
    let res = build_segment_request(
        client,
        url,
        Some(format!("bytes=0-{first_end}")),
        auth_headers,
        forward_all_headers,
    )
    .send()
    .await?;
    let status = res.status();
    let content_type = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    if !status.is_success() {
        let body = crate::net::read_capped(res, 64 * 1024)
            .await
            .unwrap_or_default();
        return Ok((status, content_type, Arc::from(body.as_slice())));
    }

    if status == reqwest::StatusCode::OK {
        let body = crate::net::read_capped(res, MAX_FULL_SEGMENT_BYTES)
            .await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, e))
            })?;
        return Ok((
            reqwest::StatusCode::OK,
            content_type,
            Arc::from(body.as_slice()),
        ));
    }

    let content_range = res
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let total_opt = content_range.as_deref().and_then(parse_content_range_total);
    let Some(total) = total_opt.filter(|&t| t <= MAX_SEGMENT_BYTES) else {
        return fetch_segment_full(client, url, auth_headers, forward_all_headers).await;
    };

    let expected_first = (first_end + 1).min(total);
    if let Some((rs, re)) = content_range
        .as_deref()
        .and_then(parse_content_range_start_end)
        && (rs != 0 || re + 1 != expected_first)
    {
        return fetch_segment_full(client, url, auth_headers, forward_all_headers).await;
    }

    let first_chunk = res.bytes().await?;
    if first_chunk.len() != expected_first {
        return fetch_segment_full(client, url, auth_headers, forward_all_headers).await;
    }

    let mut ranges = Vec::new();
    let mut pos = first_chunk.len();
    while pos < total {
        let end = (pos + DASH_RANGE_CHUNK_BYTES - 1).min(total - 1);
        ranges.push((pos, end));
        pos = end + 1;
    }

    let mut assembled = Vec::with_capacity(total);
    assembled.extend_from_slice(&first_chunk);
    for batch in ranges.chunks(16) {
        let chunk_futs = batch.iter().copied().map(|(start, end)| async move {
            let sub_res = build_segment_request(
                client,
                url,
                Some(format!("bytes={start}-{end}")),
                auth_headers,
                forward_all_headers,
            )
            .send()
            .await
            .ok()?;
            if !sub_res.status().is_success() {
                return None;
            }
            if let Some((rs, re)) = sub_res
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_content_range_start_end)
                && (rs != start || re != end)
            {
                return None;
            }
            let bytes = sub_res.bytes().await.ok()?;
            if bytes.len() != end - start + 1 {
                return None;
            }
            Some(bytes)
        });
        let batch_chunks = futures::future::join_all(chunk_futs).await;
        if batch_chunks.iter().any(Option::is_none) {
            return fetch_segment_full(client, url, auth_headers, forward_all_headers).await;
        }
        for chunk in batch_chunks.into_iter().flatten() {
            assembled.extend_from_slice(&chunk);
        }
    }

    if assembled.len() != total {
        return fetch_segment_full(client, url, auth_headers, forward_all_headers).await;
    }

    Ok((reqwest::StatusCode::OK, content_type, Arc::from(assembled)))
}
fn proxy_host_allowed(
    extracted_host: Option<&str>,
    target_host: Option<&str>,
    sub_host: Option<&str>,
    extra_hosts: &[String],
) -> bool {
    match extracted_host {
        None => false,
        Some(extracted) => {
            extra_hosts.iter().any(|h| h == extracted)
                || match target_host {
                    Some(allowed) => {
                        extracted == allowed || (sub_host.is_some() && Some(extracted) == sub_host)
                    }
                    None => false,
                }
        }
    }
}

fn register_extra_hosts(ctx: &ProxyContext, authorities: &[String]) {
    if authorities.is_empty() {
        return;
    }
    if let Ok(mut lock) = ctx.extra_hosts.lock() {
        for authority in authorities {
            if !lock.iter().any(|a| a == authority) {
                lock.push(authority.clone());
            }
        }
    }
}

fn is_dynamic_mpd(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes);
    text.contains("type=\"dynamic\"") || text.contains("type='dynamic'")
}

fn format_proxy_response_headers(
    headers: &reqwest::header::HeaderMap,
    target_url: &str,
    keep_alive: bool,
) -> Vec<u8> {
    let mut out = Vec::new();
    let clean_path = target_url
        .split('?')
        .next()
        .unwrap_or("")
        .split('#')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let is_srt = clean_path.ends_with(".srt");
    let is_vtt = clean_path.ends_with(".vtt");

    for (header_name, header_val) in headers {
        let name_str = header_name.as_str();
        if (is_srt || is_vtt) && name_str.eq_ignore_ascii_case("content-type") {
            continue;
        }
        if name_str.eq_ignore_ascii_case("content-type")
            || name_str.eq_ignore_ascii_case("content-length")
            || name_str.eq_ignore_ascii_case("content-range")
            || name_str.eq_ignore_ascii_case("accept-ranges")
        {
            if let Ok(val_str) = header_val.to_str() {
                out.extend_from_slice(format!("{name_str}: {val_str}\r\n").as_bytes());
            }
        }
    }

    if headers.contains_key(reqwest::header::CONTENT_RANGE)
        && !headers.contains_key(reqwest::header::ACCEPT_RANGES)
    {
        out.extend_from_slice(b"Accept-Ranges: bytes\r\n");
    }
    if is_srt {
        out.extend_from_slice(b"Content-Type: application/x-subrip\r\n");
    } else if is_vtt {
        out.extend_from_slice(b"Content-Type: text/vtt\r\n");
    }
    if keep_alive {
        out.extend_from_slice(b"Connection: keep-alive\r\n\r\n");
    } else {
        out.extend_from_slice(b"Connection: close\r\n\r\n");
    }
    out
}

fn extract_target_url(path_and_query: &str) -> Option<String> {
    let raw = path_and_query.strip_prefix('/')?;
    if let Some(rest) = raw.strip_prefix("sub/") {
        if let Ok(decoded) = percent_encoding::percent_decode_str(rest).decode_utf8() {
            let s = decoded.into_owned();
            if s.starts_with("http://") || s.starts_with("https://") {
                return Some(s);
            }
        }
    }
    if let Some(rest) = raw.strip_prefix("https/") {
        Some(format!("https://{rest}"))
    } else if let Some(rest) = raw.strip_prefix("http/") {
        Some(format!("http://{rest}"))
    } else if raw.starts_with("proxy?") || raw.contains("&url=") || raw.starts_with("proxy?url=") {
        let query_start = raw.find('?')?;
        let query = &raw[query_start + 1..];
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k == "url" {
                    return percent_encoding::percent_decode_str(v)
                        .decode_utf8()
                        .ok()
                        .map(|s| s.into_owned())
                        .filter(|s| s.starts_with("http://") || s.starts_with("https://"));
                }
            }
        }
        None
    } else {
        None
    }
}

fn filter_dash_representations(manifest: &str, max_height: u64) -> String {
    let mut reps = Vec::new();
    let mut cursor = 0;
    while let Some(start_rel) = manifest[cursor..].find("<Representation") {
        let start = cursor + start_rel;
        let rest = &manifest[start..];
        if let Some(tag_end_rel) = rest.find('>') {
            let tag_content = &rest[..=tag_end_rel];
            if tag_content.ends_with("/>") {
                let end = start + tag_end_rel + 1;
                reps.push((start, end));
                cursor = end;
            } else if let Some(close_rel) = rest.find("</Representation>") {
                let end = start + close_rel + "</Representation>".len();
                reps.push((start, end));
                cursor = end;
            } else {
                cursor = start + tag_end_rel + 1;
            }
        } else {
            break;
        }
    }

    if reps.is_empty() {
        return manifest.to_string();
    }

    let parse_height = |block: &str| -> Option<u64> {
        let mut search = block;
        while let Some(pos) = search.find("height=") {
            let after = &search[pos + "height=".len()..];
            let quote = after.chars().next()?;
            if quote == '"' || quote == '\'' {
                let digits: String = after[1..]
                    .chars()
                    .take_while(|c| c.is_ascii_digit())
                    .collect();
                if let Ok(h) = digits.parse::<u64>() {
                    return Some(h);
                }
            }
            search = after;
        }
        None
    };

    let heights: Vec<Option<u64>> = reps
        .iter()
        .map(|&(s, e)| parse_height(&manifest[s..e]))
        .collect();
    let video_heights: Vec<u64> = heights.iter().filter_map(|&h| h).collect();
    if video_heights.is_empty() {
        return manifest.to_string();
    }

    let target_ceiling = if video_heights.iter().any(|&h| h <= max_height) {
        max_height
    } else {
        *video_heights.iter().min().unwrap_or(&max_height)
    };

    let mut out = String::with_capacity(manifest.len());
    let mut last = 0;
    for (&(s, e), h_opt) in reps.iter().zip(heights.iter()) {
        if let Some(h) = h_opt {
            if *h > target_ceiling {
                out.push_str(&manifest[last..s]);
                last = e;
            }
        }
    }
    out.push_str(&manifest[last..]);
    out
}

fn rewrite_dash_manifest(
    manifest: &str,
    proxy_port: u16,
    token: &str,
    target_host: Option<&str>,
    target_scheme: Option<&str>,
    subtitle_url: Option<&str>,
    max_height: Option<u64>,
) -> (String, Vec<String>) {
    let Some(host) = target_host else {
        return (manifest.to_string(), Vec::new());
    };

    let filtered_manifest = if let Some(limit) = max_height.filter(|&h| h > 0) {
        filter_dash_representations(manifest, limit)
    } else {
        manifest.to_string()
    };

    let https_prefix = format!("https://{host}/");
    let http_prefix = format!("http://{host}/");
    let mpd_scheme = target_scheme.unwrap_or_else(|| {
        if filtered_manifest.contains(&https_prefix) {
            "https"
        } else {
            "http"
        }
    });

    let token_prefix = if token.is_empty() {
        String::new()
    } else {
        format!("/{token}")
    };
    let proxy_https = format!("http://127.0.0.1:{proxy_port}{token_prefix}/https/{host}/");
    let proxy_http = format!("http://127.0.0.1:{proxy_port}{token_prefix}/http/{host}/");

    let same_host_rewritten = filtered_manifest
        .replace(&https_prefix, &proxy_https)
        .replace(&http_prefix, &proxy_http);
    let (mut rewritten, foreign_authorities) = rewrite_foreign_dash_urls(
        &same_host_rewritten,
        proxy_port,
        &token_prefix,
        mpd_scheme,
        host,
    );

    if let Some(sub) = subtitle_url {
        if !sub.is_empty() {
            let encoded_sub =
                percent_encoding::utf8_percent_encode(sub, percent_encoding::NON_ALPHANUMERIC);
            let sub_proxy_url =
                format!("http://127.0.0.1:{proxy_port}{token_prefix}/sub/{encoded_sub}");
            let sub_mime = match crate::service::subtitle_extension_from_url(sub) {
                "vtt" => "text/vtt",
                "ass" | "ssa" => "text/x-ssa",
                _ => "application/x-subrip",
            };
            let plain = rewritten.find("</Period>");
            let namespaced = rewritten.find("</dash:Period>");
            let closer = match (plain, namespaced) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            if let Some(idx) = closer {
                let closing_tag = if rewritten[idx..].starts_with("</dash:Period>") {
                    "</dash:Period>"
                } else {
                    "</Period>"
                };
                let sub_adaptation_set = format!(
                    r#"<AdaptationSet contentType="text" mimeType="{sub_mime}" lang="en">
    <Role schemeIdUri="urn:mpeg:dash:role:2011" value="subtitle"/>
    <Representation id="sub_en" bandwidth="1000">
      <BaseURL>{sub_proxy_url}</BaseURL>
    </Representation>
  </AdaptationSet>
{closing_tag}"#
                );
                rewritten.replace_range(idx..idx + closing_tag.len(), &sub_adaptation_set);
            }
        }
    }

    (rewritten, foreign_authorities)
}

fn rewrite_foreign_dash_urls(
    manifest: &str,
    proxy_port: u16,
    token_prefix: &str,
    mpd_scheme: &str,
    target_host: &str,
) -> (String, Vec<String>) {
    let bytes = manifest.as_bytes();
    let mut out = String::with_capacity(manifest.len() + 1024);
    let mut authorities: Vec<String> = Vec::new();
    let mut i = 0usize;
    let is_url_start = |idx: usize| -> Option<(&str, usize)> {
        if idx == 0 {
            return None;
        }
        let prev = bytes[idx - 1];
        if prev == b'"' {
            if idx < 2 || bytes[idx - 2] != b'=' {
                return None;
            }
            let mut end = idx - 2;
            while end > 0 && bytes[end - 1].is_ascii_whitespace() {
                end -= 1;
            }
            let mut start = end;
            while start > 0
                && (bytes[start - 1].is_ascii_alphanumeric()
                    || matches!(bytes[start - 1], b':' | b'_' | b'-'))
            {
                start -= 1;
            }
            let attr_name = &manifest[start..end];
            if attr_name.eq_ignore_ascii_case("schemeIdUri")
                || attr_name.len() >= 5 && attr_name[..5].eq_ignore_ascii_case("xmlns")
                || attr_name.len() >= 4 && attr_name[..4].eq_ignore_ascii_case("xsi:")
            {
                return None;
            }
        } else if prev != b'>' {
            return None;
        }
        let rest = &manifest[idx..];
        if let Some(r) = rest.strip_prefix("https://") {
            Some(("https", r.len()))
        } else if let Some(r) = rest.strip_prefix("http://") {
            Some(("http", r.len()))
        } else if rest.starts_with("//") {
            Some((mpd_scheme, rest.len()))
        } else if rest.starts_with('/') {
            Some(("", rest.len()))
        } else {
            None
        }
    };
    while i < bytes.len() {
        match is_url_start(i) {
            Some((scheme, _)) => {
                let mut end = i;
                while end < bytes.len()
                    && !matches!(
                        bytes[end],
                        b'"' | b'<' | b'>' | b'\'' | b' ' | b'\t' | b'\r' | b'\n'
                    )
                {
                    end += 1;
                }
                let token = &manifest[i..end];
                if scheme.is_empty() {
                    out.push_str(&format!(
                        "http://127.0.0.1:{proxy_port}{token_prefix}/{mpd_scheme}/{target_host}{token}"
                    ));
                } else {
                    let after_scheme = token
                        .strip_prefix("https://")
                        .or_else(|| token.strip_prefix("http://"))
                        .unwrap_or_else(|| token.strip_prefix("//").unwrap_or(token));
                    let (authority, path_and_query) = match after_scheme.find('/') {
                        Some(slash) => (&after_scheme[..slash], &after_scheme[slash..]),
                        None => (after_scheme, ""),
                    };
                    if authority.eq_ignore_ascii_case(target_host)
                        || authority == format!("127.0.0.1:{proxy_port}")
                    {
                        out.push_str(token);
                    } else {
                        if !authorities.iter().any(|a| a == authority) {
                            authorities.push(authority.to_string());
                        }
                        out.push_str(&format!(
                            "http://127.0.0.1:{proxy_port}{token_prefix}/{scheme}/{authority}{path_and_query}"
                        ));
                    }
                }
                i = end;
            }
            None => {
                let ch_len = manifest[i..].chars().next().map_or(1, |c| c.len_utf8());
                out.push_str(&manifest[i..i + ch_len]);
                i += ch_len;
            }
        }
    }
    (out, authorities)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prop_assert;

    #[test]
    fn test_parse_content_range_total() {
        assert_eq!(parse_content_range_total("bytes 0-99/1234"), Some(1234));
        assert_eq!(parse_content_range_total("bytes 0-99/*"), None);
        assert_eq!(parse_content_range_total("garbage"), None);
        assert_eq!(parse_content_range_total("bytes 0-99/"), None);
    }

    #[test]
    fn test_parse_byte_range_request() {
        assert_eq!(parse_byte_range_request("bytes=0-99", 1234), Some((0, 99)));
        assert_eq!(
            parse_byte_range_request("bytes=1200-", 1234),
            Some((1200, 1233))
        );
        assert_eq!(
            parse_byte_range_request("bytes=0-99999", 1234),
            Some((0, 1233))
        );
        assert_eq!(parse_byte_range_request("bytes=1234-2000", 1234), None);
        assert_eq!(parse_byte_range_request("bytes=500-100", 1234), None);
        assert_eq!(parse_byte_range_request("bytes=-100", 1234), None);
        assert_eq!(parse_byte_range_request("items=0-99", 1234), None);
        assert_eq!(parse_byte_range_request("bytes=0-99", 0), None);
    }

    #[test]
    fn test_extract_target_url() {
        assert_eq!(
            extract_target_url("/https/sacdn.example.com/dash/index.mpd").as_deref(),
            Some("https://sacdn.example.com/dash/index.mpd")
        );
        assert_eq!(
            extract_target_url("/http/example.com/video.mp4").as_deref(),
            Some("http://example.com/video.mp4")
        );
        assert_eq!(
            extract_target_url("/https/example.com/seg.m4s?token=abc&exp=123").as_deref(),
            Some("https://example.com/seg.m4s?token=abc&exp=123")
        );
        assert_eq!(
            extract_target_url("/proxy?url=https%3A%2F%2Fexample.com%2Ffallback.mpd").as_deref(),
            Some("https://example.com/fallback.mpd")
        );
        assert_eq!(extract_target_url("/invalid/path"), None);
    }
    #[test]
    fn test_extract_target_url_sub_rejects_non_http() {
        assert_eq!(
            extract_target_url("/sub/file%3A%2F%2F%2Fetc%2Fpasswd"),
            None
        );
        assert_eq!(extract_target_url("/sub/data%3Atext%2Fhtml%2Chello"), None);
        assert!(
            extract_target_url("/sub/https%3A%2F%2Fcdn.example.com%2Fsub.vtt")
                .as_deref()
                .unwrap_or("")
                .starts_with("https://")
        );
    }

    #[test]
    fn test_extract_host_authority_strips_path_preserves_port() {
        assert_eq!(
            extract_host_authority("https://cdn.example.com/dash/index.mpd").as_deref(),
            Some("cdn.example.com")
        );
        assert_eq!(
            extract_host_authority("http://cdn.example.com:8080/dash/index.mpd").as_deref(),
            Some("cdn.example.com:8080")
        );
        assert_eq!(extract_host_authority("not-a-url"), None);
    }
    #[test]
    fn test_host_whitelist_allows_target_and_subtitle_hosts() {
        let target_host = "video.example.com";
        let subtitle_url = "https://captions.example.com/sub.srt";
        let sub_host = extract_host_authority(subtitle_url);

        let is_allowed = |url: &str| -> bool {
            let host = extract_host_authority(url);
            host.as_deref() == Some(target_host) || (sub_host.is_some() && host == sub_host)
        };

        assert!(is_allowed("https://video.example.com/chunk.m4s"));
        assert!(is_allowed("https://captions.example.com/sub.srt"));
        assert!(!is_allowed("https://evil.example.com/steal"));
        assert!(!is_allowed("https://sub.evil.com/fake"));
    }
    proptest::proptest! {
        #[test]
        fn prop_rewrite_removes_target_host_urls(
            seg in "[A-Za-z0-9._-]{1,40}",
        ) {
            let manifest = format!(
                "<MPD><Period><BaseURL>https://cdn.example.com/dash/{seg}/</BaseURL>                 <SegmentTemplate media=\"https://cdn.example.com/dash/{seg}/$Number$.m4s\"/></Period></MPD>"
            );
            let (out, _) = rewrite_dash_manifest(
                &manifest,
                8888,
                "tok",
                Some("cdn.example.com"),
                Some("https"),
                None,
                None,
            );
            prop_assert!(!out.contains("https://cdn.example.com/"), "unrewritten target URL in {out}");
            prop_assert!(out.contains("127.0.0.1:8888"), "proxy URL missing in {out}");
            prop_assert!(out.contains("$Number$.m4s\"/>"), "self-closing tag corrupted in {out}");
        }
    }

    #[test]
    fn test_proxy_host_allowed_table() {
        type AllowCase<'a> = (
            Option<&'a str>,
            Option<&'a str>,
            Option<&'a str>,
            &'a [&'a str],
            bool,
        );
        let cases: &[AllowCase<'_>] = &[
            (
                Some("cdn.example.com"),
                Some("cdn.example.com"),
                None,
                &[],
                true,
            ),
            (
                Some("cdn.example.com:8443"),
                Some("cdn.example.com:8443"),
                None,
                &[],
                true,
            ),
            (
                Some("subs.example.com"),
                Some("cdn.example.com"),
                Some("subs.example.com"),
                &[],
                true,
            ),
            (
                Some("other.example.com"),
                Some("cdn.example.com"),
                None,
                &["other.example.com"],
                true,
            ),
            (
                Some("evil.example.com"),
                Some("cdn.example.com"),
                None,
                &[],
                false,
            ),
            (
                Some("sub.cdn.example.com"),
                Some("cdn.example.com"),
                None,
                &[],
                false,
            ),
            (
                Some("cdn.example.com.evil.com"),
                Some("cdn.example.com"),
                None,
                &[],
                false,
            ),
            (
                Some("CDN.example.com"),
                Some("cdn.example.com"),
                None,
                &[],
                false,
            ),
            (Some("cdn.example.com"), None, None, &[], false),
            (
                Some("cdn.example.com"),
                None,
                Some("cdn.example.com"),
                &[],
                false,
            ),
            (None, Some("cdn.example.com"), None, &[], false),
            (None, None, None, &["cdn.example.com"], false),
            (
                Some("127.0.0.1:9999"),
                Some("cdn.example.com"),
                None,
                &[],
                false,
            ),
        ];
        for (extracted, target, sub, extra, expected) in cases {
            let extra_owned: Vec<String> = extra.iter().map(|h| h.to_string()).collect();
            assert_eq!(
                proxy_host_allowed(*extracted, *target, *sub, &extra_owned),
                *expected,
                "case extracted={extracted:?} target={target:?} sub={sub:?} extra={extra:?}"
            );
        }
    }

    #[test]
    fn test_host_whitelist_rejects_missing_target_host() {
        let target_host: Option<&str> = None;
        let subtitle_url: Option<&str> = None;
        let sub_host = subtitle_url.and_then(extract_host_authority);

        let is_allowed = |url: &str| -> bool {
            let extracted_host = extract_host_authority(url);
            match (target_host, extracted_host.as_deref()) {
                (Some(allowed), Some(extracted)) => {
                    extracted == allowed || (sub_host.is_some() && extracted_host == sub_host)
                }
                _ => false,
            }
        };

        assert!(!is_allowed("https://video.example.com/chunk.m4s"));
        assert!(!is_allowed("http://127.0.0.1:8080"));
    }

    #[test]
    fn test_rewrite_dash_manifest_scoped_to_target_host() {
        let manifest = r#"<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" xsi:schemaLocation="urn:mpeg:dash:schema:mpd:2011 https://standards.iso.org/schema.xsd">
<Period>
  <AdaptationSet>
    <Representation id="1080p">
      <BaseURL>https://sacdn.example.com/dash/123/1080.mp4</BaseURL>
      <SegmentTemplate initialization="https://sacdn.example.com/dash/123/init.m4s" media="seg_$Number$.m4s" />
    </Representation>
  </AdaptationSet>
</Period>
</MPD>"#;

        let (rewritten, _) = rewrite_dash_manifest(
            manifest,
            8888,
            "tok123",
            Some("sacdn.example.com"),
            Some("https"),
            None,
            None,
        );
        assert!(
            rewritten.contains("https://standards.iso.org/schema.xsd"),
            "XML namespace schema must not be corrupted"
        );

        assert!(
            rewritten
                .contains("http://127.0.0.1:8888/tok123/https/sacdn.example.com/dash/123/1080.mp4"),
            "Matching host BaseURL must be rewritten to proxy route"
        );

        assert!(
            rewritten
                .contains("http://127.0.0.1:8888/tok123/https/sacdn.example.com/dash/123/init.m4s"),
            "Matching host initialization URL must be rewritten to proxy route"
        );

        assert!(
            rewritten.contains("media=\"seg_$Number$.m4s\""),
            "Relative media template must remain relative"
        );
    }

    #[test]
    fn test_rewrite_dash_manifest_foreign_urls() {
        let manifest = r#"<MPD xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><Period><BaseURL>https://sacdn.example.com/dash/</BaseURL><AdaptationSet><Role schemeIdUri="http://dashif.org/guidelines/trickmode" value="main"/><SegmentTemplate initialization="https://other-cdn.example.com/init.m4s" media="https://other-cdn.example.com/seg-$Number$.m4s"/><SegmentTemplate initialization="//audio.example.com/init.m4s" media="/dash/abs-$Number$.m4s"/></AdaptationSet></Period></MPD>"#;
        let (rewritten, authorities) = rewrite_dash_manifest(
            manifest,
            8888,
            "tok123",
            Some("sacdn.example.com"),
            Some("https"),
            None,
            None,
        );
        assert!(
            rewritten.contains("http://127.0.0.1:8888/tok123/https/other-cdn.example.com/init.m4s"),
            "other-host template URL must be proxied: {rewritten}"
        );
        assert!(
            rewritten.contains("http://127.0.0.1:8888/tok123/https/audio.example.com/init.m4s"),
            "scheme-relative URL must be proxied: {rewritten}"
        );
        assert!(
            rewritten.contains(
                "http://127.0.0.1:8888/tok123/https/sacdn.example.com/dash/abs-$Number$.m4s"
            ),
            "absolute-path URL must be proxied on target host: {rewritten}"
        );
        assert!(
            !rewritten.contains(r#"media="/dash/abs-$Number$.m4s"/>"#)
                && rewritten.contains(r#"abs-$Number$.m4s"/>"#),
            "self-closing tag must stay valid XML: {rewritten}"
        );
        assert!(
            rewritten.contains(r#"xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance""#),
            "XML namespace URI must not be rewritten: {rewritten}"
        );
        assert!(
            rewritten.contains(r#"schemeIdUri="http://dashif.org/guidelines/trickmode""#),
            "schemeIdUri must not be rewritten: {rewritten}"
        );
        assert!(!authorities.iter().any(|a| a == "www.w3.org"));
        assert!(!authorities.iter().any(|a| a == "dashif.org"));
        assert!(authorities.iter().any(|a| a == "other-cdn.example.com"));
        assert!(authorities.iter().any(|a| a == "audio.example.com"));
    }

    #[test]
    fn test_rewrite_dash_manifest_namespaced_period_and_https_scheme() {
        let manifest = r#"<dash:MPD><dash:Period><dash:AdaptationSet><dash:SegmentTemplate media="/seg/$Number$.m4s"/></dash:AdaptationSet></dash:Period></dash:MPD>"#;
        let (rewritten, _) = rewrite_dash_manifest(
            manifest,
            8888,
            "tok",
            Some("cdn.example.com"),
            Some("https"),
            Some("https://subs.example.com/en.srt"),
            None,
        );
        assert!(
            rewritten.contains("http://127.0.0.1:8888/tok/https/cdn.example.com/seg/$Number$.m4s"),
            "HTTPS target scheme must be preserved for /... paths: {rewritten}"
        );
        assert!(
            rewritten.ends_with("</dash:Period></dash:MPD>"),
            "namespaced </dash:Period> must be preserved: {rewritten}"
        );
    }

    #[test]
    fn test_rewrite_dash_manifest_with_explicit_port() {
        let manifest = r#"<MPD><Period><BaseURL>https://cdn.example.com:8080/dash/seg.mp4</BaseURL></Period></MPD>"#;
        let rewritten = rewrite_dash_manifest(
            manifest,
            9999,
            "",
            Some("cdn.example.com:8080"),
            Some("https"),
            None,
            None,
        )
        .0;
        assert!(
            rewritten.contains("http://127.0.0.1:9999/https/cdn.example.com:8080/dash/seg.mp4"),
            "Port must be preserved in proxy route"
        );
    }
    #[test]
    fn test_format_proxy_response_headers_for_srt_with_query_and_case() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("content-type", "text/plain".parse().unwrap());
        headers.insert("content-length", "1234".parse().unwrap());
        headers.insert("accept-ranges", "bytes".parse().unwrap());
        headers.insert("server", "cloudflare".parse().unwrap());

        let url = "https://cdn.example.com/subs.SRT?token=abc123&expires=999#top";
        let out = String::from_utf8(format_proxy_response_headers(&headers, url, false)).unwrap();
        assert_eq!(out.matches("Access-Control-Allow-Origin").count(), 0);
        assert_eq!(out.matches("Content-Type: application/x-subrip").count(), 1);
        assert_eq!(out.matches("Connection: close").count(), 1);
        assert!(!out.contains("text/plain"));
        assert!(out.contains("content-length: 1234"));
        assert!(out.contains("accept-ranges: bytes"));
    }

    #[test]
    fn test_format_proxy_response_headers_for_vtt() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("content-type", "application/octet-stream".parse().unwrap());
        headers.insert("content-length", "500".parse().unwrap());

        let url = "https://cdn.example.com/subs.vtt";
        let out = String::from_utf8(format_proxy_response_headers(&headers, url, false)).unwrap();
        assert_eq!(out.matches("Access-Control-Allow-Origin").count(), 0);
        assert_eq!(out.matches("Content-Type: text/vtt").count(), 1);
        assert!(!out.contains("application/octet-stream"));
        assert!(out.contains("content-length: 500"));
    }

    #[test]
    fn test_format_proxy_response_headers_for_media_stream() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("content-type", "video/mp4".parse().unwrap());
        headers.insert("content-length", "10000000".parse().unwrap());

        let url = "https://cdn.example.com/video.mp4";
        let out = String::from_utf8(format_proxy_response_headers(&headers, url, true)).unwrap();
        assert_eq!(out.matches("Access-Control-Allow-Origin").count(), 0);
        assert!(out.contains("content-type: video/mp4"));
        assert!(!out.contains("application/x-subrip"));
        assert!(!out.contains("text/vtt"));
    }

    #[test]
    fn test_format_proxy_response_headers_keep_alive() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("content-type", "video/mp4".parse().unwrap());
        headers.insert("content-length", "1000".parse().unwrap());

        let url = "https://cdn.example.com/segment.m4s";
        let out = String::from_utf8(format_proxy_response_headers(&headers, url, true)).unwrap();
        assert!(out.contains("Connection: keep-alive"));
        assert!(!out.contains("Connection: close"));
    }

    #[test]
    fn test_filter_dash_representations_caps_height() {
        let manifest = r#"<MPD>
<Period>
  <AdaptationSet>
    <Representation id="1080" height="1080" bandwidth="800000"><BaseURL>1080.m4s</BaseURL></Representation>
    <Representation id="720" height="720" bandwidth="400000"><BaseURL>720.m4s</BaseURL></Representation>
    <Representation id="480" height="480" bandwidth="200000"><BaseURL>480.m4s</BaseURL></Representation>
  </AdaptationSet>
</Period>
</MPD>"#;
        let filtered = filter_dash_representations(manifest, 720);
        assert!(!filtered.contains("height=\"1080\""));
        assert!(filtered.contains("height=\"720\""));
        assert!(filtered.contains("height=\"480\""));

        let filtered_480 = filter_dash_representations(manifest, 480);
        assert!(!filtered_480.contains("height=\"1080\""));
        assert!(!filtered_480.contains("height=\"720\""));
        assert!(filtered_480.contains("height=\"480\""));
    }

    #[test]
    fn test_next_dash_segment_urls_preserves_zero_padding_and_prefetches_audio() {
        let next = next_dash_segment_urls(
            "https://sbcdn3.hakunaymatata.com/dash/123/chunk-stream0-00721.m4s?token=abc",
            3,
        );
        assert_eq!(
            next,
            vec![
                "https://sbcdn3.hakunaymatata.com/dash/123/chunk-stream0-00722.m4s?token=abc",
                "https://sbcdn3.hakunaymatata.com/dash/123/chunk-stream0-00723.m4s?token=abc",
                "https://sbcdn3.hakunaymatata.com/dash/123/chunk-stream0-00724.m4s?token=abc",
                "https://sbcdn3.hakunaymatata.com/dash/123/chunk-stream3-00721.m4s?token=abc",
                "https://sbcdn3.hakunaymatata.com/dash/123/chunk-stream3-00722.m4s?token=abc",
            ]
        );
        assert_eq!(
            next_dash_segment_urls(
                "https://sbcdn3.hakunaymatata.com/dash/123/init-stream0.m4s",
                3
            ),
            vec!["https://sbcdn3.hakunaymatata.com/dash/123/init-stream3.m4s"]
        );
        assert!(
            next_dash_segment_urls("https://sbcdn3.hakunaymatata.com/dash/123/init.m4s", 3)
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_fetch_m4s_chunked_splits_ranges_and_caches() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let total_size = 240 * 1024;
        let payload: Arc<Vec<u8>> = Arc::new((0..total_size).map(|i| (i % 253) as u8).collect());
        let request_count = Arc::new(AtomicUsize::new(0));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("http://127.0.0.1:{port}/dash/chunk-stream0-00001.m4s");

        let srv_payload = Arc::clone(&payload);
        let srv_reqs = Arc::clone(&request_count);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let data = Arc::clone(&srv_payload);
                let reqs = Arc::clone(&srv_reqs);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let Ok(n) = socket.read(&mut buf).await else {
                        return;
                    };
                    reqs.fetch_add(1, Ordering::Relaxed);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let mut range_val = None;
                    for line in req.lines() {
                        if let Some(v) = line
                            .strip_prefix("Range: bytes=")
                            .or_else(|| line.strip_prefix("range: bytes="))
                        {
                            range_val = Some(v.trim().to_string());
                        }
                    }
                    let total = data.len();
                    let (start, end) = range_val
                        .and_then(|r| {
                            let (s, e) = r.split_once('-')?;
                            Some((
                                s.parse::<usize>().ok()?,
                                e.parse::<usize>().ok()?.min(total - 1),
                            ))
                        })
                        .unwrap_or((0, total - 1));
                    let slice = &data[start..=end];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Type: video/iso.segment\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        slice.len()
                    );
                    let _ = socket.write_all(hdr.as_bytes()).await;
                    let _ = socket.write_all(slice).await;
                });
            }
        });

        let client = crate::net::http_client_builder_base().build().unwrap();
        let cache = Arc::new(SegmentCache::default());
        let (status, ct, assembled) = fetch_or_get_segment(&cache, &client, &url, &[], true)
            .await
            .unwrap();
        assert_eq!(status, reqwest::StatusCode::OK);
        assert_eq!(ct, "video/iso.segment");
        assert_eq!(assembled.as_ref(), payload.as_slice());
        assert_eq!(request_count.load(Ordering::Relaxed), 3);

        let (_, _, cached) = fetch_or_get_segment(&cache, &client, &url, &[], true)
            .await
            .unwrap();
        assert_eq!(cached.as_ref(), payload.as_slice());
        assert_eq!(request_count.load(Ordering::Relaxed), 3);
        server.abort();
    }

    #[tokio::test]
    async fn test_warmup_dash_sidecar_populates_manifest_and_opening_segments() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.contains("/dash/index.mpd") {
                        let mpd = r#"<MPD><Period><AdaptationSet contentType="video"><Representation id="0" height="720" bandwidth="1000"><SegmentTemplate initialization="init-stream$RepresentationID$.m4s" media="chunk-stream$RepresentationID$-$Number%05d$.m4s"/></Representation></AdaptationSet></Period></MPD>"#;
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/dash+xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            mpd.len(),
                            mpd
                        );
                        let _ = socket.write_all(hdr.as_bytes()).await;
                    } else {
                        let seg = b"SEGMENT_BYTES";
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: video/iso.segment\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            seg.len()
                        );
                        let _ = socket.write_all(hdr.as_bytes()).await;
                        let _ = socket.write_all(seg).await;
                    }
                });
            }
        });

        let target_url = format!("http://{addr}/dash/index.mpd");
        let ctx = ProxyContext {
            proxy_port: addr.port(),
            token: String::new(),
            client: crate::net::http_client_builder_base().build().unwrap(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some(addr.to_string()),
            subtitle_url: None,
            max_height: Some(720),
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache: Arc::new(DirectRangeCache::default()),
            rate_guard: Arc::new(RateGuard::default()),
            read_ahead: Arc::new(ReadAheadEngine::default()),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };

        warmup_dash_sidecar(&ctx, &target_url).await;
        for _ in 0..20 {
            if ctx
                .segment_cache
                .get(&format!("http://{addr}/dash/chunk-stream0-00001.m4s"))
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert!(ctx.manifest_cache.lock().unwrap().is_some());
        assert!(
            ctx.segment_cache
                .get(&format!("http://{addr}/dash/init-stream0.m4s"))
                .is_some()
        );
        assert!(
            ctx.segment_cache
                .get(&format!("http://{addr}/dash/init-stream3.m4s"))
                .is_some()
        );
        assert!(
            ctx.segment_cache
                .get(&format!("http://{addr}/dash/chunk-stream0-00001.m4s"))
                .is_some()
        );
        server.abort();
    }

    #[test]
    fn test_is_forbidden_proxy_host_blocks_private_and_metadata_targets() {
        assert!(is_forbidden_proxy_host(
            &url::Url::parse("http://127.0.0.1:8080/")
                .unwrap()
                .host()
                .unwrap()
        ));
        assert!(is_forbidden_proxy_host(
            &url::Url::parse("http://169.254.169.254/latest/meta-data/")
                .unwrap()
                .host()
                .unwrap()
        ));
        assert!(is_forbidden_proxy_host(
            &url::Url::parse("http://10.0.0.1/").unwrap().host().unwrap()
        ));
        assert!(is_forbidden_proxy_host(
            &url::Url::parse("http://localhost/")
                .unwrap()
                .host()
                .unwrap()
        ));
        assert!(is_forbidden_proxy_host(
            &url::Url::parse("http://[::1]/").unwrap().host().unwrap()
        ));
        assert!(!is_forbidden_proxy_host(
            &url::Url::parse("https://cdn.example.com/")
                .unwrap()
                .host()
                .unwrap()
        ));
    }

    #[test]
    fn test_encode_proxy_path_only_encodes_brackets_without_touching_query() {
        let raw = "https://cdn.example.com/path/Avengers (2018) [Org Hindi].mkv?X-Amz-Signature=abc+123&k=[raw]";
        let encoded = encode_proxy_path_only(raw);
        assert_eq!(
            encoded,
            "https://cdn.example.com/path/Avengers%20(2018)%20%5BOrg%20Hindi%5D.mkv?X-Amz-Signature=abc+123&k=[raw]"
        );
    }

    #[test]
    fn test_format_proxy_response_headers_synthesizes_accept_ranges_on_content_range() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("content-type", "video/x-matroska".parse().unwrap());
        headers.insert("content-length", "8192".parse().unwrap());
        headers.insert("content-range", "bytes 0-8191/8403900327".parse().unwrap());
        let out = String::from_utf8(format_proxy_response_headers(
            &headers,
            "https://worker.example.com/video.mkv",
            true,
        ))
        .unwrap();
        assert!(out.contains("Accept-Ranges: bytes"));
    }

    #[tokio::test]
    async fn test_proxy_retries_transient_429_and_synthesizes_head_from_range_get() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let get_attempts = Arc::new(AtomicUsize::new(0));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = upstream.local_addr().unwrap();
        let up_attempts = Arc::clone(&get_attempts);
        let up_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                let attempts = Arc::clone(&up_attempts);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("HEAD ") {
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                    } else if req.contains("bytes=0-0") {
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nContent-Type: video/x-matroska\r\nContent-Range: bytes 0-0/8403900327\r\nContent-Length: 1\r\nConnection: close\r\n\r\nX",
                            )
                            .await;
                    } else {
                        let count = attempts.fetch_add(1, Ordering::Relaxed);
                        if count == 0 {
                            let _ = sock
                                .write_all(
                                    b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy",
                                )
                                .await;
                        } else {
                            let _ = sock
                                .write_all(
                                    b"HTTP/1.1 206 Partial Content\r\nContent-Type: video/x-matroska\r\nContent-Range: bytes 0-3/8403900327\r\nContent-Length: 4\r\nConnection: close\r\n\r\nMKV!",
                                )
                                .await;
                        }
                    }
                });
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let ctx = ProxyContext {
            proxy_port: proxy_addr.port(),
            token: "tok".to_string(),
            client: crate::net::http_client_builder_base().build().unwrap(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some(up_addr.to_string()),
            subtitle_url: None,
            max_height: None,
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache: Arc::new(DirectRangeCache::default()),
            rate_guard: Arc::new(RateGuard::default()),
            read_ahead: Arc::new(ReadAheadEngine::default()),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = proxy_listener.accept().await else {
                    break;
                };
                let c = ctx.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(sock, &c).await;
                });
            }
        });

        // 1. HEAD should transparently fall back to 1-byte Range GET -> 200 OK with full Content-Length
        let mut s1 = TcpStream::connect(proxy_addr).await.unwrap();
        s1.write_all(
            format!(
                "HEAD /tok/http/{up_addr}/movie.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut out1 = Vec::new();
        s1.read_to_end(&mut out1).await.unwrap();
        let text1 = String::from_utf8_lossy(&out1);
        assert!(text1.starts_with("HTTP/1.1 200 OK\r\n"), "got: {text1}");
        assert!(text1.contains("Content-Length: 8403900327"), "got: {text1}");
        assert!(text1.contains("Accept-Ranges: bytes"), "got: {text1}");
        assert!(
            text1.ends_with("\r\n\r\n"),
            "HEAD must have empty body: {text1}"
        );

        // 2. GET with transient upstream 429 should retry and return 206 + body
        let mut s2 = TcpStream::connect(proxy_addr).await.unwrap();
        s2.write_all(
            format!(
                "GET /tok/http/{up_addr}/movie.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nRange: bytes=0-\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut out2 = Vec::new();
        s2.read_to_end(&mut out2).await.unwrap();
        let text2 = String::from_utf8_lossy(&out2);
        assert!(
            text2.starts_with("HTTP/1.1 206 Partial Content\r\n"),
            "got: {text2}"
        );
        assert!(text2.contains("Accept-Ranges: bytes"), "got: {text2}");
        assert!(text2.ends_with("\r\n\r\nMKV!"), "got: {text2}");
        assert_eq!(get_attempts.load(Ordering::Relaxed), 2);

        proxy_task.abort();
        up_task.abort();
    }

    #[tokio::test]
    async fn test_direct_range_cache_serves_audio_switch_seek_and_continues_from_upstream() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let payload: Arc<Vec<u8>> = Arc::new((0..(64 * 1024)).map(|i| (i % 251) as u8).collect());
        let seen_ranges: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = upstream.local_addr().unwrap();
        let up_payload = Arc::clone(&payload);
        let up_ranges = Arc::clone(&seen_ranges);
        let up_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                let data = Arc::clone(&up_payload);
                let ranges = Arc::clone(&up_ranges);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let mut range_hdr = String::new();
                    for line in req.lines() {
                        if let Some(v) = line
                            .strip_prefix("Range: ")
                            .or_else(|| line.strip_prefix("range: "))
                        {
                            range_hdr = v.trim().to_string();
                        }
                    }
                    ranges.lock().unwrap().push(range_hdr.clone());
                    let total = data.len();
                    let (start, end) = parse_open_or_closed_range_u64(&range_hdr)
                        .map(|(s, e)| {
                            (
                                s as usize,
                                e.map(|x| (x as usize).min(total - 1)).unwrap_or(total - 1),
                            )
                        })
                        .unwrap_or((0, total - 1));
                    let slice = &data[start..=end];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Type: video/x-matroska\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        slice.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(slice).await;
                });
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let ctx = ProxyContext {
            proxy_port: proxy_addr.port(),
            token: "tok".to_string(),
            client: crate::net::http_client_builder_base().build().unwrap(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some(up_addr.to_string()),
            subtitle_url: None,
            max_height: None,
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache: Arc::new(DirectRangeCache::default()),
            rate_guard: Arc::new(RateGuard::default()),
            read_ahead: Arc::new(ReadAheadEngine::default()),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = proxy_listener.accept().await else {
                    break;
                };
                let c = ctx.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(sock, &c).await;
                });
            }
        });

        // 1. Initial read of first 32 KiB populates DirectRangeCache
        let mut s1 = TcpStream::connect(proxy_addr).await.unwrap();
        s1.write_all(
            format!(
                "GET /tok/http/{up_addr}/dual_audio.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nRange: bytes=0-32767\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut out1 = Vec::new();
        s1.read_to_end(&mut out1).await.unwrap();
        let body1 = &out1[out1.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4..];
        assert_eq!(body1, &payload[0..32768]);

        // 2. Full cache hit (e.g. MKV header re-read): zero extra upstream requests
        let mut s2 = TcpStream::connect(proxy_addr).await.unwrap();
        s2.write_all(
            format!(
                "GET /tok/http/{up_addr}/dual_audio.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nRange: bytes=1024-8191\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut out2 = Vec::new();
        s2.read_to_end(&mut out2).await.unwrap();
        let body2 = &out2[out2.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4..];
        assert_eq!(body2, &payload[1024..8192]);
        assert_eq!(seen_ranges.lock().unwrap().len(), 1);

        // 3. Simulated audio-track switch: Lavf re-seeks to offset 10000 (mid-cache)
        //    with open-ended Range: bytes=10000-. Proxy must serve 10000..32768
        //    from RAM and seamlessly request only bytes=32768- from upstream!
        let mut s3 = TcpStream::connect(proxy_addr).await.unwrap();
        s3.write_all(
            format!(
                "GET /tok/http/{up_addr}/dual_audio.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nRange: bytes=10000-\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut out3 = Vec::new();
        s3.read_to_end(&mut out3).await.unwrap();
        let hdr_end = out3.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let hdr3 = String::from_utf8_lossy(&out3[..hdr_end]);
        let body3 = &out3[hdr_end + 4..];
        assert!(
            hdr3.contains("Content-Range: bytes 10000-65535/65536"),
            "got: {hdr3}"
        );
        assert_eq!(body3, &payload[10000..]);
        let recorded = seen_ranges.lock().unwrap().clone();
        assert_eq!(recorded, vec!["bytes=0-32767", "bytes=32768-"]);

        proxy_task.abort();
        up_task.abort();
    }

    #[test]
    fn test_direct_range_cache_handles_reverse_overlapping_inserts() {
        let cache = DirectRangeCache::default();
        let url = "https://cdn.example.com/movie.mkv";
        cache.record_meta(url, "video/x-matroska", 65536, true);
        let full: Vec<u8> = (0..32768).map(|i| (i % 199) as u8).collect();
        // Insert narrow inner chunk first, then wider outer chunk covering it.
        cache.insert(url, 4096, &full[4096..8192]);
        cache.insert(url, 0, &full[0..32768]);
        let hit = cache
            .read_contiguous(url, 10000, Some(20000))
            .expect("must hit after wider chunk dominates narrow inner chunk");
        assert_eq!(hit.next_offset, 20001);
        let collected: Vec<u8> = hit
            .slices
            .iter()
            .flat_map(|(b, s, e)| b[*s..*e].iter().copied())
            .collect();
        assert_eq!(collected, &full[10000..=20000]);
    }
    #[test]
    fn test_rewrite_hls_playlist_resolves_relative_and_root_uris() {
        let base =
            reqwest::Url::parse("https://vod-limit-stream.dramasfree.com/abc/master.m3u8?hdnts=1")
                .unwrap();
        let input = "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\"\nseg-001.ts?hdntl=2\n/p/alt/stream.m3u8\n";
        let (rewritten, hosts) = rewrite_hls_playlist(input, &base, 41234, "tok123");
        assert!(rewritten.contains(
            "URI=\"http://127.0.0.1:41234/tok123/https/vod-limit-stream.dramasfree.com/abc/key.bin\""
        ));
        assert!(rewritten.contains(
            "http://127.0.0.1:41234/tok123/https/vod-limit-stream.dramasfree.com/abc/seg-001.ts?hdntl=2"
        ));
        assert!(rewritten.contains(
            "http://127.0.0.1:41234/tok123/https/vod-limit-stream.dramasfree.com/p/alt/stream.m3u8"
        ));
        assert_eq!(hosts, vec!["vod-limit-stream.dramasfree.com".to_string()]);
    }

    #[tokio::test]
    async fn test_proxy_rejects_options_webdav_probe_with_405() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let ctx = ProxyContext {
            proxy_port: port,
            token: "tok".to_string(),
            client: reqwest::Client::new(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some("example.com".to_string()),
            subtitle_url: None,
            max_height: None,
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache: Arc::new(DirectRangeCache::default()),
            rate_guard: Arc::new(RateGuard::default()),
            read_ahead: Arc::new(ReadAheadEngine::default()),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };
        let srv = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let _ = handle_connection(sock, &ctx).await;
        });

        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        client
            .write_all(
                b"OPTIONS /tok/https/example.com/movie.mkv HTTP/1.1\r\nHost: 127.0.0.1\r\nUser-Agent: Microsoft-WebDAV-MiniRedir\r\n\r\n",
            )
            .await
            .unwrap();
        let mut resp = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut client, &mut resp)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&resp);
        assert!(text.starts_with("HTTP/1.1 405 Method Not Allowed"));
        assert!(text.contains("Allow: GET, HEAD"));
        let _ = srv.await;
    }

    #[tokio::test]
    async fn test_mpc_probe_and_lavf_open_share_single_cached_warm_stream() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = upstream.local_addr().unwrap().port();
        let up_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&up_hits);
        let payload: Vec<u8> = (0..(128 * 1024)).map(|i| (i % 251) as u8).collect();
        let payload_srv = payload.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let data = payload_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
                    let total = data.len();
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Type: video/x-matroska\r\nContent-Length: {total}\r\nContent-Range: bytes 0-{}/{total}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        total - 1
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&data[..16 * 1024]).await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    let _ = sock.write_all(&data[16 * 1024..]).await;
                    let _ = sock.flush().await;
                });
            }
        });

        let target = format!("http://127.0.0.1:{up_port}/movie.mkv");
        let client = reqwest::Client::new();
        let direct_cache = Arc::new(DirectRangeCache::default());
        let rate_guard = Arc::new(RateGuard::default());
        let mut resp = send_upstream_with_retry(
            &client,
            "GET",
            &target,
            &[],
            true,
            Some("bytes=0-"),
            &rate_guard,
        )
        .await
        .unwrap();
        direct_cache.record_meta(&target, "video/x-matroska", payload.len() as u64, true);
        let first = resp.chunk().await.unwrap().unwrap();
        direct_cache.insert(&target, 0, &first);
        let stream_offset = first.len() as u64;

        let warm_direct = Arc::new(tokio::sync::Mutex::new(Some(WarmState::Ready {
            url: target.clone(),
            ready: WarmReady::Stream {
                res: resp,
                stream_offset,
            },
        })));

        // Simulate MPC-HC Conn #1 (no Range) reading from DirectRangeCache
        let hit1 = direct_cache.read_contiguous(&target, 0, None).unwrap();
        assert_eq!(hit1.next_offset, stream_offset);
        // MPC-HC closes immediately -> warm stream remains intact for Lavf Conn #2
        let claimed = take_ready_warm_at(&warm_direct, &target, stream_offset)
            .await
            .expect("warm stream should remain available for Lavf");
        let rest = claimed.bytes().await.unwrap();
        let mut combined = Vec::new();
        for (b, s, e) in hit1.slices {
            combined.extend_from_slice(&b[s..e]);
        }
        combined.extend_from_slice(&rest);
        assert_eq!(combined, payload);
        assert_eq!(up_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_read_ahead_engine_accelerates_large_file_with_parallel_ranges() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // 6 MiB file (>= READAHEAD_MIN_FILE_SIZE) served by a mock upstream that
        // enforces a 60ms delay per Range request, proving parallel workers complete
        // all 3 blocks concurrently and assemble exact byte-for-byte content.
        let total_len: usize = 6 * 1024 * 1024;
        let payload: Arc<Vec<u8>> =
            Arc::new((0..total_len).map(|i| ((i * 31) % 251) as u8).collect());
        let seen_ranges: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let max_concurrent = Arc::new(AtomicUsize::new(0));
        let cur_concurrent = Arc::new(AtomicUsize::new(0));

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = upstream.local_addr().unwrap();
        let up_payload = Arc::clone(&payload);
        let up_ranges = Arc::clone(&seen_ranges);
        let up_max = Arc::clone(&max_concurrent);
        let up_cur = Arc::clone(&cur_concurrent);
        let up_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                let data = Arc::clone(&up_payload);
                let ranges = Arc::clone(&up_ranges);
                let max_c = Arc::clone(&up_max);
                let cur_c = Arc::clone(&up_cur);
                tokio::spawn(async move {
                    let prev = cur_c.fetch_add(1, Ordering::SeqCst) + 1;
                    max_c.fetch_max(prev, Ordering::SeqCst);
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let mut range_hdr = String::new();
                    for line in req.lines() {
                        if let Some(v) = line
                            .strip_prefix("Range: ")
                            .or_else(|| line.strip_prefix("range: "))
                        {
                            range_hdr = v.trim().to_string();
                        }
                    }
                    ranges.lock().unwrap().push(range_hdr.clone());
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    let total = data.len();
                    let (start, end) = parse_open_or_closed_range_u64(&range_hdr)
                        .map(|(s, e)| {
                            (
                                s as usize,
                                e.map(|x| (x as usize).min(total - 1)).unwrap_or(total - 1),
                            )
                        })
                        .unwrap_or((0, total - 1));
                    let slice = &data[start..=end];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Type: video/x-matroska\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        slice.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(slice).await;
                    cur_c.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let direct_cache = Arc::new(DirectRangeCache::default());
        let target_url = format!("http://{up_addr}/movie_4k.mkv");
        direct_cache.record_meta(&target_url, "video/x-matroska", total_len as u64, true);
        let ctx = ProxyContext {
            proxy_port: proxy_addr.port(),
            token: "tok".to_string(),
            client: crate::net::http_client_builder_base()
                .user_agent(crate::net::DEFAULT_BROWSER_USER_AGENT)
                .pool_max_idle_per_host(16)
                .build()
                .unwrap(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some(up_addr.to_string()),
            subtitle_url: None,
            max_height: None,
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache,
            rate_guard: Arc::new(RateGuard::default()),
            read_ahead: Arc::new(ReadAheadEngine::default()),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = proxy_listener.accept().await else {
                    break;
                };
                let c = ctx.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(sock, &c).await;
                });
            }
        });

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(
                format!(
                    "GET /tok/http/{up_addr}/movie_4k.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nRange: bytes=0-\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut resp = Vec::with_capacity(total_len + 512);
        client.read_to_end(&mut resp).await.unwrap();
        let hdr_end = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let hdr = String::from_utf8_lossy(&resp[..hdr_end]);
        let body = &resp[hdr_end + 4..];
        assert!(
            hdr.starts_with("HTTP/1.1 206 Partial Content\r\n"),
            "got: {hdr}"
        );
        assert_eq!(body.len(), total_len);
        assert_eq!(body, payload.as_slice());
        assert!(
            max_concurrent.load(Ordering::SeqCst) >= 2,
            "expected >= 2 parallel upstream workers, max_concurrent={}",
            max_concurrent.load(Ordering::SeqCst)
        );

        proxy_task.abort();
        up_task.abort();
    }

    #[tokio::test]
    async fn test_read_ahead_engine_backs_off_on_429_and_completes_cleanly() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let total_len: usize = 4 * 1024 * 1024 + 65536;
        let payload: Arc<Vec<u8>> =
            Arc::new((0..total_len).map(|i| ((i * 17) % 241) as u8).collect());
        let hit_counter = Arc::new(AtomicUsize::new(0));

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = upstream.local_addr().unwrap();
        let up_payload = Arc::clone(&payload);
        let up_hits = Arc::clone(&hit_counter);
        let up_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                let data = Arc::clone(&up_payload);
                let hits = Arc::clone(&up_hits);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let mut range_hdr = String::new();
                    for line in req.lines() {
                        if let Some(v) = line
                            .strip_prefix("Range: ")
                            .or_else(|| line.strip_prefix("range: "))
                        {
                            range_hdr = v.trim().to_string();
                        }
                    }
                    let n_hit = hits.fetch_add(1, Ordering::SeqCst);
                    if n_hit == 1 {
                        let _ = sock
                            .write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                        return;
                    }
                    let total = data.len();
                    let (start, end) = parse_open_or_closed_range_u64(&range_hdr)
                        .map(|(s, e)| {
                            (
                                s as usize,
                                e.map(|x| (x as usize).min(total - 1)).unwrap_or(total - 1),
                            )
                        })
                        .unwrap_or((0, total - 1));
                    let slice = &data[start..=end];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Type: video/x-matroska\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        slice.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(slice).await;
                });
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let direct_cache = Arc::new(DirectRangeCache::default());
        let rate_guard = Arc::new(RateGuard::default());
        let read_ahead = Arc::new(ReadAheadEngine::default());
        let target_url = format!("http://{up_addr}/limited.mkv");
        direct_cache.record_meta(&target_url, "video/x-matroska", total_len as u64, true);
        let ctx = ProxyContext {
            proxy_port: proxy_addr.port(),
            token: "tok".to_string(),
            client: crate::net::http_client_builder_base().build().unwrap(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some(up_addr.to_string()),
            subtitle_url: None,
            max_height: None,
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache,
            rate_guard: Arc::clone(&rate_guard),
            read_ahead: Arc::clone(&read_ahead),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = proxy_listener.accept().await else {
                    break;
                };
                let c = ctx.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(sock, &c).await;
                });
            }
        });

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(
                format!(
                    "GET /tok/http/{up_addr}/limited.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nRange: bytes=0-\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut resp = Vec::with_capacity(total_len + 512);
        client.read_to_end(&mut resp).await.unwrap();
        let hdr_end = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let body = &resp[hdr_end + 4..];
        assert_eq!(body.len(), total_len);
        assert_eq!(body, payload.as_slice());
        assert!(rate_guard.rate_limited_count() >= 1);
        let target_w = read_ahead.inner.lock().unwrap().target_workers;
        assert!(
            target_w <= 3,
            "expected concurrency backoff after 429, got {target_w}"
        );

        proxy_task.abort();
        up_task.abort();
    }

    #[tokio::test]
    async fn test_hls_playlist_prefetches_upcoming_segments_into_cache() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let seg_hits: Arc<Mutex<std::collections::HashMap<String, usize>>> =
            Arc::new(Mutex::new(std::collections::HashMap::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = upstream.local_addr().unwrap();
        let up_hits = Arc::clone(&seg_hits);
        let up_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                let hits = Arc::clone(&up_hits);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    if path == "/live/index.m3u8" {
                        let body = "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:6.0,\nseg_a.ts\n#EXTINF:6.0,\nseg_b.ts\n#EXTINF:6.0,\nseg_c.ts\n#EXT-X-ENDLIST\n";
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = sock.write_all(hdr.as_bytes()).await;
                        let _ = sock.write_all(body.as_bytes()).await;
                    } else {
                        *hits.lock().unwrap().entry(path.to_string()).or_insert(0) += 1;
                        let body = format!("PAYLOAD:{path}");
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: video/mp2t\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = sock.write_all(hdr.as_bytes()).await;
                        let _ = sock.write_all(body.as_bytes()).await;
                    }
                });
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let ctx = ProxyContext {
            proxy_port: proxy_addr.port(),
            token: "tok".to_string(),
            client: crate::net::http_client_builder_base().build().unwrap(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some(up_addr.to_string()),
            subtitle_url: None,
            max_height: None,
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache: Arc::new(DirectRangeCache::default()),
            rate_guard: Arc::new(RateGuard::default()),
            read_ahead: Arc::new(ReadAheadEngine::default()),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };
        let cache_check = Arc::clone(&ctx.segment_cache);
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = proxy_listener.accept().await else {
                    break;
                };
                let c = ctx.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(sock, &c).await;
                });
            }
        });

        // 1. Fetch playlist -> should automatically prefetch seg_a, seg_b, seg_c!
        let mut s1 = TcpStream::connect(proxy_addr).await.unwrap();
        s1.write_all(
            format!("GET /tok/http/{up_addr}/live/index.m3u8 HTTP/1.1\r\nHost: {proxy_addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut out1 = Vec::new();
        s1.read_to_end(&mut out1).await.unwrap();
        let pl_text = String::from_utf8_lossy(&out1);
        assert!(pl_text.contains(&format!("/tok/http/{up_addr}/live/seg_a.ts")));

        // Wait briefly for background prefetch to populate SegmentCache
        let seg_b_url = format!("http://{up_addr}/live/seg_b.ts");
        for _ in 0..30 {
            if cache_check.get(&seg_b_url).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            cache_check.get(&seg_b_url).is_some(),
            "seg_b should be prefetched"
        );

        // 2. Request seg_b through proxy -> served from cache (upstream hit count stays 1!)
        let mut s2 = TcpStream::connect(proxy_addr).await.unwrap();
        s2.write_all(
            format!("GET /tok/http/{up_addr}/live/seg_b.ts HTTP/1.1\r\nHost: {proxy_addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut out2 = Vec::new();
        s2.read_to_end(&mut out2).await.unwrap();
        let text2 = String::from_utf8_lossy(&out2);
        assert!(text2.ends_with("PAYLOAD:/live/seg_b.ts"), "got: {text2}");
        assert_eq!(
            seg_hits.lock().unwrap().get("/live/seg_b.ts").copied(),
            Some(1)
        );

        proxy_task.abort();
        up_task.abort();
    }

    #[tokio::test]
    async fn test_read_ahead_engine_auto_clamps_on_403_concurrency_cap() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Simulate a host like PixelDrain over HTTP/1.1 that allows at most 2
        // concurrent sockets and returns HTTP 403 Forbidden to any excess socket.
        // ReadAheadEngine must auto-clamp max_workers instead of aborting playback.
        let total_len: usize = 6 * 1024 * 1024;
        let payload: Arc<Vec<u8>> =
            Arc::new((0..total_len).map(|i| ((i * 13) % 239) as u8).collect());
        let active_conns = Arc::new(AtomicUsize::new(0));
        let rejected_403s = Arc::new(AtomicUsize::new(0));

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = upstream.local_addr().unwrap();
        let up_payload = Arc::clone(&payload);
        let up_active = Arc::clone(&active_conns);
        let up_403 = Arc::clone(&rejected_403s);
        let up_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                let data = Arc::clone(&up_payload);
                let active = Arc::clone(&up_active);
                let rej = Arc::clone(&up_403);
                tokio::spawn(async move {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if cur > 2 {
                        rej.fetch_add(1, Ordering::SeqCst);
                        let _ = sock
                            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        return;
                    }
                    let mut range_hdr = String::new();
                    for line in req.lines() {
                        if let Some(v) = line
                            .strip_prefix("Range: ")
                            .or_else(|| line.strip_prefix("range: "))
                        {
                            range_hdr = v.trim().to_string();
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    let total = data.len();
                    let (start, end) = parse_open_or_closed_range_u64(&range_hdr)
                        .map(|(s, e)| {
                            (
                                s as usize,
                                e.map(|x| (x as usize).min(total - 1)).unwrap_or(total - 1),
                            )
                        })
                        .unwrap_or((0, total - 1));
                    let slice = &data[start..=end];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Type: video/x-matroska\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        slice.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(slice).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let direct_cache = Arc::new(DirectRangeCache::default());
        let read_ahead = Arc::new(ReadAheadEngine::default());
        let target_url = format!("http://{up_addr}/capped.mkv");
        direct_cache.record_meta(&target_url, "video/x-matroska", total_len as u64, true);
        let ctx = ProxyContext {
            proxy_port: proxy_addr.port(),
            token: "tok".to_string(),
            client: crate::net::http_client_builder_base().build().unwrap(),
            auth_headers: Arc::new(Vec::new()),
            target_host: Some(up_addr.to_string()),
            subtitle_url: None,
            max_height: None,
            segment_cache: Arc::new(SegmentCache::default()),
            manifest_cache: Arc::new(Mutex::new(None)),
            extra_hosts: Arc::new(Mutex::new(Vec::new())),
            warm_direct: Arc::new(tokio::sync::Mutex::new(None)),
            direct_cache,
            rate_guard: Arc::new(RateGuard::default()),
            read_ahead: Arc::clone(&read_ahead),
            hls_tracker: Arc::new(HlsPlaylistTracker::default()),
        };
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = proxy_listener.accept().await else {
                    break;
                };
                let c = ctx.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(sock, &c).await;
                });
            }
        });

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(
                format!(
                    "GET /tok/http/{up_addr}/capped.mkv HTTP/1.1\r\nHost: {proxy_addr}\r\nRange: bytes=0-\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut resp = Vec::with_capacity(total_len + 512);
        client.read_to_end(&mut resp).await.unwrap();
        let hdr_end = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let body = &resp[hdr_end + 4..];
        assert_eq!(body.len(), total_len);
        assert_eq!(body, payload.as_slice());
        assert!(rejected_403s.load(Ordering::SeqCst) >= 1);
        assert!(read_ahead.fatal_error(&target_url).is_none());

        proxy_task.abort();
        up_task.abort();
    }
}
