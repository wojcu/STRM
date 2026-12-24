//! In-memory fan-out hub: tracks the single host publisher, connected viewers,
//! the latest stream config and the current GOP so late joiners can start
//! decoding immediately.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use bytes::Bytes;
use serde::Serialize;
use tokio::sync::mpsc;

use crate::protocol::{
    parse_audio_config_message, parse_audio_message, parse_config_message, parse_frame_message,
};

/// Enough for the cached GOP plus a bounded amount of live frames before a
/// slow viewer is disconnected and reconnects from a fresh GOP.
pub const VIEWER_QUEUE_CAPACITY: usize = 160;
pub const HOST_QUEUE_CAPACITY: usize = 64;
/// Bound memory (and replay size) if a host sends deltas without keyframes.
/// Normal keyframes every second keep the GOP around 60 frames at 60 fps.
pub const MAX_GOP_FRAMES: usize = 120;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outbound {
    Binary(Bytes),
    Text(Bytes),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Host,
    Viewer,
}

pub struct ClientHandle {
    pub id: u64,
    pub role: Role,
    pub rx: mpsc::Receiver<Outbound>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct StreamMeta {
    live: bool,
    width: u32,
    height: u32,
    fps: u32,
    audio: bool,
}

#[derive(Serialize)]
struct StatusPayload {
    #[serde(rename = "type")]
    kind: &'static str,
    live: bool,
    width: u32,
    height: u32,
    fps: u32,
    audio: bool,
    viewer_count: usize,
    host_connected: bool,
}

struct Client {
    tx: mpsc::Sender<Outbound>,
    role: Role,
    viewer_key: Option<String>,
    awaiting_keyframe: bool,
    slow_strikes: u8,
    congested: bool,
}

struct Inner {
    clients: HashMap<u64, Client>,
    host_id: Option<u64>,
    viewer_keys: HashMap<String, u64>,
    config_msg: Option<Bytes>,
    audio_config_msg: Option<Bytes>,
    gop: VecDeque<Bytes>,
    stream: StreamMeta,
    host_congested_reported: bool,
}

const VIEWER_BACKLOG_CONGESTED: usize = 20;
const VIEWER_BACKLOG_CLEAR: usize = 4;
const VIEWER_CONGESTION_STRIKES: u8 = 8;

/// Update per-viewer backlog state after a successful send and return true
/// when the congestion state changed.
fn note_viewer_progress(client: &mut Client) -> bool {
    let backlog = VIEWER_QUEUE_CAPACITY.saturating_sub(client.tx.capacity());
    if backlog >= VIEWER_BACKLOG_CONGESTED {
        client.slow_strikes = client.slow_strikes.saturating_add(1);
        if !client.congested && client.slow_strikes >= VIEWER_CONGESTION_STRIKES {
            client.congested = true;
            return true;
        }
    } else if backlog <= VIEWER_BACKLOG_CLEAR {
        client.slow_strikes = 0;
        if client.congested {
            client.congested = false;
            return true;
        }
    }
    false
}

impl Inner {
    fn viewer_count(&self) -> usize {
        self.clients
            .values()
            .filter(|c| c.role == Role::Viewer)
            .count()
    }

    fn status_bytes(&self) -> Bytes {
        let payload = StatusPayload {
            kind: "status",
            live: self.stream.live,
            width: self.stream.width,
            height: self.stream.height,
            fps: self.stream.fps,
            audio: self.stream.audio,
            viewer_count: self.viewer_count(),
            host_connected: self.host_id.is_some(),
        };
        Bytes::from(serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec()))
    }

    fn broadcast_status_except(&mut self, skip: Option<u64>) {
        let status = Outbound::Text(self.status_bytes());
        for (id, client) in &self.clients {
            if Some(*id) == skip {
                continue;
            }
            // Status is best-effort: a slow viewer queue will be handled when
            // the next video message overflows, or will receive the next
            // status update.
            let _ = client.tx.try_send(status.clone());
        }
    }

    fn broadcast_status(&mut self) {
        self.broadcast_status_except(None);
    }

    fn reset_stream(&mut self) {
        self.config_msg = None;
        self.audio_config_msg = None;
        self.gop.clear();
        self.stream = StreamMeta::default();
        for client in self.clients.values_mut() {
            if client.role == Role::Viewer {
                client.awaiting_keyframe = true;
            }
        }
    }

    /// Remove a client by id. Returns true if it existed.
    fn remove_client(&mut self, id: u64) -> bool {
        let Some(client) = self.clients.remove(&id) else {
            return false;
        };
        if let Some(key) = &client.viewer_key {
            if self.viewer_keys.get(key) == Some(&id) {
                self.viewer_keys.remove(key);
            }
        }
        if self.host_id == Some(id) {
            self.host_id = None;
            self.reset_stream();
        }
        true
    }

    fn notify_host_congestion_if_changed(&mut self) {
        let congested = self
            .clients
            .values()
            .any(|c| c.role == Role::Viewer && c.congested);
        if congested == self.host_congested_reported {
            return;
        }
        self.host_congested_reported = congested;
        let Some(host_id) = self.host_id else {
            return;
        };
        let Some(host) = self.clients.get(&host_id) else {
            return;
        };
        let payload = serde_json::to_vec(&serde_json::json!({
            "type": "congestion",
            "congested": congested,
        }))
        .unwrap_or_else(|_| b"{}".to_vec());
        let _ = host.tx.try_send(Outbound::Text(Bytes::from(payload)));
    }
}

pub struct Hub {
    inner: Mutex<Inner>,
    next_id: AtomicU64,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new()
    }
}

impl Hub {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                clients: HashMap::new(),
                host_id: None,
                viewer_keys: HashMap::new(),
                config_msg: None,
                audio_config_msg: None,
                gop: VecDeque::new(),
                stream: StreamMeta::default(),
                host_congested_reported: false,
            }),
            next_id: AtomicU64::new(1),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Register the single host publisher. Any previous host connection is
    /// replaced (its channel is dropped, closing the old socket).
    pub fn join_host(&self) -> ClientHandle {
        let mut inner = self.lock();
        if let Some(old) = inner.host_id.take() {
            inner.clients.remove(&old);
        }
        inner.reset_stream();
        inner.host_congested_reported = false;
        for client in inner.clients.values_mut() {
            if client.role == Role::Viewer {
                client.slow_strikes = 0;
                client.congested = false;
            }
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(HOST_QUEUE_CAPACITY);
        inner.clients.insert(
            id,
            Client {
                tx,
                role: Role::Host,
                viewer_key: None,
                awaiting_keyframe: false,
                slow_strikes: 0,
                congested: false,
            },
        );
        inner.host_id = Some(id);
        inner.broadcast_status();
        ClientHandle {
            id,
            role: Role::Host,
            rx,
        }
    }

    /// Register a viewer. If `viewer_key` matches an existing viewer (same
    /// browser tab reconnecting), the old connection is replaced so the viewer
    /// count stays accurate. A fresh viewer receives the current config and
    /// cached GOP immediately.
    pub fn join_viewer(&self, viewer_key: Option<String>) -> ClientHandle {
        let mut inner = self.lock();
        if let Some(key) = &viewer_key {
            if let Some(old_id) = inner.viewer_keys.remove(key) {
                inner.clients.remove(&old_id);
            }
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(VIEWER_QUEUE_CAPACITY);
        let awaiting = inner.config_msg.is_none() || inner.gop.is_empty();
        inner.clients.insert(
            id,
            Client {
                tx: tx.clone(),
                role: Role::Viewer,
                viewer_key: viewer_key.clone(),
                awaiting_keyframe: awaiting,
                slow_strikes: 0,
                congested: false,
            },
        );
        if let Some(key) = viewer_key {
            inner.viewer_keys.insert(key, id);
        }

        // New viewer gets the current status first, then the cached config and
        // full GOP (keyframe followed by all deltas since it).
        let _ = tx.try_send(Outbound::Text(inner.status_bytes()));
        if let Some(config) = &inner.config_msg {
            let _ = tx.try_send(Outbound::Binary(config.clone()));
        }
        if let Some(audio_config) = &inner.audio_config_msg {
            let _ = tx.try_send(Outbound::Binary(audio_config.clone()));
        }
        for frame in &inner.gop {
            let _ = tx.try_send(Outbound::Binary(frame.clone()));
        }
        inner.broadcast_status_except(Some(id));

        ClientHandle {
            id,
            role: Role::Viewer,
            rx,
        }
    }

    pub fn leave(&self, id: u64) {
        let mut inner = self.lock();
        if inner.remove_client(id) {
            inner.broadcast_status();
            inner.notify_host_congestion_if_changed();
        }
    }

    /// Send an error notice to a specific connected client (used for invalid
    /// host messages).
    pub fn notify_client(&self, id: u64, error: &str) {
        let Ok(payload) = serde_json::to_vec(&serde_json::json!({
            "type": "error",
            "error": error,
        })) else {
            return;
        };
        let inner = self.lock();
        if let Some(client) = inner.clients.get(&id) {
            let _ = client.tx.try_send(Outbound::Text(Bytes::from(payload)));
        }
    }

    /// Accept a config message from the host: cache it, reset the GOP, notify
    /// all viewers and update stream status.
    pub fn apply_config(&self, id: u64, data: Bytes) -> Result<(), &'static str> {
        let header = parse_config_message(&data)?;
        let mut inner = self.lock();
        if inner.host_id != Some(id) {
            return Ok(());
        }
        inner.config_msg = Some(data.clone());
        inner.gop.clear();
        inner.stream = StreamMeta {
            live: true,
            width: header.width,
            height: header.height,
            fps: header.fps,
            audio: inner.audio_config_msg.is_some(),
        };
        inner.broadcast_status();

        let mut removed = Vec::new();
        let mut congestion_changed = false;
        for (cid, client) in inner.clients.iter_mut() {
            if client.role != Role::Viewer {
                continue;
            }
            client.awaiting_keyframe = true;
            if client.tx.try_send(Outbound::Binary(data.clone())).is_err() {
                removed.push(*cid);
            } else {
                congestion_changed |= note_viewer_progress(client);
            }
        }
        let removed_any = !removed.is_empty();
        for cid in removed {
            inner.remove_client(cid);
        }
        if removed_any {
            inner.broadcast_status();
        }
        if congestion_changed || removed_any {
            inner.notify_host_congestion_if_changed();
        }
        Ok(())
    }

    /// Accept an audio config message from the host: cache it, update status
    /// and broadcast it to all viewers.
    pub fn apply_audio_config(&self, id: u64, data: Bytes) -> Result<(), &'static str> {
        parse_audio_config_message(&data)?;
        let mut inner = self.lock();
        if inner.host_id != Some(id) {
            return Ok(());
        }
        let was_audio = inner.stream.audio;
        inner.audio_config_msg = Some(data.clone());
        inner.stream.audio = true;
        if !was_audio {
            inner.broadcast_status();
        }

        let mut removed = Vec::new();
        let mut congestion_changed = false;
        for (cid, client) in inner.clients.iter_mut() {
            if client.role != Role::Viewer {
                continue;
            }
            if client.tx.try_send(Outbound::Binary(data.clone())).is_err() {
                removed.push(*cid);
            } else {
                congestion_changed |= note_viewer_progress(client);
            }
        }
        let removed_any = !removed.is_empty();
        for cid in removed {
            inner.remove_client(cid);
        }
        if removed_any {
            inner.broadcast_status();
        }
        if congestion_changed || removed_any {
            inner.notify_host_congestion_if_changed();
        }
        Ok(())
    }

    /// Relay one encoded audio packet to all viewers. Audio packets are
    /// independent of video keyframes and are not cached in the GOP.
    pub fn publish_audio(&self, id: u64, data: Bytes) -> Result<(), &'static str> {
        parse_audio_message(&data)?;
        let mut inner = self.lock();
        if inner.host_id != Some(id) || inner.audio_config_msg.is_none() {
            return Ok(());
        }

        let mut removed = Vec::new();
        let mut congestion_changed = false;
        for (cid, client) in inner.clients.iter_mut() {
            if client.role != Role::Viewer {
                continue;
            }
            if client.tx.try_send(Outbound::Binary(data.clone())).is_err() {
                removed.push(*cid);
            } else {
                congestion_changed |= note_viewer_progress(client);
            }
        }
        let removed_any = !removed.is_empty();
        for cid in removed {
            inner.remove_client(cid);
        }
        if removed_any {
            inner.broadcast_status();
        }
        if congestion_changed || removed_any {
            inner.notify_host_congestion_if_changed();
        }
        Ok(())
    }

    /// Relay one host frame to viewers, maintaining the GOP cache. Slow
    /// viewers whose queue overflows are disconnected; their frontend
    /// reconnects and starts again from a cached config + GOP.
    pub fn publish_frame(&self, id: u64, data: Bytes) -> Result<(), &'static str> {
        let header = parse_frame_message(&data)?;
        let mut inner = self.lock();
        if inner.host_id != Some(id) || inner.config_msg.is_none() {
            return Ok(());
        }

        let keyframe = header.keyframe;
        let mut status_changed = false;
        if keyframe {
            inner.gop.clear();
            inner.gop.push_back(data.clone());
        } else if !inner.gop.is_empty() {
            inner.gop.push_back(data.clone());
            if inner.gop.len() > MAX_GOP_FRAMES {
                // New viewers wait for the next keyframe instead of buffering
                // an unbounded GOP.
                inner.gop.clear();
            }
        }
        if !inner.stream.live {
            inner.stream.live = true;
            status_changed = true;
        }

        let mut removed = Vec::new();
        let mut congestion_changed = false;
        for (cid, client) in inner.clients.iter_mut() {
            if client.role != Role::Viewer {
                continue;
            }
            if client.awaiting_keyframe {
                if !keyframe {
                    continue;
                }
                if client.tx.try_send(Outbound::Binary(data.clone())).is_err() {
                    removed.push(*cid);
                } else {
                    client.awaiting_keyframe = false;
                    congestion_changed |= note_viewer_progress(client);
                }
            } else if client.tx.try_send(Outbound::Binary(data.clone())).is_err() {
                removed.push(*cid);
            } else {
                congestion_changed |= note_viewer_progress(client);
            }
        }
        let removed_any = !removed.is_empty();
        for cid in removed {
            inner.remove_client(cid);
        }
        if status_changed || removed_any {
            inner.broadcast_status();
        }
        if congestion_changed || removed_any {
            inner.notify_host_congestion_if_changed();
        }
        Ok(())
    }

    /// Host stopped capturing but stays connected: clear stream state and let
    /// viewers wait for a new config.
    pub fn stop_host(&self, id: u64) {
        let mut inner = self.lock();
        if inner.host_id != Some(id) {
            return;
        }
        inner.reset_stream();
        inner.broadcast_status();
    }

    /// Current status payload as JSON bytes (also served by `/api/status`).
    pub fn status_json(&self) -> Bytes {
        let inner = self.lock();
        inner.status_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{
        AUDIO_CONFIG_HEADER_LEN, AUDIO_HEADER_LEN, CONFIG_HEADER_LEN, FLAG_KEYFRAME,
        FRAME_HEADER_LEN, MSG_AUDIO, MSG_AUDIO_CONFIG, MSG_CONFIG, MSG_FRAME,
    };
    use bytes::{BufMut, BytesMut};

    fn config_msg(w: u32, h: u32, fps: u32) -> Bytes {
        // Structurally valid avcC: version 1, one SPS, one PPS.
        let avcc = [
            1, 0x42, 0xe0, 0x2a, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x42, 0xe0, 0x2a, 0x01, 0x00, 0x02,
            0x68, 0xce,
        ];
        let mut b = BytesMut::with_capacity(CONFIG_HEADER_LEN + avcc.len());
        b.put_u8(MSG_CONFIG);
        b.put_u32(w);
        b.put_u32(h);
        b.put_u32(fps);
        b.put_u32(avcc.len() as u32);
        b.put_slice(&avcc);
        b.freeze()
    }

    fn frame_msg(key: bool, ts: u64, payload: &[u8]) -> Bytes {
        let mut b = BytesMut::with_capacity(FRAME_HEADER_LEN + payload.len());
        b.put_u8(MSG_FRAME);
        b.put_u8(if key { FLAG_KEYFRAME } else { 0 });
        b.put_u64(ts);
        b.put_u32(payload.len() as u32);
        b.put_slice(payload);
        b.freeze()
    }

    fn audio_config_msg(sample_rate: u32, channels: u32, description: &[u8]) -> Bytes {
        let mut b = BytesMut::with_capacity(AUDIO_CONFIG_HEADER_LEN + description.len());
        b.put_u8(MSG_AUDIO_CONFIG);
        b.put_u32(sample_rate);
        b.put_u32(channels);
        b.put_u32(description.len() as u32);
        b.put_slice(description);
        b.freeze()
    }

    fn audio_msg(ts: u64, payload: &[u8]) -> Bytes {
        let mut b = BytesMut::with_capacity(AUDIO_HEADER_LEN + payload.len());
        b.put_u8(MSG_AUDIO);
        b.put_u64(ts);
        b.put_u32(payload.len() as u32);
        b.put_slice(payload);
        b.freeze()
    }

    fn drain(rx: &mut mpsc::Receiver<Outbound>) -> Vec<Outbound> {
        let mut out = Vec::new();
        while let Ok(m) = rx.try_recv() {
            out.push(m);
        }
        out
    }

    fn last_status_viewers(rx: &mut mpsc::Receiver<Outbound>) -> Option<usize> {
        let mut count = None;
        for msg in drain(rx) {
            if let Outbound::Text(t) = msg {
                let v: serde_json::Value = serde_json::from_slice(&t).unwrap();
                if v["type"] == "status" {
                    count = Some(v["viewer_count"].as_u64().unwrap() as usize);
                }
            }
        }
        count
    }

    fn status_of(hub: &Hub) -> serde_json::Value {
        serde_json::from_slice(&hub.status_json()).unwrap()
    }

    #[test]
    fn viewer_count_tracks_connections_and_dedupes_reconnects() {
        let hub = Hub::new();
        let _host = hub.join_host();

        let v1 = hub.join_viewer(Some("tab-a".into()));
        let mut v2 = hub.join_viewer(Some("tab-b".into()));
        let status = status_of(&hub);
        assert_eq!(status["viewer_count"], 2);
        assert_eq!(status["host_connected"], true);

        let mut v3 = hub.join_viewer(Some("tab-c".into()));
        assert_eq!(last_status_viewers(&mut v3.rx), Some(3));

        // Same tab reconnects: old connection replaced, count stays 3.
        let v1_re = hub.join_viewer(Some("tab-a".into()));
        drop(v1);
        drop(v3);
        assert_eq!(status_of(&hub)["viewer_count"], 3);
        assert_eq!(last_status_viewers(&mut v2.rx), Some(3));

        hub.leave(v2.id);
        assert_eq!(status_of(&hub)["viewer_count"], 2);
        hub.leave(v1_re.id);
        assert_eq!(status_of(&hub)["viewer_count"], 1);
    }

    #[test]
    fn relays_config_keyframe_and_deltas_and_replays_gop() {
        let hub = Hub::new();
        let host = hub.join_host();
        let mut viewer = hub.join_viewer(None);
        let _ = drain(&mut viewer.rx);

        let cfg = config_msg(1280, 720, 60);
        hub.apply_config(host.id, cfg.clone()).unwrap();
        let key = frame_msg(true, 0, &[0, 0, 0, 4, 1, 2, 3, 4]);
        let delta = frame_msg(false, 16_666, &[0, 0, 0, 3, 5, 6, 7]);
        hub.publish_frame(host.id, key.clone()).unwrap();
        hub.publish_frame(host.id, delta.clone()).unwrap();

        let msgs = drain(&mut viewer.rx);
        assert!(msgs.contains(&Outbound::Binary(cfg.clone())));
        assert!(msgs.contains(&Outbound::Binary(key.clone())));
        assert!(msgs.contains(&Outbound::Binary(delta.clone())));

        // Late viewer gets status + config + full GOP up to current delta.
        let mut late = hub.join_viewer(None);
        let msgs = drain(&mut late.rx);
        assert!(matches!(msgs[0], Outbound::Text(_)));
        assert_eq!(
            msgs[1..],
            vec![
                Outbound::Binary(cfg.clone()),
                Outbound::Binary(key.clone()),
                Outbound::Binary(delta.clone()),
            ]
        );

        // Next delta is delivered live.
        let delta2 = frame_msg(false, 33_333, &[0, 0, 0, 1, 9]);
        hub.publish_frame(host.id, delta2.clone()).unwrap();
        assert!(drain(&mut late.rx).contains(&Outbound::Binary(delta2)));
    }

    #[test]
    fn relays_audio_config_and_packets_and_resets_on_host_leave() {
        let hub = Hub::new();
        let host = hub.join_host();
        let mut viewer = hub.join_viewer(None);
        let _ = drain(&mut viewer.rx);

        let audio_cfg = audio_config_msg(48_000, 2, b"OpusHead");
        hub.apply_audio_config(host.id, audio_cfg.clone()).unwrap();
        let packet = audio_msg(20_000, &[1, 2, 3]);
        hub.publish_audio(host.id, packet.clone()).unwrap();

        let msgs = drain(&mut viewer.rx);
        assert!(msgs.contains(&Outbound::Binary(audio_cfg.clone())));
        assert!(msgs.contains(&Outbound::Binary(packet.clone())));
        let status = status_of(&hub);
        assert_eq!(status["audio"], true);
        assert_eq!(status["live"], false);

        // A late viewer receives the cached audio config but not past packets.
        let mut late = hub.join_viewer(None);
        let msgs = drain(&mut late.rx);
        assert_eq!(msgs.len(), 2); // status + audio config
        assert!(matches!(msgs[0], Outbound::Text(_)));
        assert_eq!(msgs[1], Outbound::Binary(audio_cfg.clone()));
        let late_status: serde_json::Value = match &msgs[0] {
            Outbound::Text(t) => serde_json::from_slice(t).unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(late_status["audio"], true);

        let video_cfg = config_msg(1280, 720, 60);
        hub.apply_config(host.id, video_cfg.clone()).unwrap();
        let key = frame_msg(true, 0, &[0, 0, 0, 1, 1]);
        hub.publish_frame(host.id, key).unwrap();
        let msgs = drain(&mut late.rx);
        assert!(msgs.contains(&Outbound::Binary(video_cfg)));
        let status = status_of(&hub);
        assert_eq!(status["live"], true);
        assert_eq!(status["audio"], true);

        hub.leave(host.id);
        let status = status_of(&hub);
        assert_eq!(status["live"], false);
        assert_eq!(status["audio"], false);
        assert_eq!(status["width"], 0);

        let mut after = hub.join_viewer(None);
        let msgs = drain(&mut after.rx);
        assert!(matches!(msgs[0], Outbound::Text(_)));
        assert!(!msgs.iter().any(|m| matches!(m, Outbound::Binary(_))));
    }

    #[test]
    fn new_keyframe_resets_gop_and_config_broadcasts() {
        let hub = Hub::new();
        let host = hub.join_host();
        let mut viewer = hub.join_viewer(None);
        let _ = drain(&mut viewer.rx);

        hub.apply_config(host.id, config_msg(640, 360, 30)).unwrap();
        let k1 = frame_msg(true, 0, &[0, 0, 0, 1, 1]);
        let d1 = frame_msg(false, 1, &[0, 0, 0, 1, 2]);
        hub.publish_frame(host.id, k1).unwrap();
        hub.publish_frame(host.id, d1).unwrap();
        let _ = drain(&mut viewer.rx);

        let k2 = frame_msg(true, 2, &[0, 0, 0, 1, 3]);
        hub.publish_frame(host.id, k2.clone()).unwrap();
        assert!(drain(&mut viewer.rx).contains(&Outbound::Binary(k2)));

        let mut late = hub.join_viewer(None);
        let msgs = drain(&mut late.rx);
        assert_eq!(msgs.len(), 3); // status + config + just the latest keyframe
        assert!(matches!(msgs[1], Outbound::Binary(_)));
        assert_eq!(
            msgs[2],
            Outbound::Binary(frame_msg(true, 2, &[0, 0, 0, 1, 3]))
        );
    }

    #[test]
    fn viewers_cannot_publish_and_host_disconnect_resets_stream() {
        let hub = Hub::new();
        let host = hub.join_host();
        let mut viewer = hub.join_viewer(None);
        let _ = drain(&mut viewer.rx);

        hub.apply_config(viewer.id, config_msg(640, 360, 30))
            .unwrap();
        hub.publish_frame(viewer.id, frame_msg(true, 0, &[0, 0, 0, 1, 1]))
            .unwrap();
        assert!(!drain(&mut viewer.rx)
            .iter()
            .any(|m| matches!(m, Outbound::Binary(_))));

        hub.apply_config(host.id, config_msg(1920, 1080, 60))
            .unwrap();
        let key = frame_msg(true, 10, &[0, 0, 0, 1, 7]);
        hub.publish_frame(host.id, key.clone()).unwrap();
        assert!(drain(&mut viewer.rx).contains(&Outbound::Binary(key)));
        let status: serde_json::Value = serde_json::from_slice(&hub.status_json()).unwrap();
        assert_eq!(status["live"], true);
        assert_eq!(status["width"], 1920);

        hub.leave(host.id);
        let status: serde_json::Value = serde_json::from_slice(&hub.status_json()).unwrap();
        assert_eq!(status["live"], false);
        assert_eq!(status["host_connected"], false);
        assert_eq!(status["viewer_count"], 1);

        // Viewer remains connected; new host reconnects and starts a new stream.
        let host2 = hub.join_host();
        hub.apply_config(host2.id, config_msg(1280, 720, 30))
            .unwrap();
        let key2 = frame_msg(true, 20, &[0, 0, 0, 1, 8]);
        hub.publish_frame(host2.id, key2.clone()).unwrap();
        let msgs = drain(&mut viewer.rx);
        assert!(msgs.contains(&Outbound::Binary(key2)));
    }

    #[test]
    fn dropped_viewer_is_removed_on_publish() {
        let hub = Hub::new();
        let host = hub.join_host();
        let viewer = hub.join_viewer(None);
        drop(viewer.rx);
        hub.apply_config(host.id, config_msg(640, 360, 30)).unwrap();
        hub.publish_frame(host.id, frame_msg(true, 0, &[0, 0, 0, 1, 1]))
            .unwrap();
        let status: serde_json::Value = serde_json::from_slice(&hub.status_json()).unwrap();
        assert_eq!(status["viewer_count"], 0);
    }

    #[test]
    fn host_disconnect_replaces_old_host_without_resetting_new_stream() {
        let hub = Hub::new();
        let host1 = hub.join_host();
        hub.apply_config(host1.id, config_msg(1920, 1080, 60))
            .unwrap();
        let host2 = hub.join_host();
        hub.leave(host1.id);
        let status: serde_json::Value = serde_json::from_slice(&hub.status_json()).unwrap();
        assert_eq!(status["host_connected"], true);
        assert_eq!(status["live"], false);
        hub.apply_config(host2.id, config_msg(1280, 720, 30))
            .unwrap();
        let status: serde_json::Value = serde_json::from_slice(&hub.status_json()).unwrap();
        assert_eq!(status["live"], true);
        assert_eq!(status["width"], 1280);
    }

    fn congestion_of(rx: &mut mpsc::Receiver<Outbound>) -> Option<bool> {
        let mut congested = None;
        for msg in drain(rx) {
            if let Outbound::Text(t) = msg {
                let v: serde_json::Value = serde_json::from_slice(&t).unwrap();
                if v["type"] == "congestion" {
                    congested = Some(v["congested"].as_bool().unwrap());
                }
            }
        }
        congested
    }

    #[test]
    fn slow_viewer_backlog_reports_congestion_to_host_and_clears() {
        let hub = Hub::new();
        let mut host = hub.join_host();
        let mut viewer = hub.join_viewer(None);
        hub.apply_config(host.id, config_msg(640, 360, 30)).unwrap();
        drain(&mut host.rx);
        for i in 0..40 {
            hub.publish_frame(host.id, frame_msg(i == 0, i * 1000, &[1, 2, 3]))
                .unwrap();
        }
        assert_eq!(congestion_of(&mut host.rx), Some(true));
        let _ = drain(&mut viewer.rx);
        hub.publish_frame(host.id, frame_msg(false, 50_000, &[1]))
            .unwrap();
        assert_eq!(congestion_of(&mut host.rx), Some(false));
        assert!(!drain(&mut viewer.rx).is_empty());
    }
}
