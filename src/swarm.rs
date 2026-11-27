//! Multi-node real-time `BitTorrent` fan-out and offset-aware segment routing.

use std::time::Duration;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::{
    config::{normalize_hash, Config},
    error::MeshError,
    peer::PeerRegistry,
};

/// Action dispatched across `bt_enabled` mesh peers for real-time playback acceleration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FanoutAction {
    /// Start active head+tail prewarm on peers to race `head_ready` across independent IPs.
    Add,
    /// Shift peer `FileStream` cursors (optionally staggered for multi-node lookahead).
    Seek,
    /// Pause playback on peers when the user pauses or closes the player.
    Pause,
    /// Delete cached torrent files on peers when evicted or deleted.
    Delete,
}

/// Request payload for `POST /mesh/bt/fanout`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FanoutRequest {
    /// Fan-out action to execute.
    pub action: FanoutAction,
    /// 40-char hex `BitTorrent` info-hash.
    pub hash: String,
    /// Magnet URI (required for [`FanoutAction::Add`]).
    #[serde(default)]
    pub magnet: Option<String>,
    /// Playback position in seconds (used by [`FanoutAction::Seek`]).
    #[serde(default)]
    pub time: f64,
    /// Total duration in seconds (used by [`FanoutAction::Seek`]).
    #[serde(default)]
    pub duration: f64,
    /// Optional per-peer lookahead stagger in seconds for [`FanoutAction::Seek`].
    #[serde(default)]
    pub stagger_secs: f64,
}

/// Summary returned by `POST /mesh/bt/fanout`.
#[derive(Debug, Clone, Serialize)]
pub struct FanoutResponse {
    /// Number of nodes (local or peers) that accepted the action.
    pub dispatched: usize,
}

/// Execute a fan-out action against the local `xstream_bt` daemon.
///
/// # Errors
/// Returns [`MeshError::InvalidInput`] for malformed hashes or [`MeshError::Upstream`] on failure.
pub async fn execute_local_bt_action(
    client: &Client,
    bt_url: &str,
    req: &FanoutRequest,
) -> Result<(), MeshError> {
    let hash = normalize_hash(&req.hash)
        .ok_or_else(|| MeshError::InvalidInput("invalid info-hash".to_string()))?;

    let resp = match req.action {
        FanoutAction::Add => {
            let magnet = req
                .magnet
                .as_deref()
                .ok_or_else(|| MeshError::InvalidInput("magnet required for add".to_string()))?;
            client
                .post(format!("{bt_url}/torrent/add"))
                .json(&serde_json::json!({ "magnet": magnet, "prefetch": false }))
                .timeout(Duration::from_secs(5))
                .send()
                .await
        }
        FanoutAction::Seek => {
            client
                .post(format!("{bt_url}/torrent/seek"))
                .json(&serde_json::json!({
                    "hash": hash,
                    "time": req.time,
                    "duration": req.duration,
                }))
                .timeout(Duration::from_secs(3))
                .send()
                .await
        }
        FanoutAction::Pause => {
            client
                .post(format!("{bt_url}/torrent/pause"))
                .json(&serde_json::json!({ "hash": hash, "force": true }))
                .timeout(Duration::from_secs(3))
                .send()
                .await
        }
        FanoutAction::Delete => {
            client
                .delete(format!("{bt_url}/api/cache/{hash}"))
                .timeout(Duration::from_secs(5))
                .send()
                .await
        }
    }
    .map_err(|err| MeshError::Upstream(format!("local bt fanout failed: {err}")))?;

    if resp.status().is_success() || resp.status().as_u16() == 404 {
        Ok(())
    } else {
        Err(MeshError::Upstream(format!(
            "local bt returned {}",
            resp.status()
        )))
    }
}

/// Dispatch a fan-out action in parallel to all healthy `bt_enabled` peer nodes.
pub async fn fanout_to_peers(
    client: &Client,
    config: &Config,
    peers: &PeerRegistry,
    req: &FanoutRequest,
) -> usize {
    let targets: Vec<_> = peers
        .healthy_peers()
        .into_iter()
        .filter(|p| p.bt_enabled)
        .collect();
    if targets.is_empty() {
        return 0;
    }

    let mut tasks = Vec::with_capacity(targets.len());
    for (idx, peer) in targets.into_iter().enumerate() {
        let mut peer_req = req.clone();
        if matches!(peer_req.action, FanoutAction::Seek) && peer_req.stagger_secs > 0.0 {
            let mult = f64::from(u32::try_from(idx + 1).unwrap_or(1));
            let shifted = peer_req.time + peer_req.stagger_secs * mult;
            peer_req.time = if peer_req.duration > 0.0 {
                shifted.min(peer_req.duration)
            } else {
                shifted
            };
            peer_req.stagger_secs = 0.0;
        }
        let client = client.clone();
        let token = config.token.clone();
        tasks.push(tokio::spawn(async move {
            let mut http = client
                .post(format!("{}/mesh/bt/fanout", peer.url))
                .header("x-omesh-hop", "1")
                .json(&peer_req)
                .timeout(Duration::from_secs(3));
            if let Some(tok) = token {
                http = http.bearer_auth(tok);
            }
            match http.send().await {
                Ok(r) if r.status().is_success() => true,
                Ok(r) => {
                    debug!(peer = %peer.id, status = %r.status(), "peer bt fanout rejected");
                    false
                }
                Err(err) => {
                    debug!(peer = %peer.id, error = %err, "peer bt fanout failed");
                    false
                }
            }
        }));
    }

    let mut ok = 0usize;
    for t in tasks {
        if matches!(t.await, Ok(true)) {
            ok += 1;
        }
    }
    ok
}

/// Extract the byte start offset from an HTTP `Range: bytes=<start>-...` header.
pub fn parse_range_start(range_hdr: Option<&str>) -> Option<u64> {
    let raw = range_hdr?.trim().strip_prefix("bytes=")?;
    let first = raw.split(',').next()?.trim();
    let (start_str, _) = first.split_once('-')?;
    let trimmed = start_str.trim();
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

/// Return `true` if `offset` falls inside a cached (`state == 2`) segment of `piece_segments`.
pub fn is_offset_cached(piece_segments: &[(f64, f64, u8)], video_size: u64, offset: u64) -> bool {
    if video_size == 0 || piece_segments.is_empty() {
        return false;
    }
    let clamped = offset.min(video_size);
    let pct_basis = u128::from(clamped).saturating_mul(10_000) / u128::from(video_size);
    let pct = f64::from(u32::try_from(pct_basis).unwrap_or(10_000)) / 100.0;
    piece_segments
        .iter()
        .any(|&(start, end, state)| state == 2 && pct >= start && pct <= end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_range_start_offsets() {
        assert_eq!(
            parse_range_start(Some("bytes=0-1023")),
            Some(0),
            "zero start"
        );
        assert_eq!(
            parse_range_start(Some("bytes=1048576-")),
            Some(1_048_576),
            "open-ended range"
        );
        assert_eq!(parse_range_start(Some("bytes=-500")), None, "suffix range");
        assert_eq!(parse_range_start(None), None, "no header");
    }

    #[test]
    fn detects_cached_offset_in_piece_segments() {
        let segs = vec![(0.0, 25.0, 2_u8), (25.0, 50.0, 1_u8), (50.0, 100.0, 0_u8)];
        assert!(
            is_offset_cached(&segs, 1000, 100),
            "10% is inside cached [0..25]"
        );
        assert!(
            !is_offset_cached(&segs, 1000, 300),
            "30% is downloading, not cached"
        );
        assert!(!is_offset_cached(&segs, 1000, 750), "75% is missing");
    }
}
