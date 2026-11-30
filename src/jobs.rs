//! Compute job runner for `omesh` (lossless MP4 `faststart` remux + `ostore` archival + peer offload).

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use futures_util::StreamExt;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::{fs, io::AsyncWriteExt, process::Command, sync::Semaphore};
use tokio_util::io::ReaderStream;
use tracing::{info, warn};

#[derive(Clone, Copy)]
enum WorkerNeed {
    Any,
    BtCapable,
}

#[derive(Deserialize)]
struct BtStatus {
    #[serde(default)]
    name: Option<String>,
    video_file: Option<String>,
    #[serde(default)]
    video_size: u64,
    #[serde(default)]
    ready: bool,
    progress: f64,
}

use crate::{
    config::{normalize_hash, Config},
    error::MeshError,
    peer::PeerRegistry,
};

/// Requested compute job payload submitted to `POST /mesh/jobs`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum JobSpec {
    /// Remux a completed local `xstream_bt` video with `-movflags +faststart` and upload to `ostore`.
    FaststartArchive {
        /// 40-char hex `BitTorrent` info-hash.
        hash: String,
        /// Optional target node (`"local"`, `"auto"`, or a specific peer ID like `"rn"`).
        #[serde(default)]
        target: Option<String>,
    },
    /// Download an existing `ostore` MP4, remux with `-movflags +faststart`, and re-upload to `ostore`.
    FaststartOstore {
        /// Source object path inside `ostore`.
        source_path: String,
        /// Destination object path inside `ostore` (defaults to overwriting `source_path`).
        #[serde(default)]
        dest_path: Option<String>,
        /// Optional target node (`"local"`, `"auto"`, or a specific peer ID).
        #[serde(default)]
        target: Option<String>,
    },
    /// Add a magnet to a BT-enabled worker, wait for completion, faststart-remux, and archive to `ostore`.
    BtArchive {
        /// 40-char hex `BitTorrent` info-hash.
        hash: String,
        /// Magnet URI to fetch via the worker's `xstream_bt`.
        magnet: String,
        /// Optional target node (`"local"`, `"auto"`, or a specific peer ID).
        #[serde(default)]
        target: Option<String>,
    },
}

/// Lifecycle state of a compute job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum JobState {
    /// Queued and waiting to execute.
    Queued,
    /// Actively executing.
    Running,
    /// Forwarded to a remote peer worker.
    Dispatched,
    /// Completed successfully.
    Done,
    /// Failed with an error message.
    Failed,
}

/// Public job record returned by `POST /mesh/jobs` and `GET /mesh/jobs/{id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    /// Unique job identifier.
    pub id: String,
    /// Node that accepted or executed the job.
    pub node_id: String,
    /// Optional 40-char hex info-hash associated with this job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    /// Current lifecycle state.
    pub state: JobState,
    /// Human-readable summary or output object path.
    pub detail: String,
    /// Unix creation timestamp in seconds.
    pub created_at: u64,
    /// Unix last-update timestamp in seconds.
    pub updated_at: u64,
}

/// Thread-safe in-memory job registry and async executor.
#[derive(Debug, Clone)]
pub struct JobManager {
    config: Arc<Config>,
    client: Client,
    peers: PeerRegistry,
    next_id: Arc<AtomicU64>,
    jobs: Arc<RwLock<HashMap<String, JobRecord>>>,
    worker_sem: Arc<Semaphore>,
}

/// Terminal (`Done`/`Failed`) job records older than this TTL are pruned from memory.
const TERMINAL_JOB_TTL_SECS: u64 = 7200;

/// Remove leftover `.raw.mp4` / `.faststart.mp4` temp files in `work_dir` after a crash or restart.
fn sweep_stale_work_dir(work_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(work_dir) else {
        return;
    };
    let mut removed = 0_u64;
    let mut bytes_freed = 0_u64;
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if s.ends_with(".raw.mp4") || s.ends_with(".faststart.mp4") {
            let sz = entry.metadata().map_or(0, |m| m.len());
            if std::fs::remove_file(&path).is_ok() {
                removed = removed.saturating_add(1);
                bytes_freed = bytes_freed.saturating_add(sz);
            }
        }
    }
    if removed > 0 {
        info!(removed, bytes_freed, dir = %work_dir.display(), "swept stale omesh work_dir temp files at startup");
    }
}

impl JobManager {
    /// Construct a new [`JobManager`] with a disk-aware concurrency semaphore.
    pub fn new(config: Arc<Config>, client: Client, peers: PeerRegistry) -> Self {
        sweep_stale_work_dir(&config.work_dir);
        let default_permits = if crate::router::free_disk_for_path(&config.work_dir)
            >= crate::peer::JOB_DISK_HEADROOM_BYTES.saturating_mul(2)
        {
            2
        } else {
            1
        };
        let permits = std::env::var("OMESH_MAX_CONCURRENT_JOBS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map_or(default_permits, |n| n.clamp(1, 4));
        Self {
            config,
            client,
            peers,
            next_id: Arc::new(AtomicU64::new(1)),
            jobs: Arc::new(RwLock::new(HashMap::new())),
            worker_sem: Arc::new(Semaphore::new(permits)),
        }
    }

    /// Count of currently active (`Queued` or `Running`) jobs on this node.
    pub fn active_count(&self) -> usize {
        self.jobs.read().map_or(0, |map| {
            map.values()
                .filter(|j| matches!(j.state, JobState::Queued | JobState::Running))
                .count()
        })
    }

    /// Return all known job records ordered newest first (pruning expired terminal records).
    pub fn list(&self) -> Vec<JobRecord> {
        self.prune_expired_jobs();
        let mut out: Vec<JobRecord> = self
            .jobs
            .read()
            .map_or_else(|_| Vec::new(), |map| map.values().cloned().collect());
        out.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.id.cmp(&a.id))
        });
        out
    }

    fn prune_expired_jobs(&self) {
        let cutoff = unix_now().saturating_sub(TERMINAL_JOB_TTL_SECS);
        if let Ok(mut map) = self.jobs.write() {
            map.retain(|_, j| {
                !matches!(j.state, JobState::Done | JobState::Failed) || j.updated_at >= cutoff
            });
        }
    }

    /// Look up a single job by ID.
    pub fn get(&self, id: &str) -> Option<JobRecord> {
        self.jobs.read().ok().and_then(|map| map.get(id).cloned())
    }

    /// Submit a new compute job, optionally dispatching it to a healthy remote peer.
    ///
    /// # Errors
    /// Returns [`MeshError::InvalidInput`] for invalid hashes or paths, or [`MeshError::Upstream`]
    /// if remote dispatch fails.
    pub async fn submit(&self, spec: JobSpec) -> Result<JobRecord, MeshError> {
        let (target, need) = match &spec {
            JobSpec::FaststartArchive { hash, target } => {
                if normalize_hash(hash).is_none() {
                    return Err(MeshError::InvalidInput(
                        "invalid 40-char hex hash".to_string(),
                    ));
                }
                (target.as_deref(), WorkerNeed::Any)
            }
            JobSpec::FaststartOstore {
                source_path,
                dest_path,
                target,
            } => {
                validate_object_path(source_path)?;
                if let Some(dst) = dest_path.as_deref() {
                    validate_object_path(dst)?;
                }
                (target.as_deref(), WorkerNeed::Any)
            }
            JobSpec::BtArchive {
                hash,
                magnet,
                target,
            } => {
                if normalize_hash(hash).is_none() {
                    return Err(MeshError::InvalidInput(
                        "invalid 40-char hex hash".to_string(),
                    ));
                }
                if !magnet.trim().starts_with("magnet:?") {
                    return Err(MeshError::InvalidInput("invalid magnet URI".to_string()));
                }
                (target.as_deref(), WorkerNeed::BtCapable)
            }
        };

        // Remote compute offload when requested (`"auto"` or explicit peer ID).
        if let Some(peer) = self.resolve_remote_target(target, need) {
            return self.dispatch_to_peer(&peer.id, &peer.url, spec).await;
        }

        let job_hash = match &spec {
            JobSpec::FaststartArchive { hash, .. } | JobSpec::BtArchive { hash, .. } => {
                normalize_hash(hash)
            }
            JobSpec::FaststartOstore { .. } => None,
        };

        // Deduplicate if the same hash is already queued or running locally.
        if let Some(existing) = job_hash.as_deref().and_then(|h| self.find_active_by_hash(h)) {
            return Ok(existing);
        }

        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        let now = unix_now();
        let id = format!("{}-{now}-{seq}", self.config.node_id);
        let rec = JobRecord {
            id: id.clone(),
            node_id: self.config.node_id.clone(),
            hash: job_hash,
            state: JobState::Queued,
            detail: "queued (waiting for slot)".to_string(),
            created_at: now,
            updated_at: now,
        };
        self.insert_job(rec.clone());

        let mgr = self.clone();
        let job_id = id;
        tokio::spawn(async move {
            let Ok(_permit) = Arc::clone(&mgr.worker_sem).acquire_owned().await else {
                return;
            };
            mgr.update_job(&job_id, JobState::Running, "starting");
            let res = match spec {
                JobSpec::FaststartArchive { hash, .. } => mgr.run_faststart_archive(&hash).await,
                JobSpec::FaststartOstore {
                    source_path,
                    dest_path,
                    ..
                } => {
                    mgr.run_faststart_ostore(&source_path, dest_path.as_deref())
                        .await
                }
                JobSpec::BtArchive { hash, magnet, .. } => {
                    mgr.run_bt_archive(&job_id, &hash, &magnet).await
                }
            };
            match res {
                Ok(detail) => {
                    info!(job_id = %job_id, detail = %detail, "compute job completed");
                    mgr.update_job(&job_id, JobState::Done, detail);
                }
                Err(err) => {
                    warn!(job_id = %job_id, error = %err, "compute job failed");
                    mgr.update_job(&job_id, JobState::Failed, err.to_string());
                }
            }
        });

        Ok(rec)
    }

    fn insert_job(&self, rec: JobRecord) {
        if let Ok(mut map) = self.jobs.write() {
            if let Some(ref h) = rec.hash {
                map.retain(|_, j| {
                    !(j.state == JobState::Failed && j.hash.as_deref() == Some(h.as_str()))
                });
            }
            map.insert(rec.id.clone(), rec);
        }
    }

    fn find_active_by_hash(&self, hash: &str) -> Option<JobRecord> {
        self.jobs.read().ok().and_then(|map| {
            map.values()
                .find(|j| {
                    j.hash.as_deref() == Some(hash)
                        && matches!(j.state, JobState::Queued | JobState::Running)
                })
                .cloned()
        })
    }

    fn resolve_remote_target(
        &self,
        target: Option<&str>,
        need: WorkerNeed,
    ) -> Option<crate::peer::PeerSnapshot> {
        let candidates: Vec<_> = self
            .peers
            .healthy_peers()
            .into_iter()
            .filter(|p| matches!(need, WorkerNeed::Any) || p.bt_enabled)
            .collect();
        match target {
            Some("auto") => {
                let best_peer = crate::peer::select_best_worker_with_headroom(&candidates).cloned();
                let local_eligible =
                    matches!(need, WorkerNeed::Any) || self.config.bt_url.is_some();
                if local_eligible {
                    let local_active = self.active_count();
                    let local_free = crate::router::free_disk_for_path(&self.config.work_dir);
                    if crate::peer::has_job_capacity(local_active, local_free) {
                        match &best_peer {
                            None => return None,
                            Some(peer)
                                if (local_active, std::cmp::Reverse(local_free))
                                    <= (peer.active_jobs, std::cmp::Reverse(peer.free_disk_bytes)) =>
                            {
                                return None;
                            }
                            Some(_) => {}
                        }
                    }
                }
                best_peer.or_else(|| crate::peer::select_best_worker(&candidates).cloned())
            }
            Some("local") | None => None,
            Some(peer_id) if peer_id == self.config.node_id => None,
            Some(peer_id) => candidates.into_iter().find(|p| p.id == peer_id),
        }
    }

    async fn dispatch_to_peer(
        &self,
        peer_id: &str,
        peer_url: &str,
        spec: JobSpec,
    ) -> Result<JobRecord, MeshError> {
        let pinned_spec = match spec {
            JobSpec::FaststartArchive { hash, .. } => JobSpec::FaststartArchive {
                hash,
                target: Some("local".to_string()),
            },
            JobSpec::FaststartOstore {
                source_path,
                dest_path,
                ..
            } => JobSpec::FaststartOstore {
                source_path,
                dest_path,
                target: Some("local".to_string()),
            },
            JobSpec::BtArchive { hash, magnet, .. } => JobSpec::BtArchive {
                hash,
                magnet,
                target: Some("local".to_string()),
            },
        };

        let mut req = self
            .client
            .post(format!("{peer_url}/mesh/jobs"))
            .json(&pinned_spec);
        if let Some(tok) = &self.config.token {
            req = req.bearer_auth(tok);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| MeshError::Upstream(format!("dispatch to {peer_id} failed: {err}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(MeshError::Upstream(format!(
                "peer {peer_id} rejected job ({status}): {body}"
            )));
        }
        let mut remote = resp
            .json::<JobRecord>()
            .await
            .map_err(|err| MeshError::Upstream(format!("invalid peer job response: {err}")))?;
        remote.state = JobState::Dispatched;
        if let Ok(mut map) = self.jobs.write() {
            map.insert(remote.id.clone(), remote.clone());
        }
        Ok(remote)
    }

    fn update_job(&self, id: &str, state: JobState, detail: impl Into<String>) {
        if let Ok(mut map) = self.jobs.write() {
            if let Some(entry) = map.get_mut(id) {
                entry.state = state;
                entry.detail = detail.into();
                entry.updated_at = unix_now();
            }
        }
    }

    async fn run_faststart_archive(&self, raw_hash: &str) -> Result<String, MeshError> {
        let hash = normalize_hash(raw_hash)
            .ok_or_else(|| MeshError::InvalidInput("invalid info-hash".to_string()))?;
        let bt_url = self
            .config
            .bt_url
            .as_deref()
            .ok_or_else(|| MeshError::Internal("OMESH_BT_URL not configured".to_string()))?;
        let ostore_url =
            self.config.ostore_url.as_deref().ok_or_else(|| {
                MeshError::Internal("OMESH_OSTORE_URL not configured".to_string())
            })?;

        let status_resp = self
            .client
            .get(format!("{bt_url}/torrent/status/{hash}"))
            .send()
            .await
            .map_err(|err| MeshError::Upstream(format!("xstream_bt status failed: {err}")))?;
        if !status_resp.status().is_success() {
            return Err(MeshError::NotFound(format!(
                "torrent {hash} not found in local xstream_bt"
            )));
        }

        let st: BtStatus = status_resp
            .json()
            .await
            .map_err(|err| MeshError::Upstream(format!("parse xstream_bt status: {err}")))?;
        if st.progress < 99.9 {
            return Err(MeshError::InvalidInput(format!(
                "torrent {hash} is only {:.1}% downloaded; wait for completion before archiving",
                st.progress
            )));
        }
        let rel = st
            .video_file
            .ok_or_else(|| MeshError::NotFound(format!("no video file for {hash}")))?;
        validate_object_path(&rel)?;

        let direct = self.config.bt_cache_dir.join(&rel);
        let src_path = if direct.exists() {
            direct
        } else if let Some(name) = st.name.as_deref() {
            validate_object_path(name)?;
            let nested = self.config.bt_cache_dir.join(name).join(&rel);
            if nested.exists() {
                nested
            } else {
                return Err(MeshError::NotFound(format!(
                    "local video missing at {} and {}",
                    direct.display(),
                    nested.display()
                )));
            }
        } else {
            return Err(MeshError::NotFound(format!(
                "local video missing at {}",
                direct.display()
            )));
        };

        fs::create_dir_all(&self.config.work_dir)
            .await
            .map_err(|err| MeshError::Internal(format!("create work_dir failed: {err}")))?;
        let out_path = self.config.work_dir.join(format!("{hash}.faststart.mp4"));

        run_ffmpeg_faststart(&src_path, &out_path).await?;
        let dest_key = format!("{}/{hash}.mp4", self.config.media_prefix);
        let upload_res = self
            .upload_file_to_ostore(ostore_url, &dest_key, &out_path)
            .await;
        let _ = fs::remove_file(&out_path).await;
        upload_res?;

        Ok(format!("archived to ostore:{dest_key}"))
    }

    async fn run_bt_archive(
        &self,
        job_id: &str,
        raw_hash: &str,
        magnet: &str,
    ) -> Result<String, MeshError> {
        let hash = normalize_hash(raw_hash)
            .ok_or_else(|| MeshError::InvalidInput("invalid info-hash".to_string()))?;
        let bt_url = self
            .config
            .bt_url
            .as_deref()
            .ok_or_else(|| MeshError::Internal("OMESH_BT_URL not configured".to_string()))?;
        let ostore_url =
            self.config.ostore_url.as_deref().ok_or_else(|| {
                MeshError::Internal("OMESH_OSTORE_URL not configured".to_string())
            })?;

        self.update_job(job_id, JobState::Running, "fetching metadata");
        // 1. Trigger active magnet resolution in local xstream_bt (120s timeout for cold DHT metadata).
        let add_resp = self
            .client
            .post(format!("{bt_url}/torrent/add"))
            .timeout(std::time::Duration::from_secs(120))
            .json(&serde_json::json!({ "magnet": magnet, "prefetch": false }))
            .send()
            .await
            .map_err(|err| MeshError::Upstream(format!("xstream_bt add failed: {err}")))?;
        if !add_resp.status().is_success() {
            return Err(MeshError::Upstream(format!(
                "xstream_bt add returned {}",
                add_resp.status()
            )));
        }

        // 2. Wait for torrent metadata resolution (up to 180s).
        let mut expected_size: u64 = 0;
        let mut already_complete = false;
        for _ in 0..90_u32 {
            let st_resp = self
                .client
                .get(format!("{bt_url}/torrent/status/{hash}"))
                .timeout(std::time::Duration::from_secs(10))
                .send()
                .await
                .map_err(|err| MeshError::Upstream(format!("xstream_bt status failed: {err}")))?;
            if st_resp.status().is_success() {
                if let Ok(st) = st_resp.json::<BtStatus>().await {
                    if st.ready && st.video_size > 0 {
                        expected_size = st.video_size;
                        already_complete = st.progress >= 99.9;
                        break;
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        if expected_size == 0 {
            self.reclaim_worker_bt(bt_url, &hash).await;
            return Err(MeshError::Upstream(format!(
                "bt_archive timed out waiting for metadata on {hash}"
            )));
        }

        if already_complete {
            self.update_job(job_id, JobState::Running, "remuxing faststart");
            let res = self.run_faststart_archive(&hash).await;
            self.reclaim_worker_bt(bt_url, &hash).await;
            return res;
        }

        // 3. Drive xstream_bt's strict on-demand FileStream from byte 0 to EOF so librqbit
        //    pulls the full video at peer speed while protected from watermark/pause brakes.
        fs::create_dir_all(&self.config.work_dir)
            .await
            .map_err(|err| MeshError::Internal(format!("create work_dir failed: {err}")))?;
        let raw_path = self.config.work_dir.join(format!("{hash}.raw.mp4"));
        let out_path = self.config.work_dir.join(format!("{hash}.faststart.mp4"));

        self.update_job(job_id, JobState::Running, "downloading (0%)");
        let downloaded = match self
            .pull_bt_stream_to_file(job_id, bt_url, &hash, &raw_path, expected_size)
            .await
        {
            Ok(n) => n,
            Err(err) => {
                self.reclaim_worker_bt(bt_url, &hash).await;
                return Err(err);
            }
        };
        if downloaded < expected_size {
            let _ = fs::remove_file(&raw_path).await;
            self.reclaim_worker_bt(bt_url, &hash).await;
            return Err(MeshError::Upstream(format!(
                "bt_archive short stream for {hash}: got {downloaded}/{expected_size} bytes"
            )));
        }

        // 4. Lossless faststart remux + upload to primary ostore (which auto-replicates to L3).
        self.update_job(job_id, JobState::Running, "remuxing faststart");
        let remux_res = run_ffmpeg_faststart(&raw_path, &out_path).await;
        let _ = fs::remove_file(&raw_path).await;
        if let Err(err) = remux_res {
            self.reclaim_worker_bt(bt_url, &hash).await;
            return Err(err);
        }

        self.update_job(job_id, JobState::Running, "uploading to ostore");
        let dest_key = format!("{}/{hash}.mp4", self.config.media_prefix);
        let upload_res = self
            .upload_file_to_ostore(ostore_url, &dest_key, &out_path)
            .await;
        let _ = fs::remove_file(&out_path).await;
        self.reclaim_worker_bt(bt_url, &hash).await;
        upload_res?;

        Ok(format!("archived to ostore:{dest_key}"))
    }

    async fn reclaim_worker_bt(&self, bt_url: &str, hash: &str) {
        let _ = self
            .client
            .delete(format!("{bt_url}/api/cache/{hash}"))
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await;
    }

    async fn pull_bt_stream_to_file(
        &self,
        job_id: &str,
        bt_url: &str,
        hash: &str,
        raw_path: &Path,
        expected_size: u64,
    ) -> Result<u64, MeshError> {
        let stall_timeout = std::time::Duration::from_secs(300);
        let Ok(send_res) = tokio::time::timeout(
            stall_timeout,
            self.client.get(format!("{bt_url}/stream/{hash}")).send(),
        )
        .await
        else {
            return Err(MeshError::Upstream(format!(
                "bt_archive stalled for 300s at 0/{expected_size} bytes on {hash}"
            )));
        };
        let stream_resp = send_res
            .map_err(|err| MeshError::Upstream(format!("xstream_bt stream failed: {err}")))?;
        if !stream_resp.status().is_success() {
            return Err(MeshError::Upstream(format!(
                "xstream_bt stream returned {}",
                stream_resp.status()
            )));
        }

        let mut raw_file = fs::File::create(raw_path)
            .await
            .map_err(|err| MeshError::Internal(format!("create raw_path failed: {err}")))?;
        let mut bytes_stream = stream_resp.bytes_stream();
        let mut downloaded: u64 = 0;
        let mut last_reported_pct: u64 = 0;
        loop {
            let Ok(next_item) = tokio::time::timeout(stall_timeout, bytes_stream.next()).await
            else {
                let _ = fs::remove_file(raw_path).await;
                return Err(MeshError::Upstream(format!(
                    "bt_archive stalled for 300s at {downloaded}/{expected_size} bytes on {hash}"
                )));
            };
            let Some(chunk_res) = next_item else {
                break;
            };
            let chunk = match chunk_res {
                Ok(c) => c,
                Err(err) => {
                    let _ = fs::remove_file(raw_path).await;
                    return Err(MeshError::Upstream(format!(
                        "bt_archive stream error: {err}"
                    )));
                }
            };
            if let Err(err) = raw_file.write_all(&chunk).await {
                let _ = fs::remove_file(raw_path).await;
                return Err(MeshError::Internal(format!("write raw_path failed: {err}")));
            }
            downloaded = downloaded.saturating_add(u64::try_from(chunk.len()).unwrap_or(0));
            if let Some(pct) = downloaded.saturating_mul(100).checked_div(expected_size) {
                if pct >= last_reported_pct.saturating_add(2) || pct == 100 {
                    last_reported_pct = pct;
                    self.update_job(job_id, JobState::Running, format!("downloading ({pct}%)"));
                }
            }
        }
        if let Err(err) = raw_file.flush().await {
            let _ = fs::remove_file(raw_path).await;
            return Err(MeshError::Internal(format!("flush raw_path failed: {err}")));
        }
        Ok(downloaded)
    }

    async fn run_faststart_ostore(
        &self,
        source_path: &str,
        dest_path: Option<&str>,
    ) -> Result<String, MeshError> {
        let ostore_url =
            self.config.ostore_url.as_deref().ok_or_else(|| {
                MeshError::Internal("OMESH_OSTORE_URL not configured".to_string())
            })?;
        let src_key = source_path.trim_start_matches('/');
        let dst_key = dest_path.unwrap_or(src_key).trim_start_matches('/');

        fs::create_dir_all(&self.config.work_dir)
            .await
            .map_err(|err| MeshError::Internal(format!("create work_dir failed: {err}")))?;
        let stamp = unix_now();
        let in_path = self.config.work_dir.join(format!("in-{stamp}.mp4"));
        let out_path = self.config.work_dir.join(format!("out-{stamp}.mp4"));

        let mut req = self.client.get(format!("{ostore_url}/api/files/{src_key}"));
        if let Some(tok) = &self.config.ostore_token {
            req = req.bearer_auth(tok);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| MeshError::Upstream(format!("ostore download failed: {err}")))?;
        if !resp.status().is_success() {
            return Err(MeshError::NotFound(format!(
                "ostore object {src_key} not found"
            )));
        }

        let mut file = fs::File::create(&in_path)
            .await
            .map_err(|err| MeshError::Internal(format!("create temp input failed: {err}")))?;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let data = chunk
                .map_err(|err| MeshError::Upstream(format!("ostore stream read failed: {err}")))?;
            file.write_all(&data)
                .await
                .map_err(|err| MeshError::Internal(format!("write temp input failed: {err}")))?;
        }
        file.flush()
            .await
            .map_err(|err| MeshError::Internal(format!("flush temp input failed: {err}")))?;
        drop(file);

        let remux_res = run_ffmpeg_faststart(&in_path, &out_path).await;
        let _ = fs::remove_file(&in_path).await;
        remux_res?;

        let up_res = self
            .upload_file_to_ostore(ostore_url, dst_key, &out_path)
            .await;
        let _ = fs::remove_file(&out_path).await;
        up_res?;

        Ok(format!("faststart uploaded to ostore:{dst_key}"))
    }

    async fn upload_file_to_ostore(
        &self,
        ostore_url: &str,
        dest_key: &str,
        file_path: &Path,
    ) -> Result<(), MeshError> {
        let file = fs::File::open(file_path)
            .await
            .map_err(|err| MeshError::Internal(format!("open remuxed file failed: {err}")))?;
        let meta = file
            .metadata()
            .await
            .map_err(|err| MeshError::Internal(format!("stat remuxed file failed: {err}")))?;
        let stream = ReaderStream::with_capacity(file, 65_536);
        let body = reqwest::Body::wrap_stream(stream);

        let mut req = self
            .client
            .put(format!("{ostore_url}/api/files/{dest_key}"))
            .header("content-length", meta.len())
            .header("content-type", "video/mp4")
            .body(body);
        if let Some(tok) = &self.config.ostore_token {
            req = req.bearer_auth(tok);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| MeshError::Upstream(format!("ostore upload failed: {err}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(MeshError::Upstream(format!(
                "ostore upload returned {status}: {text}"
            )));
        }
        Ok(())
    }
}

async fn run_ffmpeg_faststart(src: &PathBuf, dst: &PathBuf) -> Result<(), MeshError> {
    let output = Command::new("ffmpeg")
        .arg("-y")
        .arg("-hide_banner")
        .arg("-loglevel")
        .arg("error")
        .arg("-i")
        .arg(src)
        .arg("-c")
        .arg("copy")
        .arg("-movflags")
        .arg("+faststart")
        .arg(dst)
        .output()
        .await
        .map_err(|err| MeshError::Internal(format!("spawn ffmpeg failed: {err}")))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(MeshError::Internal(format!(
            "ffmpeg faststart failed: {}",
            stderr.trim()
        )));
    }
    Ok(())
}

fn validate_object_path(path: &str) -> Result<(), MeshError> {
    let trimmed = path.trim();
    if trimmed.is_empty()
        || trimmed.contains("..")
        || trimmed.contains('\0')
        || trimmed.contains('\\')
        || trimmed.starts_with('/')
    {
        return Err(MeshError::InvalidInput(format!("unsafe path: {trimmed}")));
    }
    Ok(())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
