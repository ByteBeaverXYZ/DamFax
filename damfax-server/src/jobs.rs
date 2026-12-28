use serde::Serialize;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Queued,
    Sending,
    Success,
    Failed,
}

#[derive(Debug, Clone, Serialize)]
pub struct FaxJob {
    pub id: String,
    pub status: JobState,
    pub detail: String,
    pub pages: Option<u32>,
    #[serde(skip)]
    pub tif_path: PathBuf,
    #[serde(skip)]
    pub updated_at: Instant,
}

pub type JobStore = Arc<RwLock<HashMap<String, FaxJob>>>;

pub fn new_job_store() -> JobStore {
    Arc::new(RwLock::new(HashMap::new()))
}

/// Remove a job's spooled TIFF file once the fax finishes.
pub fn cleanup_tif(path: &PathBuf) {
    if let Err(e) = std::fs::remove_file(path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            eprintln!("warning: failed to remove {}: {e}", path.display());
        }
    }
}

/// Periodically prune old in-memory job records (after 24h) and orphaned files in `spool_dir`.
pub async fn run_reaper(jobs: JobStore, spool_dir: PathBuf) {
    let max_age = Duration::from_secs(24 * 60 * 60);
    let mut interval = tokio::time::interval(Duration::from_secs(60 * 60));
    loop {
        interval.tick().await;

        // Prune old in-memory job entries
        {
            let mut map = jobs.write().await;
            map.retain(|_, job| job.updated_at.elapsed() < max_age);
        }

        // Remove any orphaned files older than 24h from the spool directory
        if let Ok(entries) = std::fs::read_dir(&spool_dir) {
            for entry in entries.flatten() {
                if let Ok(meta) = entry.metadata() {
                    if meta.is_file() {
                        if let Ok(modified) = meta.modified() {
                            if modified.elapsed().unwrap_or_default() > max_age {
                                let _ = std::fs::remove_file(entry.path());
                            }
                        }
                    }
                }
            }
        }
    }
}
