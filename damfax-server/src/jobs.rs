use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{broadcast, RwLock};

pub const DEFAULT_MAX_HISTORY: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Queued,
    Sending,
    Success,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn is_active(self) -> bool {
        matches!(self, JobState::Queued | JobState::Sending)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaxJob {
    pub id: String,
    #[serde(default)]
    pub number: String,
    #[serde(default)]
    pub created_at: String,
    pub status: JobState,
    pub detail: String,
    pub pages: Option<u32>,
    #[serde(skip)]
    pub tif_path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistorySnapshot {
    pub jobs: Vec<FaxJob>,
    pub pending_count: usize,
}

pub struct JobManager {
    jobs: RwLock<HashMap<String, FaxJob>>,
    history_path: Option<PathBuf>,
    max_history: usize,
    tx: broadcast::Sender<String>,
}

pub type JobStore = Arc<JobManager>;

impl JobManager {
    pub fn new(history_path: Option<PathBuf>) -> JobStore {
        let mut initial = HashMap::new();
        if let Some(ref path) = history_path {
            if let Ok(raw) = fs::read_to_string(path) {
                if let Ok(list) = serde_json::from_str::<Vec<FaxJob>>(&raw) {
                    for job in list {
                        initial.insert(job.id.clone(), job);
                    }
                }
            }
        }
        let (tx, _) = broadcast::channel(64);
        Arc::new(Self {
            jobs: RwLock::new(initial),
            history_path,
            max_history: DEFAULT_MAX_HISTORY,
            tx,
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<String> {
        self.tx.subscribe()
    }

    pub async fn get(&self, id: &str) -> Option<FaxJob> {
        self.jobs.read().await.get(id).cloned()
    }

    pub async fn snapshot(&self) -> HistorySnapshot {
        let map = self.jobs.read().await;
        build_snapshot(&map)
    }

    pub async fn insert(&self, job: FaxJob) {
        let snapshot = {
            let mut map = self.jobs.write().await;
            map.insert(job.id.clone(), job);
            trim_history(&mut map, self.max_history);
            build_snapshot(&map)
        };
        self.persist_and_broadcast(&snapshot);
    }

    pub async fn remove(&self, id: &str) {
        let snapshot = {
            let mut map = self.jobs.write().await;
            map.remove(id);
            build_snapshot(&map)
        };
        self.persist_and_broadcast(&snapshot);
    }

    /// Mutate a job in place. If `f` returns `true`, persist history and broadcast update.
    pub async fn update<F>(&self, id: &str, f: F) -> Option<FaxJob>
    where
        F: FnOnce(&mut FaxJob) -> bool,
    {
        let (updated_job, snapshot) = {
            let mut map = self.jobs.write().await;
            let job = map.get_mut(id)?;
            let changed = f(job);
            let cloned = job.clone();
            if !changed {
                return Some(cloned);
            }
            (cloned, build_snapshot(&map))
        };
        self.persist_and_broadcast(&snapshot);
        Some(updated_job)
    }

    fn persist_and_broadcast(&self, snapshot: &HistorySnapshot) {
        if let Some(ref path) = self.history_path {
            if let Some(parent) = path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            if let Ok(json) = serde_json::to_string_pretty(&snapshot.jobs) {
                let tmp = path.with_extension("json.tmp");
                if fs::write(&tmp, &json).is_ok() {
                    let _ = fs::rename(&tmp, path);
                }
            }
        }
        if let Ok(msg) = serde_json::to_string(snapshot) {
            let _ = self.tx.send(msg);
        }
    }
}

pub fn now_iso8601() -> String {
    Utc::now().to_rfc3339()
}

fn build_snapshot(map: &HashMap<String, FaxJob>) -> HistorySnapshot {
    let mut jobs: Vec<FaxJob> = map.values().cloned().collect();
    jobs.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    let pending_count = jobs.iter().filter(|j| j.status.is_active()).count();
    HistorySnapshot {
        jobs,
        pending_count,
    }
}

fn trim_history(map: &mut HashMap<String, FaxJob>, max_history: usize) {
    if map.len() <= max_history {
        return;
    }
    let mut completed: Vec<(String, String)> = map
        .values()
        .filter(|j| !j.status.is_active())
        .map(|j| (j.id.clone(), j.created_at.clone()))
        .collect();
    completed.sort_by(|a, b| a.1.cmp(&b.1)); // oldest first
    let to_remove = map.len().saturating_sub(max_history);
    for (id, _) in completed.into_iter().take(to_remove) {
        map.remove(&id);
    }
}

/// Remove a job's spooled TIFF file once the fax finishes or is cancelled.
pub fn cleanup_tif(path: &PathBuf) {
    if let Err(e) = std::fs::remove_file(path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            eprintln!("warning: failed to remove {}: {e}", path.display());
        }
    }
}

/// Periodically remove orphaned files older than 24h from `spool_dir`.
pub async fn run_reaper(spool_dir: PathBuf) {
    let max_age = Duration::from_secs(24 * 60 * 60);
    let mut interval = tokio::time::interval(Duration::from_secs(60 * 60));
    loop {
        interval.tick().await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn arb_state() -> impl Strategy<Value = JobState> {
        prop_oneof![
            Just(JobState::Queued),
            Just(JobState::Sending),
            Just(JobState::Success),
            Just(JobState::Failed),
            Just(JobState::Cancelled),
        ]
    }

    proptest! {
        #[test]
        fn prop_trim_history_never_drops_active_jobs_and_respects_cap(
            states in prop::collection::vec(arb_state(), 0..60),
            max_history in 1usize..25,
        ) {
            let mut map = HashMap::new();
            let mut active_ids = Vec::new();
            for (idx, state) in states.into_iter().enumerate() {
                let id = format!("job-{idx:03}");
                if state.is_active() {
                    active_ids.push(id.clone());
                }
                map.insert(
                    id.clone(),
                    FaxJob {
                        id,
                        number: "9055551234".into(),
                        created_at: format!("2026-12-28T00:{:02}:{:02}Z", idx / 60, idx % 60),
                        status: state,
                        detail: "test".into(),
                        pages: None,
                        tif_path: PathBuf::new(),
                    },
                );
            }

            trim_history(&mut map, max_history);

            // Every active job must survive trimming
            for id in &active_ids {
                prop_assert!(map.contains_key(id));
            }
            // Total size must be <= max(max_history, active_count)
            prop_assert!(map.len() <= max_history.max(active_ids.len()));
        }
    }
}
