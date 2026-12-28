use crate::jobs::{cleanup_tif, JobState, JobStore};
use std::{collections::HashMap, time::{Duration, Instant}};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

#[derive(Debug, Clone)]
pub struct AmiConfig {
    pub addr: String,
    pub username: String,
    pub secret: String,
}

/// Connect to Asterisk AMI and keep reconnecting on disconnect.
pub async fn run_ami_listener(cfg: AmiConfig, jobs: JobStore) {
    loop {
        if let Err(e) = connect_and_listen(&cfg, &jobs).await {
            eprintln!("AMI connection error ({}): {e}; retrying in 5s", cfg.addr);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn connect_and_listen(cfg: &AmiConfig, jobs: &JobStore) -> Result<(), String> {
    let stream = TcpStream::connect(&cfg.addr)
        .await
        .map_err(|e| format!("connect failed: {e}"))?;
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();

    // Read Asterisk greeting line (e.g. "Asterisk Call Manager/...")
    let _greeting = lines
        .next_line()
        .await
        .map_err(|e| format!("greeting read failed: {e}"))?;

    // Send Login action
    let login = format!(
        "Action: Login\r\nUsername: {}\r\nSecret: {}\r\nEvents: on\r\n\r\n",
        cfg.username, cfg.secret
    );
    writer
        .write_all(login.as_bytes())
        .await
        .map_err(|e| format!("login write failed: {e}"))?;

    println!("Connected to Asterisk AMI at {}", cfg.addr);

    // Map Asterisk Uniqueid / Channel -> DamFax job_id
    let mut channel_to_job: HashMap<String, String> = HashMap::new();
    let mut block: HashMap<String, String> = HashMap::new();

    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|e| format!("read failed: {e}"))?
    {
        if line.is_empty() {
            if !block.is_empty() {
                handle_ami_block(&block, &mut channel_to_job, jobs).await;
                block.clear();
            }
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            block.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    Err("AMI stream closed".into())
}

pub async fn handle_ami_block(
    block: &HashMap<String, String>,
    channel_to_job: &mut HashMap<String, String>,
    jobs: &JobStore,
) {
    let Some(event) = block.get("event").map(|s| s.as_str()) else {
        return;
    };

    match event {
        // Triggered when our .call file sets `Setvar: FAX_JOB_ID=<uuid>`
        "VarSet" => {
            if block.get("variable").map(|s| s.as_str()) == Some("FAX_JOB_ID") {
                if let Some(job_id) = block.get("value") {
                    if let Some(uid) = block.get("uniqueid") {
                        channel_to_job.insert(uid.clone(), job_id.clone());
                    }
                    if let Some(chan) = block.get("channel") {
                        channel_to_job.insert(chan.clone(), job_id.clone());
                    }
                    let mut map = jobs.write().await;
                    if let Some(job) = map.get_mut(job_id) {
                        if job.status == JobState::Queued {
                            job.status = JobState::Sending;
                            job.detail = "Dialing and negotiating fax...".into();
                            job.updated_at = Instant::now();
                        }
                    }
                }
            }
        }

        // Triggered by SendFAX() upon completion or failure
        "FAXStatus" | "SendFAXStatus" => {
            let job_id = lookup_job_id(block, channel_to_job);
            let Some(job_id) = job_id else {
                return;
            };

            let status_str = block
                .get("status")
                .or_else(|| block.get("faxstatus"))
                .map(|s| s.as_str())
                .unwrap_or("");
            let status_detail = block
                .get("statusstr")
                .or_else(|| block.get("faxstatusstring"))
                .or_else(|| block.get("faxerror"))
                .cloned()
                .unwrap_or_else(|| status_str.to_string());
            let pages = block
                .get("pages")
                .or_else(|| block.get("faxpages"))
                .or_else(|| block.get("pagestransferred"))
                .and_then(|s| s.parse::<u32>().ok());

            let succeeded = status_str.eq_ignore_ascii_case("SUCCESS");

            let tif_to_delete = {
                let mut map = jobs.write().await;
                if let Some(job) = map.get_mut(&job_id) {
                    job.status = if succeeded {
                        JobState::Success
                    } else {
                        JobState::Failed
                    };
                    job.pages = pages;
                    job.detail = if succeeded {
                        match pages {
                            Some(p) => format!("Delivered ({p} page{})", if p == 1 { "" } else { "s" }),
                            None => "Delivered".into(),
                        }
                    } else if status_detail.is_empty() {
                        "Fax transmission failed".into()
                    } else {
                        format!("Failed: {status_detail}")
                    };
                    job.updated_at = Instant::now();
                    Some(job.tif_path.clone())
                } else {
                    None
                }
            };

            if let Some(path) = tif_to_delete {
                cleanup_tif(&path);
            }
        }

        // Catch calls that fail before SendFAX finishes (busy, no answer, congestion, etc.)
        "Hangup" => {
            let job_id = lookup_job_id(block, channel_to_job);
            if let Some(uid) = block.get("uniqueid") {
                channel_to_job.remove(uid);
            }
            if let Some(chan) = block.get("channel") {
                channel_to_job.remove(chan);
            }

            let Some(job_id) = job_id else {
                return;
            };

            let cause_txt = block
                .get("cause-txt")
                .cloned()
                .unwrap_or_else(|| "Call ended".into());

            let tif_to_delete = {
                let mut map = jobs.write().await;
                if let Some(job) = map.get_mut(&job_id) {
                    if job.status == JobState::Queued || job.status == JobState::Sending {
                        job.status = JobState::Failed;
                        job.detail = format!("Failed before completion ({cause_txt})");
                        job.updated_at = Instant::now();
                        Some(job.tif_path.clone())
                    } else {
                        None
                    }
                } else {
                    None
                }
            };

            if let Some(path) = tif_to_delete {
                cleanup_tif(&path);
            }
        }

        _ => {}
    }
}

fn lookup_job_id(
    block: &HashMap<String, String>,
    channel_to_job: &HashMap<String, String>,
) -> Option<String> {
    block
        .get("uniqueid")
        .and_then(|uid| channel_to_job.get(uid))
        .or_else(|| {
            block
                .get("channel")
                .and_then(|chan| channel_to_job.get(chan))
        })
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::{new_job_store, FaxJob};
    use std::path::PathBuf;

    #[tokio::test]
    async fn tracks_varset_then_faxstatus_success() {
        let store = new_job_store();
        store.write().await.insert(
            "job-1".into(),
            FaxJob {
                id: "job-1".into(),
                status: JobState::Queued,
                detail: "Queued".into(),
                pages: None,
                tif_path: PathBuf::from("/tmp/nonexistent-damfax-test.tif"),
                updated_at: Instant::now(),
            },
        );

        let mut map = HashMap::new();

        let varset = HashMap::from([
            ("event".into(), "VarSet".into()),
            ("variable".into(), "FAX_JOB_ID".into()),
            ("value".into(), "job-1".into()),
            ("uniqueid".into(), "1700000.1".into()),
            ("channel".into(), "Local/9055551234@from-internal-0001;1".into()),
        ]);
        handle_ami_block(&varset, &mut map, &store).await;
        assert_eq!(store.read().await.get("job-1").unwrap().status, JobState::Sending);

        let fax_status = HashMap::from([
            ("event".into(), "FAXStatus".into()),
            ("uniqueid".into(), "1700000.1".into()),
            ("status".into(), "SUCCESS".into()),
            ("pages".into(), "3".into()),
        ]);
        handle_ami_block(&fax_status, &mut map, &store).await;

        let job = store.read().await.get("job-1").unwrap().clone();
        assert_eq!(job.status, JobState::Success);
        assert_eq!(job.pages, Some(3));
        assert_eq!(job.detail, "Delivered (3 pages)");
    }

    #[tokio::test]
    async fn hangup_marks_unfinished_job_failed() {
        let store = new_job_store();
        store.write().await.insert(
            "job-2".into(),
            FaxJob {
                id: "job-2".into(),
                status: JobState::Sending,
                detail: "Dialing".into(),
                pages: None,
                tif_path: PathBuf::from("/tmp/nonexistent-damfax-test2.tif"),
                updated_at: Instant::now(),
            },
        );

        let mut map = HashMap::from([("1700000.2".into(), "job-2".into())]);
        let hangup = HashMap::from([
            ("event".into(), "Hangup".into()),
            ("uniqueid".into(), "1700000.2".into()),
            ("cause-txt".into(), "User busy".into()),
        ]);
        handle_ami_block(&hangup, &mut map, &store).await;

        let job = store.read().await.get("job-2").unwrap().clone();
        assert_eq!(job.status, JobState::Failed);
        assert!(job.detail.contains("User busy"));
    }

    #[tokio::test]
    async fn faxstatus_failure_deletes_tif_and_hangup_does_not_overwrite() {
        let tif_path = std::env::temp_dir().join(format!("damfax-test-{}.tif", uuid::Uuid::new_v4()));
        std::fs::write(&tif_path, b"fake tiff").unwrap();
        assert!(tif_path.exists());

        let store = new_job_store();
        store.write().await.insert(
            "job-3".into(),
            FaxJob {
                id: "job-3".into(),
                status: JobState::Sending,
                detail: "Dialing".into(),
                pages: None,
                tif_path: tif_path.clone(),
                updated_at: Instant::now(),
            },
        );

        let mut map = HashMap::from([("1700000.3".into(), "job-3".into())]);
        let fax_fail = HashMap::from([
            ("event".into(), "SendFAXStatus".into()),
            ("uniqueid".into(), "1700000.3".into()),
            ("faxstatus".into(), "FAILED".into()),
            ("faxerror".into(), "NO_FAX_DETECTED".into()),
        ]);
        handle_ami_block(&fax_fail, &mut map, &store).await;

        assert!(!tif_path.exists(), "TIFF should be deleted immediately on completion");
        let job = store.read().await.get("job-3").unwrap().clone();
        assert_eq!(job.status, JobState::Failed);
        assert_eq!(job.detail, "Failed: NO_FAX_DETECTED");

        // Subsequent Hangup should not overwrite the FAXStatus error detail
        let hangup = HashMap::from([
            ("event".into(), "Hangup".into()),
            ("uniqueid".into(), "1700000.3".into()),
            ("cause-txt".into(), "Normal Clearing".into()),
        ]);
        handle_ami_block(&hangup, &mut map, &store).await;
        assert_eq!(
            store.read().await.get("job-3").unwrap().detail,
            "Failed: NO_FAX_DETECTED"
        );
    }
}
