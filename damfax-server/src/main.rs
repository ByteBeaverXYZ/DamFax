mod ami;
mod jobs;
mod telemetry;

use ami::{run_ami_listener, AmiConfig};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        DefaultBodyLimit, Multipart, Path, Query, State,
    },
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use jobs::{
    cleanup_tif, now_iso8601, run_reaper, FaxJob, HistorySnapshot, JobManager, JobState, JobStore,
};
use serde::Deserialize;
use std::{env, fs, path::PathBuf, sync::Arc};
use tokio::process::Command;
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    api_token: String,
    caller_id: String,
    gs_bin: String,
    spool_dir: PathBuf,
    outgoing_dir: PathBuf,
    jobs: JobStore,
}

#[tokio::main]
async fn main() {
    let _telemetry = telemetry::init_telemetry("damfax-server");

    let bind_addr = env::var("DAMFAX_BIND").unwrap_or_else(|_| "127.0.0.1:8090".into());
    let api_token = env::var("DAMFAX_API_TOKEN").unwrap_or_default();
    if api_token.is_empty() {
        eprintln!("FATAL: DAMFAX_API_TOKEN must be set");
        std::process::exit(1);
    }

    let caller_id = env::var("DAMFAX_CALLER_ID")
        .unwrap_or_else(|_| "\"DamFax\" <5550100>".into());
    let spool_dir = PathBuf::from(
        env::var("DAMFAX_SPOOL_DIR").unwrap_or_else(|_| "/var/spool/asterisk/damfax".into()),
    );
    let outgoing_dir = PathBuf::from(
        env::var("DAMFAX_OUTGOING_DIR").unwrap_or_else(|_| "/var/spool/asterisk/outgoing".into()),
    );
    let max_upload_mb: usize = env::var("DAMFAX_MAX_UPLOAD_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(25);
    let history_file = PathBuf::from(
        env::var("DAMFAX_HISTORY_FILE").unwrap_or_else(|_| "/var/lib/damfax/history.json".into()),
    );

    let jobs = JobManager::new(Some(history_file));

    // Start 24h PHI cleanup reaper
    tokio::spawn(run_reaper(spool_dir.clone()));

    // Start Asterisk AMI listener if credentials are configured
    if let (Ok(username), Ok(secret)) = (
        env::var("DAMFAX_AMI_USER"),
        env::var("DAMFAX_AMI_SECRET"),
    ) {
        if !username.is_empty() && !secret.is_empty() {
            let ami_cfg = AmiConfig {
                addr: env::var("DAMFAX_AMI_ADDR").unwrap_or_else(|_| "127.0.0.1:5038".into()),
                username,
                secret,
            };
            tokio::spawn(run_ami_listener(ami_cfg, jobs.clone()));
        }
    } else {
        eprintln!("warning: DAMFAX_AMI_USER / DAMFAX_AMI_SECRET not set; live delivery status disabled");
    }

    let state = Arc::new(AppState {
        api_token,
        caller_id,
        gs_bin: env::var("DAMFAX_GS_BIN").unwrap_or_else(|_| "gs".into()),
        spool_dir,
        outgoing_dir,
        jobs,
    });

    let app = build_router(state, max_upload_mb);

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("failed to bind");
    tracing::info!(bind = %bind_addr, "damfax-server listening");
    axum::serve(listener, app).await.unwrap();
}

fn build_router(state: Arc<AppState>, max_upload_mb: usize) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/fax", post(send_fax))
        .route("/faxes", get(list_faxes))
        .route("/fax/{id}", get(get_fax_status))
        .route("/fax/{id}/cancel", post(cancel_fax))
        .route("/ws", get(ws_handler))
        .layer(DefaultBodyLimit::max(max_upload_mb * 1024 * 1024))
        .with_state(state)
}

fn check_auth(headers: &HeaderMap, expected_token: &str) -> Result<(), (StatusCode, String)> {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if auth != format!("Bearer {expected_token}") {
        return Err((StatusCode::UNAUTHORIZED, "Invalid API token".into()));
    }
    Ok(())
}

fn sanitize_fax_number(raw: &str) -> Result<String, (StatusCode, String)> {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() == 10 || digits.len() == 11 {
        Ok(digits)
    } else {
        Err((
            StatusCode::BAD_REQUEST,
            "Invalid fax number (expected 10 or 11 digits)".into(),
        ))
    }
}

fn build_call_file(digits: &str, caller_id: &str, job_id: &str, tif_path: &std::path::Path) -> String {
    format!(
        "Channel: Local/{digits}@from-internal\n\
         CallerID: {caller_id}\n\
         MaxRetries: 2\n\
         RetryTime: 60\n\
         WaitTime: 45\n\
         Setvar: FAX_JOB_ID={job_id}\n\
         Application: SendFAX\n\
         Data: {},d\n",
        tif_path.display()
    )
}

#[tracing::instrument(skip(state, headers, multipart))]
async fn send_fax(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Result<Json<FaxJob>, (StatusCode, String)> {
    check_auth(&headers, &state.api_token)?;

    let mut raw_number = String::new();
    let mut pdf_bytes: Option<Vec<u8>> = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?
    {
        match field.name() {
            Some("number") => {
                raw_number = field
                    .text()
                    .await
                    .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
            }
            Some("file") => {
                pdf_bytes = Some(
                    field
                        .bytes()
                        .await
                        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?
                        .to_vec(),
                );
            }
            _ => {}
        }
    }

    let digits = sanitize_fax_number(&raw_number)?;
    let pdf = pdf_bytes.ok_or((StatusCode::BAD_REQUEST, "Missing PDF file".into()))?;
    if !pdf.starts_with(b"%PDF") {
        return Err((
            StatusCode::BAD_REQUEST,
            "Uploaded file does not appear to be a PDF".into(),
        ));
    }

    let job_id = Uuid::new_v4().to_string();
    fs::create_dir_all(&state.spool_dir)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let pdf_path = state.spool_dir.join(format!("{job_id}.pdf"));
    let tif_path = state.spool_dir.join(format!("{job_id}.tif"));
    fs::write(&pdf_path, &pdf)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let gs_result = Command::new(&state.gs_bin)
        .args([
            "-q",
            "-dNOPAUSE",
            "-dBATCH",
            "-sDEVICE=tiffg4",
            "-r204x196",
            "-dFIXEDMEDIA",
            "-sPAPERSIZE=letter",
            &format!("-sOutputFile={}", tif_path.display()),
            pdf_path.to_str().unwrap_or_default(),
        ])
        .output()
        .await;

    // PHI hygiene: delete the uploaded PDF immediately regardless of gs outcome
    let _ = fs::remove_file(&pdf_path);

    let gs = gs_result.map_err(|e| {
        let _ = fs::remove_file(&tif_path);
        (StatusCode::INTERNAL_SERVER_ERROR, format!("gs failed: {e}"))
    })?;

    if !gs.status.success() {
        let _ = fs::remove_file(&tif_path);
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "Ghostscript error: {}",
                String::from_utf8_lossy(&gs.stderr)
            ),
        ));
    }

    let job = FaxJob {
        id: job_id.clone(),
        number: digits.clone(),
        created_at: now_iso8601(),
        status: JobState::Queued,
        detail: format!("Queued fax to {digits}"),
        pages: None,
        tif_path: tif_path.clone(),
    };

    // Register job before moving .call file so AMI events can find it immediately
    state.jobs.insert(job.clone()).await;

    let call_content = build_call_file(&digits, &state.caller_id, &job_id, &tif_path);
    let tmp_call = state.spool_dir.join(format!("{job_id}.call"));
    let out_call = state.outgoing_dir.join(format!("{job_id}.call"));

    if let Err(e) = fs::write(&tmp_call, call_content).and_then(|_| fs::rename(&tmp_call, &out_call))
    {
        let _ = fs::remove_file(&tmp_call);
        let _ = fs::remove_file(&tif_path);
        state.jobs.remove(&job_id).await;
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to queue Asterisk call file: {e}"),
        ));
    }

    tracing::info!(job_id = %job_id, "fax queued");
    Ok(Json(job))
}

async fn list_faxes(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<HistorySnapshot>, (StatusCode, String)> {
    check_auth(&headers, &state.api_token)?;
    Ok(Json(state.jobs.snapshot().await))
}

async fn get_fax_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<FaxJob>, (StatusCode, String)> {
    check_auth(&headers, &state.api_token)?;

    match state.jobs.get(&id).await {
        Some(job) => Ok(Json(job)),
        None => Err((StatusCode::NOT_FOUND, "Fax job not found".into())),
    }
}

#[tracing::instrument(skip(state, headers))]
async fn cancel_fax(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<FaxJob>, (StatusCode, String)> {
    check_auth(&headers, &state.api_token)?;

    let Some(existing) = state.jobs.get(&id).await else {
        return Err((StatusCode::NOT_FOUND, "Fax job not found".into()));
    };

    if existing.status != JobState::Queued {
        return Err((
            StatusCode::CONFLICT,
            format!("Cannot cancel fax in '{}' state", match existing.status {
                JobState::Sending => "sending",
                JobState::Success => "success",
                JobState::Failed => "failed",
                JobState::Cancelled => "cancelled",
                JobState::Queued => "queued",
            }),
        ));
    }

    // Remove the queued .call file and spooled TIFF
    let out_call = state.outgoing_dir.join(format!("{id}.call"));
    let _ = fs::remove_file(&out_call);
    cleanup_tif(&existing.tif_path);

    let updated = state
        .jobs
        .update(&id, |job| {
            job.status = JobState::Cancelled;
            job.detail = "Cancelled by user".into();
            true
        })
        .await
        .ok_or((StatusCode::NOT_FOUND, "Fax job not found".into()))?;

    tracing::info!(job_id = %id, "queued fax cancelled");
    Ok(Json(updated))
}

#[derive(Deserialize)]
struct WsQuery {
    token: Option<String>,
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<WsQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let header_ok = check_auth(&headers, &state.api_token).is_ok();
    let query_ok = query
        .token
        .as_deref()
        .map(|t| t == state.api_token)
        .unwrap_or(false);

    if !header_ok && !query_ok {
        return Err((StatusCode::UNAUTHORIZED, "Invalid API token".into()));
    }

    Ok(ws.on_upgrade(move |socket| handle_ws(socket, state)))
}

async fn handle_ws(mut socket: WebSocket, state: Arc<AppState>) {
    let mut rx = state.jobs.subscribe();

    // Send initial snapshot immediately upon connect
    let initial = state.jobs.snapshot().await;
    if let Ok(json) = serde_json::to_string(&initial) {
        if socket.send(Message::Text(json.into())).await.is_err() {
            return;
        }
    }

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(json) => {
                        if socket.send(Message::Text(json.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let snap = state.jobs.snapshot().await;
                        if let Ok(json) = serde_json::to_string(&snap) {
                            if socket.send(Message::Text(json.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(p))) => {
                        let _ = socket.send(Message::Pong(p)).await;
                    }
                    _ => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn test_state() -> Arc<AppState> {
        Arc::new(AppState {
            api_token: "test-secret-token".into(),
            caller_id: "\"DamFax Office\" <5550100>".into(),
            gs_bin: "gs".into(),
            spool_dir: std::env::temp_dir().join("damfax-test-spool"),
            outgoing_dir: std::env::temp_dir().join("damfax-test-outgoing"),
            jobs: JobManager::new(None),
        })
    }

    fn multipart_body(boundary: &str, number: Option<&str>, file: Option<(&str, &[u8])>) -> Vec<u8> {
        let mut body = Vec::new();
        if let Some(num) = number {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"number\"\r\n\r\n{num}\r\n"
                )
                .as_bytes(),
            );
        }
        if let Some((filename, bytes)) = file {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: application/pdf\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(bytes);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        body
    }

    #[test]
    fn sanitizes_10_and_11_digit_numbers() {
        assert_eq!(sanitize_fax_number("(905) 555-1234").unwrap(), "9055551234");
        assert_eq!(sanitize_fax_number("1-905-555-1234").unwrap(), "19055551234");
        assert!(sanitize_fax_number("555-1234").is_err());
        assert!(sanitize_fax_number("123456789012").is_err());
    }

    #[test]
    fn builds_call_file_with_job_id_var() {
        let content = build_call_file(
            "9055551234",
            "\"DamFax Office\" <5550100>",
            "abc-123",
            &PathBuf::from("/var/spool/asterisk/damfax/abc-123.tif"),
        );
        assert!(content.contains("Channel: Local/9055551234@from-internal"));
        assert!(content.contains("Setvar: FAX_JOB_ID=abc-123"));
        assert!(content.contains("Application: SendFAX"));
        assert!(content.contains("Data: /var/spool/asterisk/damfax/abc-123.tif,d"));
    }

    #[tokio::test]
    async fn health_endpoint_is_public() {
        let app = build_router(test_state(), 25);
        let resp = app
            .oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"ok");
    }

    #[tokio::test]
    async fn status_endpoint_requires_valid_bearer_token() {
        let app = build_router(test_state(), 25);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/fax/some-id")
                    .header("authorization", "Bearer wrong-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn status_endpoint_returns_404_for_unknown_job() {
        let app = build_router(test_state(), 25);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/fax/does-not-exist")
                    .header("authorization", "Bearer test-secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn status_endpoint_returns_existing_job_json() {
        let state = test_state();
        state
            .jobs
            .insert(FaxJob {
                id: "job-42".into(),
                number: "9055551234".into(),
                created_at: now_iso8601(),
                status: JobState::Success,
                detail: "Delivered (2 pages)".into(),
                pages: Some(2),
                tif_path: PathBuf::from("/tmp/job-42.tif"),
            })
            .await;

        let app = build_router(state, 25);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/fax/job-42")
                    .header("authorization", "Bearer test-secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["id"], "job-42");
        assert_eq!(json["status"], "success");
        assert_eq!(json["pages"], 2);
        assert_eq!(json["detail"], "Delivered (2 pages)");
    }

    #[tokio::test]
    async fn cancel_queued_fax_removes_call_and_tif_and_rejects_sending() {
        let state = test_state();
        let _ = fs::create_dir_all(&state.outgoing_dir);
        let call_path = state.outgoing_dir.join("job-cancel.call");
        let tif_path = std::env::temp_dir().join("damfax-cancel-test.tif");
        fs::write(&call_path, b"call").unwrap();
        fs::write(&tif_path, b"tif").unwrap();

        state
            .jobs
            .insert(FaxJob {
                id: "job-cancel".into(),
                number: "9055551234".into(),
                created_at: now_iso8601(),
                status: JobState::Queued,
                detail: "Queued".into(),
                pages: None,
                tif_path: tif_path.clone(),
            })
            .await;

        let app = build_router(state.clone(), 25);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/fax/job-cancel/cancel")
                    .header("authorization", "Bearer test-secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(!call_path.exists());
        assert!(!tif_path.exists());
        assert_eq!(
            state.jobs.get("job-cancel").await.unwrap().status,
            JobState::Cancelled
        );

        // Second cancel returns 409 Conflict
        let app = build_router(state, 25);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/fax/job-cancel/cancel")
                    .header("authorization", "Bearer test-secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn history_persists_to_json_file_and_reloads() {
        let history_path =
            std::env::temp_dir().join(format!("damfax-history-{}.json", Uuid::new_v4()));
        {
            let mgr = JobManager::new(Some(history_path.clone()));
            mgr.insert(FaxJob {
                id: "job-persist".into(),
                number: "9055559999".into(),
                created_at: now_iso8601(),
                status: JobState::Success,
                detail: "Delivered (1 page)".into(),
                pages: Some(1),
                tif_path: PathBuf::new(),
            })
            .await;
        }
        let reloaded = JobManager::new(Some(history_path.clone()));
        let snap = reloaded.snapshot().await;
        assert_eq!(snap.jobs.len(), 1);
        assert_eq!(snap.jobs[0].id, "job-persist");
        assert_eq!(snap.jobs[0].number, "9055559999");
        let _ = fs::remove_file(&history_path);
    }

    #[tokio::test]
    async fn send_fax_rejects_invalid_number_and_non_pdf() {
        let boundary = "----damfaxboundary";

        // Invalid number
        let app = build_router(test_state(), 25);
        let body = multipart_body(boundary, Some("123"), Some(("doc.pdf", b"%PDF-1.4 test")));
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/fax")
                    .header("authorization", "Bearer test-secret-token")
                    .header("content-type", format!("multipart/form-data; boundary={boundary}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Non-PDF payload
        let app = build_router(test_state(), 25);
        let body = multipart_body(boundary, Some("9055551234"), Some(("doc.txt", b"not a pdf")));
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/fax")
                    .header("authorization", "Bearer test-secret-token")
                    .header("content-type", format!("multipart/form-data; boundary={boundary}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn mocked_send_fax_pipeline_converts_deletes_pdf_and_writes_call_file() {
        let base = std::env::temp_dir().join(format!("damfax-mock-pipe-{}", Uuid::new_v4()));
        let spool = base.join("spool");
        let outgoing = base.join("outgoing");
        let history = base.join("history.json");
        fs::create_dir_all(&spool).unwrap();
        fs::create_dir_all(&outgoing).unwrap();

        // Create a tiny mock `gs` script that parses -sOutputFile=... and writes a fake TIFF
        let mock_gs = base.join("mock_gs.sh");
        fs::write(
            &mock_gs,
            "#!/bin/sh\n\
             for arg in \"$@\"; do\n\
               case \"$arg\" in\n\
                 -sOutputFile=*) out=\"${arg#-sOutputFile=}\" ;;\n\
               esac\n\
             done\n\
             printf 'II*\\0' > \"$out\"\n\
             exit 0\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&mock_gs, fs::Permissions::from_mode(0o755)).unwrap();
        }

        let state = Arc::new(AppState {
            api_token: "test-secret-token".into(),
            caller_id: "\"DamFax Office\" <5550100>".into(),
            gs_bin: mock_gs.to_string_lossy().to_string(),
            spool_dir: spool.clone(),
            outgoing_dir: outgoing.clone(),
            jobs: JobManager::new(Some(history.clone())),
        });

        let boundary = "----damfaxmock";
        let body = multipart_body(
            boundary,
            Some("(905) 555-1234"),
            Some(("referral.pdf", b"%PDF-1.7 fake pdf content")),
        );

        let app = build_router(state.clone(), 25);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/fax")
                    .header("authorization", "Bearer test-secret-token")
                    .header("content-type", format!("multipart/form-data; boundary={boundary}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let job: FaxJob = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(job.status, JobState::Queued);
        assert_eq!(job.number, "9055551234");

        // PDF must be deleted immediately; TIFF and .call file must exist
        assert!(!spool.join(format!("{}.pdf", job.id)).exists());
        assert!(spool.join(format!("{}.tif", job.id)).exists());
        let call_file = fs::read_to_string(outgoing.join(format!("{}.call", job.id))).unwrap();
        assert!(call_file.contains(&format!("Setvar: FAX_JOB_ID={}", job.id)));
        assert!(history.exists());

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn mocked_ami_and_live_websocket_end_to_end() {
        use futures_util::StreamExt;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        // 1. Start a mock Asterisk AMI TCP server
        let ami_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ami_addr = ami_listener.local_addr().unwrap();

        let (ami_trigger_tx, mut ami_trigger_rx) = tokio::sync::mpsc::channel::<String>(4);
        tokio::spawn(async move {
            let (stream, _) = ami_listener.accept().await.unwrap();
            let (reader, mut writer) = stream.into_split();
            writer
                .write_all(b"Asterisk Call Manager/6.0.0\r\n")
                .await
                .unwrap();

            // Consume Login block
            let mut lines = BufReader::new(reader).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.is_empty() {
                    break;
                }
            }
            writer
                .write_all(b"Response: Success\r\nMessage: Authentication accepted\r\n\r\n")
                .await
                .unwrap();

            // Wait for job_id trigger from the test, then emit VarSet -> FAXStatus
            if let Some(job_id) = ami_trigger_rx.recv().await {
                let varset = format!(
                    "Event: VarSet\r\nVariable: FAX_JOB_ID\r\nValue: {job_id}\r\nUniqueid: 1700.99\r\nChannel: Local/9055551234@from-internal-01;1\r\n\r\n"
                );
                writer.write_all(varset.as_bytes()).await.unwrap();

                tokio::time::sleep(std::time::Duration::from_millis(50)).await;

                let fax_ok = "Event: FAXStatus\r\nUniqueid: 1700.99\r\nStatus: SUCCESS\r\nPages: 4\r\n\r\n";
                writer.write_all(fax_ok.as_bytes()).await.unwrap();
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        });

        // 2. Start real Axum HTTP + WS server and AMI listener
        let state = test_state();
        let ami_cfg = AmiConfig {
            addr: ami_addr.to_string(),
            username: "damfax".into(),
            secret: "ami-secret".into(),
        };
        tokio::spawn(run_ami_listener(ami_cfg, state.jobs.clone()));

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let app = build_router(state.clone(), 25);
        tokio::spawn(async move {
            axum::serve(http_listener, app).await.unwrap();
        });

        // 3. Connect real WebSocket client
        let ws_url = format!("ws://{http_addr}/ws?token=test-secret-token");
        let (mut ws_stream, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();

        // Initial empty snapshot
        let msg = ws_stream.next().await.unwrap().unwrap();
        let snap: HistorySnapshot = serde_json::from_str(msg.to_text().unwrap()).unwrap();
        assert_eq!(snap.pending_count, 0);

        // 4. Insert a queued job with a real temp .tif file
        let tif_path = std::env::temp_dir().join(format!("damfax-e2e-{}.tif", Uuid::new_v4()));
        fs::write(&tif_path, b"fake tiff").unwrap();
        state
            .jobs
            .insert(FaxJob {
                id: "e2e-job-1".into(),
                number: "9055551234".into(),
                created_at: now_iso8601(),
                status: JobState::Queued,
                detail: "Queued fax to 9055551234".into(),
                pages: None,
                tif_path: tif_path.clone(),
            })
            .await;

        let msg = ws_stream.next().await.unwrap().unwrap();
        let snap: HistorySnapshot = serde_json::from_str(msg.to_text().unwrap()).unwrap();
        assert_eq!(snap.pending_count, 1);
        assert_eq!(snap.jobs[0].status, JobState::Queued);

        // 5. Trigger mock AMI VarSet + FAXStatus and verify live WS updates
        ami_trigger_tx.send("e2e-job-1".into()).await.unwrap();

        let msg = ws_stream.next().await.unwrap().unwrap();
        let snap: HistorySnapshot = serde_json::from_str(msg.to_text().unwrap()).unwrap();
        assert_eq!(snap.jobs[0].status, JobState::Sending);

        let msg = ws_stream.next().await.unwrap().unwrap();
        let snap: HistorySnapshot = serde_json::from_str(msg.to_text().unwrap()).unwrap();
        assert_eq!(snap.jobs[0].status, JobState::Success);
        assert_eq!(snap.jobs[0].pages, Some(4));
        assert_eq!(snap.pending_count, 0);
        assert!(!tif_path.exists(), "TIFF should be deleted after AMI completion");
    }

    mod prop_tests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn prop_sanitize_accepts_10_or_11_digits_with_arbitrary_separators(
                digits in "[0-9]{10,11}",
                sep in "[- ()+.a-zA-Z]{0,3}",
            ) {
                let formatted = format!("{sep}{}{sep}{}{sep}", &digits[..3], &digits[3..]);
                let result = sanitize_fax_number(&formatted);
                prop_assert_eq!(result.unwrap(), digits);
            }

            #[test]
            fn prop_sanitize_rejects_wrong_digit_counts(
                digits in prop_oneof!["[0-9]{0,9}", "[0-9]{12,20}"]
            ) {
                prop_assert!(sanitize_fax_number(&digits).is_err());
            }

            #[test]
            fn prop_call_file_always_contains_required_directives(
                digits in "[0-9]{10,11}",
                caller_id in "[A-Za-z0-9 <>\"]{1,30}",
                job_id in "[a-z0-9-]{4,36}",
            ) {
                let tif = PathBuf::from(format!("/var/spool/asterisk/damfax/{job_id}.tif"));
                let content = build_call_file(&digits, &caller_id, &job_id, &tif);
                let expected_chan = format!("Channel: Local/{digits}@from-internal");
                let expected_cid = format!("CallerID: {caller_id}");
                let expected_var = format!("Setvar: FAX_JOB_ID={job_id}");
                let expected_data = format!("Data: {},d", tif.display());
                prop_assert!(content.contains(&expected_chan));
                prop_assert!(content.contains(&expected_cid));
                prop_assert!(content.contains(&expected_var));
                prop_assert!(content.contains("Application: SendFAX"));
                prop_assert!(content.contains(&expected_data));
            }
        }
    }
}
