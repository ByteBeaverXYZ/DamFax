mod ami;
mod jobs;

use ami::{run_ami_listener, AmiConfig};
use axum::{
    extract::{DefaultBodyLimit, Multipart, Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use jobs::{new_job_store, run_reaper, FaxJob, JobState, JobStore};
use std::{env, fs, path::PathBuf, sync::Arc, time::Instant};
use tokio::process::Command;
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    api_token: String,
    caller_id: String,
    spool_dir: PathBuf,
    outgoing_dir: PathBuf,
    jobs: JobStore,
}

#[tokio::main]
async fn main() {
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

    let jobs = new_job_store();

    // Start 24h PHI cleanup reaper
    tokio::spawn(run_reaper(jobs.clone(), spool_dir.clone()));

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
        spool_dir,
        outgoing_dir,
        jobs,
    });

    let app = build_router(state, max_upload_mb);

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("failed to bind");
    println!("damfax-server listening on http://{bind_addr}");
    axum::serve(listener, app).await.unwrap();
}

fn build_router(state: Arc<AppState>, max_upload_mb: usize) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/fax", post(send_fax))
        .route("/fax/{id}", get(get_fax_status))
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

fn build_call_file(digits: &str, caller_id: &str, job_id: &str, tif_path: &PathBuf) -> String {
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

    let gs_result = Command::new("gs")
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
        status: JobState::Queued,
        detail: format!("Queued fax to {digits}"),
        pages: None,
        tif_path: tif_path.clone(),
        updated_at: Instant::now(),
    };

    // Register job before moving .call file so AMI events can find it immediately
    state
        .jobs
        .write()
        .await
        .insert(job_id.clone(), job.clone());

    let call_content = build_call_file(&digits, &state.caller_id, &job_id, &tif_path);
    let tmp_call = state.spool_dir.join(format!("{job_id}.call"));
    let out_call = state.outgoing_dir.join(format!("{job_id}.call"));

    if let Err(e) = fs::write(&tmp_call, call_content).and_then(|_| fs::rename(&tmp_call, &out_call))
    {
        let _ = fs::remove_file(&tmp_call);
        let _ = fs::remove_file(&tif_path);
        state.jobs.write().await.remove(&job_id);
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to queue Asterisk call file: {e}"),
        ));
    }

    Ok(Json(job))
}

async fn get_fax_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<FaxJob>, (StatusCode, String)> {
    check_auth(&headers, &state.api_token)?;

    let jobs = state.jobs.read().await;
    match jobs.get(&id) {
        Some(job) => Ok(Json(job.clone())),
        None => Err((StatusCode::NOT_FOUND, "Fax job not found".into())),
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
            spool_dir: std::env::temp_dir().join("damfax-test-spool"),
            outgoing_dir: std::env::temp_dir().join("damfax-test-outgoing"),
            jobs: new_job_store(),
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
        state.jobs.write().await.insert(
            "job-42".into(),
            FaxJob {
                id: "job-42".into(),
                status: JobState::Success,
                detail: "Delivered (2 pages)".into(),
                pages: Some(2),
                tif_path: PathBuf::from("/tmp/job-42.tif"),
                updated_at: Instant::now(),
            },
        );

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
}
