#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;
mod telemetry;

use chrono::{DateTime, Local};
use config::ClientConfig;
use eframe::egui;
use serde::Deserialize;
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver},
        Arc,
    },
    thread,
    time::Duration,
};
use tungstenite::{client::IntoClientRequest, Message};

#[derive(Debug, Clone, Deserialize)]
struct FaxJob {
    id: String,
    #[serde(default)]
    number: String,
    #[serde(default)]
    created_at: String,
    status: String,
    detail: String,
    #[allow(dead_code)]
    pages: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
struct HistorySnapshot {
    jobs: Vec<FaxJob>,
    pending_count: usize,
}

enum WorkerEvent {
    UploadDone(Result<FaxJob, String>),
    ConnectionTest(Result<String, String>),
    CancelDone(Result<String, String>),
}

enum WsEvent {
    Connected,
    Disconnected,
    Snapshot(HistorySnapshot),
}

struct DamFaxApp {
    config: Option<ClientConfig>,
    config_path: Option<PathBuf>,
    show_settings: bool,
    settings_server_url: String,
    settings_api_token: String,
    show_token: bool,
    testing_connection: bool,
    fax_number: String,
    pdf_path: Option<PathBuf>,
    status: String,
    status_is_error: bool,
    sending: bool,
    rx: Option<Receiver<WorkerEvent>>,
    ws_rx: Option<Receiver<WsEvent>>,
    ws_stop: Option<Arc<AtomicBool>>,
    ws_connected: bool,
    history: Vec<FaxJob>,
    pending_count: usize,
}

impl DamFaxApp {
    fn new(ctx: egui::Context) -> Self {
        match ClientConfig::load() {
            Ok((cfg, path)) => {
                let mut app = Self {
                    settings_server_url: cfg.server_url.clone(),
                    settings_api_token: cfg.api_token.clone(),
                    config: Some(cfg.clone()),
                    config_path: Some(path),
                    show_settings: false,
                    show_token: false,
                    testing_connection: false,
                    fax_number: String::new(),
                    pdf_path: None,
                    status: "Ready — enter a fax number and pick or drop a PDF.".into(),
                    status_is_error: false,
                    sending: false,
                    rx: None,
                    ws_rx: None,
                    ws_stop: None,
                    ws_connected: false,
                    history: Vec::new(),
                    pending_count: 0,
                };
                app.start_ws(cfg, ctx);
                app
            }
            Err(_err) => Self {
                config: None,
                config_path: None,
                show_settings: true,
                settings_server_url: "http://192.168.1.10:8090".into(),
                settings_api_token: String::new(),
                show_token: false,
                testing_connection: false,
                fax_number: String::new(),
                pdf_path: None,
                status: "First-time setup: enter your DamFax server URL and API token.".into(),
                status_is_error: false,
                sending: false,
                rx: None,
                ws_rx: None,
                ws_stop: None,
                ws_connected: false,
                history: Vec::new(),
                pending_count: 0,
            },
        }
    }

    fn start_ws(&mut self, cfg: ClientConfig, ctx: egui::Context) {
        if let Some(stop) = self.ws_stop.take() {
            stop.store(true, Ordering::Relaxed);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();
        let (tx, rx) = mpsc::channel();
        self.ws_rx = Some(rx);
        self.ws_stop = Some(stop);
        self.ws_connected = false;

        thread::spawn(move || {
            let ws_url = to_ws_url(&cfg.server_url);
            while !stop_clone.load(Ordering::Relaxed) {
                let req_result = ws_url.as_str().into_client_request().map(|mut req| {
                    if let Ok(val) = format!("Bearer {}", cfg.api_token).parse() {
                        req.headers_mut().insert("Authorization", val);
                    }
                    req
                });

                if let Ok(req) = req_result {
                    if let Ok((mut socket, _)) = tungstenite::connect(req) {
                        let _ = tx.send(WsEvent::Connected);
                        ctx.request_repaint();

                        loop {
                            if stop_clone.load(Ordering::Relaxed) {
                                let _ = socket.close(None);
                                return;
                            }
                            match socket.read() {
                                Ok(Message::Text(text)) => {
                                    if let Ok(snap) =
                                        serde_json::from_str::<HistorySnapshot>(&text)
                                    {
                                        let _ = tx.send(WsEvent::Snapshot(snap));
                                        ctx.request_repaint();
                                    }
                                }
                                Ok(Message::Close(_)) | Err(_) => break,
                                _ => {}
                            }
                        }

                        let _ = tx.send(WsEvent::Disconnected);
                        ctx.request_repaint();
                    }
                }

                // Wait 3s before reconnecting
                for _ in 0..30 {
                    if stop_clone.load(Ordering::Relaxed) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(100));
                }
            }
        });
    }

    fn save_settings(&mut self, ctx: &egui::Context) {
        let target_path = match &self.config_path {
            Some(p) => p.clone(),
            None => match ClientConfig::default_save_path() {
                Ok(p) => p,
                Err(e) => {
                    self.status = e;
                    self.status_is_error = true;
                    return;
                }
            },
        };

        let draft = ClientConfig {
            server_url: self.settings_server_url.clone(),
            api_token: self.settings_api_token.clone(),
        };

        match draft.save_to_path(&target_path) {
            Ok(saved) => {
                self.settings_server_url = saved.server_url.clone();
                self.settings_api_token = saved.api_token.clone();
                self.config = Some(saved.clone());
                self.config_path = Some(target_path.clone());
                self.show_settings = false;
                self.status = format!("Saved settings to {}", target_path.display());
                self.status_is_error = false;
                self.start_ws(saved, ctx.clone());
            }
            Err(err) => {
                self.status = err;
                self.status_is_error = true;
            }
        }
    }
}

impl eframe::App for DamFaxApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // Handle drag-and-drop PDF files
        let mut hovering_file = false;
        if !self.show_settings && !self.sending && self.config.is_some() {
            ctx.input(|i| {
                hovering_file = !i.raw.hovered_files.is_empty();
                if let Some(file) = i.raw.dropped_files.first() {
                    if let Some(path) = &file.path {
                        let is_pdf = path
                            .extension()
                            .and_then(|e| e.to_str())
                            .map(|e| e.eq_ignore_ascii_case("pdf"))
                            .unwrap_or(false);
                        if is_pdf {
                            self.pdf_path = Some(path.clone());
                            self.status = format!(
                                "Selected {}",
                                path.file_name().unwrap_or_default().to_string_lossy()
                            );
                            self.status_is_error = false;
                        } else {
                            self.status = "Only PDF files are supported.".into();
                            self.status_is_error = true;
                        }
                    }
                }
            });
        }

        // Drain WebSocket updates
        if let Some(ws_rx) = &self.ws_rx {
            while let Ok(evt) = ws_rx.try_recv() {
                match evt {
                    WsEvent::Connected => self.ws_connected = true,
                    WsEvent::Disconnected => self.ws_connected = false,
                    WsEvent::Snapshot(snap) => {
                        self.history = snap.jobs;
                        self.pending_count = snap.pending_count;
                    }
                }
            }
        }

        // Drain one-shot worker updates
        if let Some(rx) = &self.rx {
            while let Ok(evt) = rx.try_recv() {
                match evt {
                    WorkerEvent::UploadDone(result) => {
                        self.sending = false;
                        self.rx = None;
                        match result {
                            Ok(job) => {
                                self.pdf_path = None;
                                self.status = job.detail;
                                self.status_is_error = false;
                            }
                            Err(err) => {
                                self.status = format!("Error: {err}");
                                self.status_is_error = true;
                            }
                        }
                        break;
                    }
                    WorkerEvent::ConnectionTest(result) => {
                        self.testing_connection = false;
                        self.rx = None;
                        match result {
                            Ok(msg) => {
                                self.status = msg;
                                self.status_is_error = false;
                            }
                            Err(err) => {
                                self.status = format!("Connection failed: {err}");
                                self.status_is_error = true;
                            }
                        }
                        break;
                    }
                    WorkerEvent::CancelDone(result) => {
                        self.rx = None;
                        match result {
                            Ok(msg) => {
                                self.status = msg;
                                self.status_is_error = false;
                            }
                            Err(err) => {
                                self.status = format!("Cancel failed: {err}");
                                self.status_is_error = true;
                            }
                        }
                        break;
                    }
                }
            }
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.heading(if self.show_settings {
                    "DamFax — Settings"
                } else {
                    "DamFax — Send Fax"
                });
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let label = if self.show_settings { "Back" } else { "Settings" };
                    let can_toggle = !self.sending
                        && !self.testing_connection
                        && (!self.show_settings || self.config.is_some());
                    if ui.add_enabled(can_toggle, egui::Button::new(label)).clicked() {
                        self.show_settings = !self.show_settings;
                    }
                    if !self.show_settings && self.config.is_some() {
                        let (dot_color, text) = if self.ws_connected {
                            (egui::Color32::from_rgb(70, 175, 95), "Live")
                        } else {
                            (egui::Color32::from_rgb(200, 140, 50), "Reconnecting...")
                        };
                        ui.colored_label(dot_color, format!("● {text}"));
                    }
                });
            });
            ui.add_space(10.0);

            if self.show_settings {
                ui.horizontal(|ui| {
                    ui.label("Server URL:");
                    ui.text_edit_singleline(&mut self.settings_server_url);
                });
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label("API Token: ");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.settings_api_token)
                            .password(!self.show_token),
                    );
                    ui.checkbox(&mut self.show_token, "Show");
                });
                ui.add_space(8.0);
                let save_dest = self
                    .config_path
                    .clone()
                    .or_else(|| ClientConfig::default_save_path().ok())
                    .map(|p| p.display().to_string())
                    .unwrap_or_default();
                ui.small(format!("Config file: {save_dest}"));
                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    if ui
                        .add_enabled(!self.testing_connection, egui::Button::new("Save Settings"))
                        .clicked()
                    {
                        self.save_settings(ctx);
                    }
                    let test_label = if self.testing_connection {
                        "Testing..."
                    } else {
                        "Test Connection"
                    };
                    if ui
                        .add_enabled(
                            !self.testing_connection && !self.settings_server_url.trim().is_empty(),
                            egui::Button::new(test_label),
                        )
                        .clicked()
                    {
                        let url = self
                            .settings_server_url
                            .trim()
                            .trim_end_matches('/')
                            .to_string();
                        let (tx, rx) = mpsc::channel();
                        self.testing_connection = true;
                        self.status = format!("Testing connection to {url}...");
                        self.status_is_error = false;
                        self.rx = Some(rx);

                        let ctx_clone = ctx.clone();
                        thread::spawn(move || {
                            let res = test_connection(&url);
                            let _ = tx.send(WorkerEvent::ConnectionTest(res));
                            ctx_clone.request_repaint();
                        });
                    }
                });
            } else {
                ui.horizontal(|ui| {
                    ui.label("Fax Number:");
                    ui.add_enabled(
                        !self.sending && self.config.is_some(),
                        egui::TextEdit::singleline(&mut self.fax_number)
                            .hint_text("e.g. 905-555-1234"),
                    );
                });

                ui.add_space(10.0);

                // Visual PDF drop zone
                let drop_enabled = !self.sending && self.config.is_some();
                let (bg_color, stroke_color, stroke_width) = if hovering_file {
                    (
                        egui::Color32::from_rgba_unmultiplied(60, 140, 230, 38),
                        egui::Color32::from_rgb(70, 150, 240),
                        2.0_f32,
                    )
                } else if self.pdf_path.is_some() {
                    (
                        ui.visuals().faint_bg_color,
                        egui::Color32::from_rgb(80, 165, 100),
                        1.5_f32,
                    )
                } else {
                    (
                        ui.visuals().faint_bg_color,
                        ui.visuals().widgets.noninteractive.bg_stroke.color,
                        1.0_f32,
                    )
                };

                let mut clear_clicked = false;
                let frame_resp = egui::Frame::new()
                    .fill(bg_color)
                    .stroke(egui::Stroke::new(stroke_width, stroke_color))
                    .corner_radius(6.0)
                    .inner_margin(egui::Margin::symmetric(12, 14))
                    .show(ui, |ui| {
                        ui.set_min_width(ui.available_width());
                        ui.set_min_height(44.0);
                        ui.vertical_centered(|ui| {
                            if hovering_file {
                                ui.strong("Drop PDF here...");
                            } else if let Some(path) = &self.pdf_path {
                                let name = path.file_name().unwrap_or_default().to_string_lossy();
                                ui.strong(format!("PDF: {name}"));
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.small("Click box to replace, or:");
                                    if ui
                                        .add_enabled(drop_enabled, egui::Button::new("Clear").small())
                                        .clicked()
                                    {
                                        clear_clicked = true;
                                    }
                                });
                            } else {
                                ui.strong("Drop a PDF here");
                                ui.small("or click to browse");
                            }
                        });
                    });

                if clear_clicked {
                    self.pdf_path = None;
                } else if drop_enabled {
                    let interact = frame_resp.response.interact(egui::Sense::click());
                    if interact.hovered() {
                        ctx.set_cursor_icon(egui::CursorIcon::PointingHand);
                    }
                    if interact.clicked() {
                        if let Some(path) = rfd::FileDialog::new()
                            .add_filter("PDF", &["pdf"])
                            .pick_file()
                        {
                            self.pdf_path = Some(path);
                        }
                    }
                }

                ui.add_space(10.0);
                let can_send = self.config.is_some()
                    && !self.sending
                    && !self.fax_number.trim().is_empty()
                    && self.pdf_path.is_some();

                ui.horizontal(|ui| {
                    let btn_label = if self.sending {
                        "Uploading..."
                    } else {
                        "Send Fax"
                    };
                    if ui.add_enabled(can_send, egui::Button::new(btn_label)).clicked() {
                        let cfg = self.config.clone().unwrap();
                        let number = self.fax_number.clone();
                        let path = self.pdf_path.clone().unwrap();
                        let (tx, rx) = mpsc::channel();

                        self.sending = true;
                        self.status = "Uploading PDF...".into();
                        self.status_is_error = false;
                        self.rx = Some(rx);

                        let ctx_clone = ctx.clone();
                        thread::spawn(move || {
                            let res = upload_fax(&cfg, &number, &path);
                            let _ = tx.send(WorkerEvent::UploadDone(res));
                            ctx_clone.request_repaint();
                        });
                    }
                    if self.pending_count > 0 {
                        ui.colored_label(
                            egui::Color32::from_rgb(70, 150, 240),
                            format!(
                                "{} fax{} in queue",
                                self.pending_count,
                                if self.pending_count == 1 { "" } else { "es" }
                            ),
                        );
                    }
                });

                ui.add_space(8.0);
                ui.separator();
                ui.horizontal(|ui| {
                    ui.strong("Recent Faxes");
                });
                ui.add_space(4.0);

                let mut cancel_id: Option<String> = None;
                egui::ScrollArea::vertical()
                    .max_height(155.0)
                    .show(ui, |ui| {
                        if self.history.is_empty() {
                            ui.small("No recent faxes yet.");
                        } else {
                            for job in &self.history {
                                ui.horizontal(|ui| {
                                    ui.small(format_timestamp(&job.created_at));
                                    ui.strong(&job.number);
                                    let (badge_color, badge_text) = match job.status.as_str() {
                                        "success" => (egui::Color32::from_rgb(70, 175, 95), "Sent"),
                                        "failed" => (egui::Color32::from_rgb(200, 60, 60), "Failed"),
                                        "cancelled" => (egui::Color32::from_rgb(150, 150, 150), "Cancelled"),
                                        "sending" => (egui::Color32::from_rgb(70, 150, 240), "Sending"),
                                        _ => (egui::Color32::from_rgb(210, 150, 50), "Queued"),
                                    };
                                    ui.colored_label(badge_color, badge_text);
                                    ui.small(&job.detail);
                                    if job.status == "queued" {
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                if ui.small_button("Cancel").clicked() {
                                                    cancel_id = Some(job.id.clone());
                                                }
                                            },
                                        );
                                    }
                                });
                            }
                        }
                    });

                if let Some(id) = cancel_id {
                    if let Some(cfg) = self.config.clone() {
                        let (tx, rx) = mpsc::channel();
                        self.rx = Some(rx);
                        let ctx_clone = ctx.clone();
                        thread::spawn(move || {
                            let res = cancel_fax(&cfg, &id);
                            let _ = tx.send(WorkerEvent::CancelDone(res));
                            ctx_clone.request_repaint();
                        });
                    }
                }
            }

            ui.add_space(8.0);
            ui.separator();
            let color = if self.status_is_error {
                egui::Color32::from_rgb(200, 60, 60)
            } else {
                ui.visuals().text_color()
            };
            ui.colored_label(color, &self.status);
        });
    }
}

fn to_ws_url(server_url: &str) -> String {
    let base = server_url.trim().trim_end_matches('/');
    if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}/ws")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}/ws")
    } else {
        format!("ws://{base}/ws")
    }
}

fn format_timestamp(iso: &str) -> String {
    DateTime::parse_from_rfc3339(iso)
        .map(|dt| dt.with_timezone(&Local).format("%b %d %H:%M").to_string())
        .unwrap_or_else(|_| iso.to_string())
}

#[tracing::instrument(skip(cfg, number, path))]
fn upload_fax(cfg: &ClientConfig, number: &str, path: &PathBuf) -> Result<FaxJob, String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;

    let form = reqwest::blocking::multipart::Form::new()
        .text("number", number.to_string())
        .file("file", path)
        .map_err(|e| format!("Failed to read PDF: {e}"))?;

    let resp = client
        .post(format!("{}/fax", cfg.server_url))
        .bearer_auth(&cfg.api_token)
        .multipart(form)
        .send()
        .map_err(|e| format!("Could not reach DamFax server: {e}"))?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().unwrap_or_default();
        return Err(format!("{status}: {body}"));
    }

    resp.json::<FaxJob>()
        .map_err(|e| format!("Invalid server response: {e}"))
}

#[tracing::instrument(skip(cfg))]
fn cancel_fax(cfg: &ClientConfig, id: &str) -> Result<String, String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| e.to_string())?;

    let resp = client
        .post(format!("{}/fax/{id}/cancel", cfg.server_url))
        .bearer_auth(&cfg.api_token)
        .send()
        .map_err(|e| e.to_string())?;

    let status = resp.status();
    if status.is_success() {
        Ok("Fax cancelled.".into())
    } else {
        let body = resp.text().unwrap_or_default();
        Err(format!("{status}: {body}"))
    }
}

#[tracing::instrument]
fn test_connection(server_url: &str) -> Result<String, String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| e.to_string())?;

    let resp = client
        .get(format!("{server_url}/health"))
        .send()
        .map_err(|e| e.to_string())?;

    if resp.status().is_success() {
        Ok("Connected to DamFax server (OK).".into())
    } else {
        Err(format!("Server returned {}", resp.status()))
    }
}

fn main() -> eframe::Result {
    let _telemetry = telemetry::init_telemetry("damfax-client");
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([540.0, 460.0]),
        ..Default::default()
    };
    eframe::run_native(
        "DamFax — ByteBeaver",
        options,
        Box::new(|cc| Ok(Box::new(DamFaxApp::new(cc.egui_ctx.clone())))),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn prop_to_ws_url_converts_scheme_and_strips_trailing_slashes(
            use_https in any::<bool>(),
            host in "[a-z0-9.-]{1,20}",
            port in 1024u16..65535,
            slashes in "/{0,5}",
        ) {
            let scheme = if use_https { "https://" } else { "http://" };
            let input = format!("{scheme}{host}:{port}{slashes}");
            let ws = to_ws_url(&input);
            let expected_scheme = if use_https { "wss://" } else { "ws://" };
            prop_assert!(ws.starts_with(expected_scheme));
            prop_assert!(ws.ends_with("/ws"));
            prop_assert!(!ws.ends_with("//ws"));
        }

        #[test]
        fn prop_config_roundtrip_preserves_trimmed_values(
            host in "[a-z0-9.-]{1,20}",
            port in 1024u16..65535,
            token in "[A-Za-z0-9_-]{8,48}",
        ) {
            let dir = std::env::temp_dir().join(format!("damfax-prop-cfg-{port}-{token}"));
            let path = dir.join("config.toml");
            let draft = ClientConfig {
                server_url: format!("  http://{host}:{port}/  "),
                api_token: format!("  {token}  "),
            };
            let saved = draft.save_to_path(&path).unwrap();
            prop_assert_eq!(&saved.server_url, &format!("http://{host}:{port}"));
            prop_assert_eq!(&saved.api_token, &token);

            let (loaded, _) = ClientConfig::load_from_paths(&[path.clone()]).unwrap();
            prop_assert_eq!(loaded, saved);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
