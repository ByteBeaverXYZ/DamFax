#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;
mod telemetry;

use chrono::{DateTime, Local};
use config::ClientConfig;
use gpui_kit::component::{
    button::{Button, ButtonVariants as _},
    input::{Input, InputState},
    ActiveTheme as _, Disableable as _, Root, Sizable as _,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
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

enum WsEvent {
    Connected,
    Disconnected,
    Snapshot(HistorySnapshot),
}

struct DamFaxApp {
    config: Option<ClientConfig>,
    config_path: Option<PathBuf>,
    show_settings: bool,
    show_token: bool,
    testing_connection: bool,
    fax_number_input: Entity<InputState>,
    server_url_input: Entity<InputState>,
    api_token_input: Entity<InputState>,
    pdf_path: Option<PathBuf>,
    status: String,
    status_is_error: bool,
    sending: bool,
    ws_stop: Option<Arc<AtomicBool>>,
    ws_connected: bool,
    history: Vec<FaxJob>,
    pending_count: usize,
}

impl DamFaxApp {
    fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        let loaded = ClientConfig::load().ok();
        let (initial_url, initial_token, config, config_path, show_settings, status) = match loaded
        {
            Some((cfg, path)) => (
                cfg.server_url.clone(),
                cfg.api_token.clone(),
                Some(cfg),
                Some(path),
                false,
                "Ready — enter a fax number and pick or drop a PDF.".to_string(),
            ),
            None => (
                "http://192.168.1.10:8090".to_string(),
                String::new(),
                None,
                None,
                true,
                "First-time setup: enter your DamFax server URL and API token.".to_string(),
            ),
        };

        let fax_number_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder("e.g. 905-555-1234")
        });
        let server_url_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("http://192.168.1.10:8090")
                .default_value(initial_url)
        });
        let api_token_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("Paste DAMFAX_API_TOKEN")
                .masked(true)
                .default_value(initial_token)
        });

        let mut app = Self {
            config: config.clone(),
            config_path,
            show_settings,
            show_token: false,
            testing_connection: false,
            fax_number_input,
            server_url_input,
            api_token_input,
            pdf_path: None,
            status,
            status_is_error: false,
            sending: false,
            ws_stop: None,
            ws_connected: false,
            history: Vec::new(),
            pending_count: 0,
        };

        if let Some(cfg) = config {
            app.start_ws(cfg, cx);
        }

        app
    }

    fn start_ws(&mut self, cfg: ClientConfig, cx: &mut Context<Self>) {
        if let Some(stop) = self.ws_stop.take() {
            stop.store(true, Ordering::Relaxed);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();
        let (tx, rx): (_, Receiver<WsEvent>) = mpsc::channel();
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
                                    }
                                }
                                Ok(Message::Close(_)) | Err(_) => break,
                                _ => {}
                            }
                        }

                        let _ = tx.send(WsEvent::Disconnected);
                    }
                }

                for _ in 0..30 {
                    if stop_clone.load(Ordering::Relaxed) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(100));
                }
            }
        });

        let stop_poll = self.ws_stop.clone().unwrap();
        cx.spawn(async move |this, cx| {
            while !stop_poll.load(Ordering::Relaxed) {
                let mut events = Vec::new();
                while let Ok(evt) = rx.try_recv() {
                    events.push(evt);
                }
                if !events.is_empty() {
                    let _ = this.update(cx, |app, cx| {
                        for evt in events {
                            match evt {
                                WsEvent::Connected => app.ws_connected = true,
                                WsEvent::Disconnected => app.ws_connected = false,
                                WsEvent::Snapshot(snap) => {
                                    app.history = snap.jobs;
                                    app.pending_count = snap.pending_count;
                                }
                            }
                        }
                        cx.notify();
                    });
                }
                cx.background_executor()
                    .timer(Duration::from_millis(150))
                    .await;
            }
        })
        .detach();
    }

    fn save_settings(&mut self, cx: &mut Context<Self>) {
        let target_path = match &self.config_path {
            Some(p) => p.clone(),
            None => match ClientConfig::default_save_path() {
                Ok(p) => p,
                Err(e) => {
                    self.status = e;
                    self.status_is_error = true;
                    cx.notify();
                    return;
                }
            },
        };

        let server_url = self.server_url_input.read(cx).value().to_string();
        let api_token = self.api_token_input.read(cx).value().to_string();

        let draft = ClientConfig {
            server_url,
            api_token,
        };

        match draft.save_to_path(&target_path) {
            Ok(saved) => {
                self.config = Some(saved.clone());
                self.config_path = Some(target_path.clone());
                self.show_settings = false;
                self.status = format!("Saved settings to {}", target_path.display());
                self.status_is_error = false;
                self.start_ws(saved, cx);
            }
            Err(err) => {
                self.status = err;
                self.status_is_error = true;
            }
        }
        cx.notify();
    }

    fn pick_pdf(&mut self, cx: &mut Context<Self>) {
        if self.sending || self.config.is_none() {
            return;
        }
        if let Some(path) = rfd::FileDialog::new()
            .add_filter("PDF", &["pdf"])
            .pick_file()
        {
            self.status = format!(
                "Selected {}",
                path.file_name().unwrap_or_default().to_string_lossy()
            );
            self.status_is_error = false;
            self.pdf_path = Some(path);
            cx.notify();
        }
    }

    fn handle_drop(&mut self, paths: &ExternalPaths, _window: &mut Window, cx: &mut Context<Self>) {
        if self.sending || self.config.is_none() {
            return;
        }
        if let Some(path) = paths.paths().first() {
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
            cx.notify();
        }
    }

    fn send_fax(&mut self, cx: &mut Context<Self>) {
        let Some(cfg) = self.config.clone() else {
            return;
        };
        let Some(path) = self.pdf_path.clone() else {
            return;
        };
        let number = self.fax_number_input.read(cx).value().trim().to_string();
        if number.is_empty() || self.sending {
            return;
        }

        self.sending = true;
        self.status = "Uploading PDF...".into();
        self.status_is_error = false;
        cx.notify();

        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { upload_fax(&cfg, &number, &path) })
                .await;
            let _ = this.update(cx, |app, cx| {
                app.sending = false;
                match result {
                    Ok(job) => {
                        app.pdf_path = None;
                        app.status = job.detail;
                        app.status_is_error = false;
                    }
                    Err(err) => {
                        app.status = format!("Error: {err}");
                        app.status_is_error = true;
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn cancel_job(&mut self, id: String, cx: &mut Context<Self>) {
        let Some(cfg) = self.config.clone() else {
            return;
        };
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { cancel_fax(&cfg, &id) })
                .await;
            let _ = this.update(cx, |app, cx| {
                match result {
                    Ok(msg) => {
                        app.status = msg;
                        app.status_is_error = false;
                    }
                    Err(err) => {
                        app.status = format!("Cancel failed: {err}");
                        app.status_is_error = true;
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn run_connection_test(&mut self, cx: &mut Context<Self>) {
        let url = self
            .server_url_input
            .read(cx)
            .value()
            .trim()
            .trim_end_matches('/')
            .to_string();
        if url.is_empty() || self.testing_connection {
            return;
        }
        self.testing_connection = true;
        self.status = format!("Testing connection to {url}...");
        self.status_is_error = false;
        cx.notify();

        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { test_connection(&url) })
                .await;
            let _ = this.update(cx, |app, cx| {
                app.testing_connection = false;
                match result {
                    Ok(msg) => {
                        app.status = msg;
                        app.status_is_error = false;
                    }
                    Err(err) => {
                        app.status = format!("Connection failed: {err}");
                        app.status_is_error = true;
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }
}

impl Render for DamFaxApp {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme().clone();
        let can_toggle = !self.sending
            && !self.testing_connection
            && (!self.show_settings || self.config.is_some());

        let header = div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .pb_3()
            .border_b_1()
            .border_color(theme.border)
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .text_lg()
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(if self.show_settings {
                                "DamFax — Settings"
                            } else {
                                "DamFax"
                            }),
                    )
                    .when(!self.show_settings && self.config.is_some(), |el| {
                        let (dot_color, text) = if self.ws_connected {
                            (rgb(0x22c55e), "Live")
                        } else {
                            (rgb(0xeab308), "Reconnecting...")
                        };
                        el.child(
                            div()
                                .text_xs()
                                .px_2()
                                .py(px(2.0))
                                .rounded_full()
                                .bg(theme.secondary)
                                .text_color(dot_color)
                                .child(format!("● {text}")),
                        )
                    }),
            )
            .child(
                Button::new("toggle-settings")
                    .small()
                    .ghost()
                    .disabled(!can_toggle)
                    .label(if self.show_settings { "Back" } else { "Settings" })
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.show_settings = !this.show_settings;
                        cx.notify();
                    })),
            );

        let body: AnyElement = if self.show_settings {
            let save_dest = self
                .config_path
                .clone()
                .or_else(|| ClientConfig::default_save_path().ok())
                .map(|p| p.display().to_string())
                .unwrap_or_default();

            div()
                .flex()
                .flex_col()
                .gap_3()
                .flex_1()
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(div().text_sm().font_weight(FontWeight::MEDIUM).child("Server URL"))
                        .child(Input::new(&self.server_url_input)),
                )
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(div().text_sm().font_weight(FontWeight::MEDIUM).child("API Token"))
                        .child(
                            div()
                                .flex()
                                .flex_row()
                                .items_center()
                                .gap_2()
                                .child(div().flex_1().child(Input::new(&self.api_token_input)))
                                .child(
                                    Button::new("toggle-token")
                                        .small()
                                        .ghost()
                                        .label(if self.show_token { "Hide" } else { "Show" })
                                        .on_click(cx.listener(|this, _, window, cx| {
                                            this.show_token = !this.show_token;
                                            let masked = !this.show_token;
                                            this.api_token_input.update(cx, |input, cx| {
                                                input.set_masked(masked, window, cx);
                                            });
                                            cx.notify();
                                        })),
                                ),
                        ),
                )
                .child(
                    div()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(format!("Config file: {save_dest}")),
                )
                .child(
                    div()
                        .flex()
                        .flex_row()
                        .gap_2()
                        .pt_2()
                        .child(
                            Button::new("save-settings")
                                .primary()
                                .disabled(self.testing_connection)
                                .label("Save Settings")
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.save_settings(cx);
                                })),
                        )
                        .child(
                            Button::new("test-connection")
                                .disabled(self.testing_connection)
                                .label(if self.testing_connection {
                                    "Testing..."
                                } else {
                                    "Test Connection"
                                })
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.run_connection_test(cx);
                                })),
                        ),
                )
                .into_any_element()
        } else {
            let fax_num_nonempty = !self.fax_number_input.read(cx).value().trim().is_empty();
            let can_send = self.config.is_some()
                && !self.sending
                && fax_num_nonempty
                && self.pdf_path.is_some();

            let has_pdf = self.pdf_path.is_some();
            let pdf_name = self
                .pdf_path
                .as_ref()
                .map(|p| p.file_name().unwrap_or_default().to_string_lossy().to_string());

            let drop_zone = div()
                .id("pdf-drop-zone")
                .flex()
                .flex_col()
                .items_center()
                .justify_center()
                .gap_1()
                .w_full()
                .min_h(px(84.0))
                .px_4()
                .py_3()
                .rounded_lg()
                .border_2()
                .border_dashed()
                .border_color(if has_pdf {
                    rgb(0x22c55e).into()
                } else {
                    theme.border
                })
                .bg(theme.secondary)
                .cursor_pointer()
                .drag_over::<ExternalPaths>(move |style, _, _, cx| {
                    style
                        .border_color(cx.theme().primary)
                        .bg(cx.theme().primary.opacity(0.12))
                })
                .on_drop(cx.listener(Self::handle_drop))
                .on_click(cx.listener(|this, _, _, cx| {
                    this.pick_pdf(cx);
                }))
                .child(match pdf_name {
                    Some(name) => div()
                        .flex()
                        .flex_col()
                        .items_center()
                        .gap_1()
                        .child(
                            div()
                                .text_sm()
                                .font_weight(FontWeight::SEMIBOLD)
                                .child(format!("PDF: {name}")),
                        )
                        .child(
                            div()
                                .flex()
                                .flex_row()
                                .items_center()
                                .gap_2()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(theme.muted_foreground)
                                        .child("Click to replace or"),
                                )
                                .child(
                                    Button::new("clear-pdf")
                                        .xsmall()
                                        .ghost()
                                        .disabled(self.sending)
                                        .label("Clear")
                                        .on_click(cx.listener(|this, _, _, cx| {
                                            this.pdf_path = None;
                                            cx.notify();
                                        })),
                                ),
                        )
                        .into_any_element(),
                    None => div()
                        .flex()
                        .flex_col()
                        .items_center()
                        .gap_1()
                        .child(
                            div()
                                .text_sm()
                                .font_weight(FontWeight::MEDIUM)
                                .child("Drop a PDF here"),
                        )
                        .child(
                            div()
                                .text_xs()
                                .text_color(theme.muted_foreground)
                                .child("or click to browse"),
                        )
                        .into_any_element(),
                });

            let history_rows = div()
                .id("history-list")
                .flex()
                .flex_col()
                .gap_1()
                .flex_1()
                .overflow_y_scroll()
                .children(if self.history.is_empty() {
                    vec![div()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .py_2()
                        .child("No recent faxes yet.")
                        .into_any_element()]
                } else {
                    self.history
                        .iter()
                        .map(|job| {
                            let (badge_color, badge_text) = match job.status.as_str() {
                                "success" => (rgb(0x22c55e), "Sent"),
                                "failed" => (rgb(0xef4444), "Failed"),
                                "cancelled" => (rgb(0x9ca3af), "Cancelled"),
                                "sending" => (rgb(0x3b82f6), "Sending"),
                                _ => (rgb(0xeab308), "Queued"),
                            };
                            let job_id = job.id.clone();
                            let is_queued = job.status == "queued";

                            div()
                                .flex()
                                .flex_row()
                                .items_center()
                                .justify_between()
                                .gap_2()
                                .px_2()
                                .py(px(6.0))
                                .rounded_md()
                                .bg(theme.secondary)
                                .child(
                                    div()
                                        .flex()
                                        .flex_row()
                                        .items_center()
                                        .gap_2()
                                        .child(
                                            div()
                                                .text_xs()
                                                .text_color(theme.muted_foreground)
                                                .child(format_timestamp(&job.created_at)),
                                        )
                                        .child(
                                            div()
                                                .text_sm()
                                                .font_weight(FontWeight::MEDIUM)
                                                .child(job.number.clone()),
                                        )
                                        .child(
                                            div()
                                                .text_xs()
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .text_color(badge_color)
                                                .child(badge_text),
                                        )
                                        .child(
                                            div()
                                                .text_xs()
                                                .text_color(theme.muted_foreground)
                                                .child(job.detail.clone()),
                                        ),
                                )
                                .when(is_queued, |row| {
                                    let btn_id = SharedString::from(format!("cancel-{job_id}"));
                                    row.child(
                                        Button::new(btn_id)
                                            .xsmall()
                                            .danger()
                                            .label("Cancel")
                                            .on_click(cx.listener(move |this, _, _, cx| {
                                                this.cancel_job(job_id.clone(), cx);
                                            })),
                                    )
                                })
                                .into_any_element()
                        })
                        .collect()
                });

            div()
                .flex()
                .flex_col()
                .gap_3()
                .flex_1()
                .min_h_0()
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(
                            div()
                                .text_sm()
                                .font_weight(FontWeight::MEDIUM)
                                .child("Fax Number"),
                        )
                        .child(Input::new(&self.fax_number_input)),
                )
                .child(drop_zone)
                .child(
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .gap_3()
                        .child(
                            Button::new("send-fax")
                                .primary()
                                .disabled(!can_send)
                                .label(if self.sending {
                                    "Uploading..."
                                } else {
                                    "Send Fax"
                                })
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.send_fax(cx);
                                })),
                        )
                        .when(self.pending_count > 0, |el| {
                            el.child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::MEDIUM)
                                    .text_color(rgb(0x3b82f6))
                                    .child(format!(
                                        "{} fax{} in queue",
                                        self.pending_count,
                                        if self.pending_count == 1 { "" } else { "es" }
                                    )),
                            )
                        }),
                )
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .flex_1()
                        .min_h_0()
                        .pt_2()
                        .border_t_1()
                        .border_color(theme.border)
                        .child(
                            div()
                                .text_sm()
                                .font_weight(FontWeight::SEMIBOLD)
                                .child("Recent Faxes"),
                        )
                        .child(history_rows),
                )
                .into_any_element()
        };

        let footer = div()
            .pt_2()
            .border_t_1()
            .border_color(theme.border)
            .text_xs()
            .text_color(if self.status_is_error {
                rgb(0xef4444).into()
            } else {
                theme.muted_foreground
            })
            .child(self.status.clone());

        let _ = window;

        div()
            .flex()
            .flex_col()
            .size_full()
            .p_4()
            .gap_3()
            .bg(theme.background)
            .text_color(theme.foreground)
            .child(header)
            .child(body)
            .child(footer)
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

fn main() {
    let _telemetry = telemetry::init_telemetry("damfax-client");

    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(|cx| {
            gpui_kit::init(cx);
            let bounds = Bounds::centered(None, size(px(580.0), px(520.0)), cx);
            let options = WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                titlebar: Some(TitlebarOptions {
                    title: Some("DamFax — ByteBeaver".into()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            cx.open_window(options, |window, cx| {
                let view = cx.new(|cx| DamFaxApp::new(window, cx));
                cx.new(|cx| Root::new(view, window, cx))
            })
            .detach();
        });
}

#[cfg(test)]
mod tests {
    use super::{to_ws_url, ClientConfig};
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

            let (loaded, _) = ClientConfig::load_from_paths(std::slice::from_ref(&path)).unwrap();
            prop_assert_eq!(loaded, saved);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
