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

const APP_VERSION: &str = concat!("v", env!("CARGO_PKG_VERSION"));
const BYTEBEAVER_WORDMARK_SVG: &[u8] = include_bytes!("../assets/bytebeaver-wordmark.svg");

struct DamFaxAssets;

impl AssetSource for DamFaxAssets {
    fn load(&self, path: &str) -> Result<Option<std::borrow::Cow<'static, [u8]>>> {
        if path == "bytebeaver-wordmark.svg" {
            return Ok(Some(std::borrow::Cow::Borrowed(BYTEBEAVER_WORDMARK_SVG)));
        }
        gpui_kit::assets::Assets.load(path)
    }

    fn list(&self, path: &str) -> Result<Vec<SharedString>> {
        gpui_kit::assets::Assets.list(path)
    }
}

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

impl Drop for DamFaxApp {
    fn drop(&mut self) {
        if let Some(stop) = self.ws_stop.take() {
            stop.store(true, Ordering::Relaxed);
        }
    }
}

impl DamFaxApp {
    fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        Self::new_with_config(ClientConfig::load().ok(), window, cx)
    }

    fn new_with_config(
        loaded: Option<(ClientConfig, PathBuf)>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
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
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(APP_VERSION),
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
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap_2()
            .pt_2()
            .border_t_1()
            .border_color(theme.border)
            .child(
                div()
                    .text_xs()
                    .text_color(if self.status_is_error {
                        rgb(0xef4444).into()
                    } else {
                        theme.muted_foreground
                    })
                    .child(self.status.clone()),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_1()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child("Created by")
                    .child(
                        svg()
                            .path("bytebeaver-wordmark.svg")
                            .w(px(71.0))
                            .h(px(16.0))
                            .text_color(theme.foreground),
                    ),
            );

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
        .with_assets(DamFaxAssets)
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

#[cfg(test)]
mod ui_integration_tests {
    use super::{ClientConfig, DamFaxApp};
    use gpui_kit::{ExternalPaths, TestAppContext, VisualTestContext};
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        path::PathBuf,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc, Mutex,
        },
        thread,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    use tungstenite::Message;

    #[derive(Clone)]
    struct MockBehavior {
        expected_token: String,
        health_status: u16,
        fax_status: u16,
        ws_snapshot_json: Option<String>,
    }

    struct MockDamFaxServer {
        base_url: String,
        stop: Arc<AtomicBool>,
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl Drop for MockDamFaxServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            // Wake the accept loop so the thread exits promptly.
            if let Some(addr) = self.base_url.strip_prefix("http://") {
                let _ = TcpStream::connect(addr);
            }
        }
    }

    impl MockDamFaxServer {
        fn start(behavior: MockBehavior) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
            let addr = listener.local_addr().unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let requests = Arc::new(Mutex::new(Vec::new()));

            let stop_bg = stop.clone();
            let reqs_bg = requests.clone();

            thread::spawn(move || {
                for stream in listener.incoming() {
                    if stop_bg.load(Ordering::Relaxed) {
                        break;
                    }
                    let Ok(stream) = stream else { continue };
                    let b = behavior.clone();
                    let reqs = reqs_bg.clone();
                    let stop_conn = stop_bg.clone();
                    thread::spawn(move || {
                        handle_mock_connection(stream, b, reqs, stop_conn);
                    });
                }
            });

            Self {
                base_url: format!("http://{addr}"),
                stop,
                requests,
            }
        }

        fn recorded_requests(&self) -> Vec<String> {
            self.requests.lock().unwrap().clone()
        }
    }

    fn handle_mock_connection(
        mut stream: TcpStream,
        behavior: MockBehavior,
        requests: Arc<Mutex<Vec<String>>>,
        stop: Arc<AtomicBool>,
    ) {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let mut peek_buf = [0u8; 2048];
        let Ok(n) = stream.peek(&mut peek_buf) else {
            return;
        };
        let head = String::from_utf8_lossy(&peek_buf[..n]).to_string();
        let first_line = head.lines().next().unwrap_or("").to_string();

        if first_line.starts_with("GET /ws ") {
            requests.lock().unwrap().push(first_line);
            if let Ok(mut ws) = tungstenite::accept(stream) {
                if let Some(json) = behavior.ws_snapshot_json {
                    let _ = ws.send(Message::Text(json.into()));
                }
                while !stop.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_millis(20));
                }
                let _ = ws.close(None);
            }
            return;
        }

        // Drain headers + body for HTTP requests
        let mut raw = vec![0u8; 16384];
        let _ = stream.read(&mut raw);
        requests.lock().unwrap().push(first_line.clone());

        let has_valid_auth = head
            .lines()
            .any(|l| l.eq_ignore_ascii_case(&format!("authorization: Bearer {}", behavior.expected_token)));

        let (status_line, body) = if first_line.starts_with("GET /health ") {
            if behavior.health_status == 200 {
                ("200 OK", r#"{"status":"ok"}"#.to_string())
            } else {
                ("500 Internal Server Error", "unhealthy".to_string())
            }
        } else if first_line.starts_with("POST /fax ") {
            if !has_valid_auth || behavior.fax_status == 401 {
                ("401 Unauthorized", "invalid token".to_string())
            } else if behavior.fax_status == 200 {
                (
                    "200 OK",
                    r#"{"id":"job-42","number":"9055551234","created_at":"2026-01-01T12:00:00Z","status":"queued","detail":"Queued for 9055551234","pages":null}"#.to_string(),
                )
            } else {
                ("500 Internal Server Error", "server error".to_string())
            }
        } else if first_line.starts_with("POST /fax/") && first_line.contains("/cancel ") {
            if !has_valid_auth {
                ("401 Unauthorized", "invalid token".to_string())
            } else {
                ("200 OK", r#"{"status":"cancelled"}"#.to_string())
            }
        } else {
            ("404 Not Found", "not found".to_string())
        };

        let response = format!(
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.flush();
    }

    fn temp_path(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("damfax-ui-test-{nanos}-{name}"))
    }

    fn open_app(
        cx: &mut TestAppContext,
        loaded: Option<(ClientConfig, PathBuf)>,
    ) -> (gpui_kit::Entity<DamFaxApp>, &mut VisualTestContext) {
        cx.update(|cx| {
            gpui_kit::init(cx);
        });
        cx.add_window_view(|window, cx| DamFaxApp::new_with_config(loaded, window, cx))
    }

    #[gpui_kit::test]
    async fn test_first_time_setup_connection_test_and_save_settings(cx: &mut TestAppContext) {
        let server = MockDamFaxServer::start(MockBehavior {
            expected_token: "secret-tok".into(),
            health_status: 200,
            fax_status: 200,
            ws_snapshot_json: None,
        });
        let cfg_path = temp_path("config.toml");

        let (app, vcx) = open_app(cx, None);

        // Starts on Settings screen when no config exists
        app.read_with(vcx, |app, _| {
            assert!(app.show_settings);
            assert!(app.config.is_none());
        });

        // Fill in Server URL and API Token inputs
        let server_url = server.base_url.clone();
        app.update_in(vcx, |app, window, cx| {
            app.config_path = Some(cfg_path.clone());
            app.server_url_input.update(cx, |input, cx| {
                input.set_value(server_url, window, cx);
            });
            app.api_token_input.update(cx, |input, cx| {
                input.set_value("secret-tok", window, cx);
            });
            app.run_connection_test(cx);
        });

        vcx.run_until_parked();

        app.read_with(vcx, |app, _| {
            assert!(!app.testing_connection);
            assert!(!app.status_is_error);
            assert_eq!(app.status, "Connected to DamFax server (OK).");
        });

        // Save settings -> persists config.toml and switches to main screen
        app.update(vcx, |app, cx| {
            app.save_settings(cx);
        });

        app.read_with(vcx, |app, _| {
            assert!(!app.show_settings);
            assert!(!app.status_is_error);
            assert_eq!(
                app.config.as_ref().map(|c| c.api_token.as_str()),
                Some("secret-tok")
            );
        });
        assert!(cfg_path.is_file());
        assert!(server
            .recorded_requests()
            .iter()
            .any(|r| r.starts_with("GET /health")));

        let _ = std::fs::remove_file(&cfg_path);
    }

    #[gpui_kit::test]
    async fn test_drop_zone_accepts_pdf_and_rejects_non_pdf(cx: &mut TestAppContext) {
        let cfg = ClientConfig {
            server_url: "http://127.0.0.1:9".into(),
            api_token: "tok".into(),
        };
        let (app, vcx) = open_app(cx, Some((cfg, temp_path("cfg.toml"))));

        // Non-PDF file is rejected
        app.update_in(vcx, |app, window, cx| {
            let paths = ExternalPaths(vec![PathBuf::from("/tmp/notes.txt")].into());
            app.handle_drop(&paths, window, cx);
        });
        app.read_with(vcx, |app, _| {
            assert!(app.pdf_path.is_none());
            assert!(app.status_is_error);
            assert!(app.status.contains("Only PDF"));
        });

        // PDF file is accepted
        app.update_in(vcx, |app, window, cx| {
            let paths = ExternalPaths(vec![PathBuf::from("/tmp/referral.pdf")].into());
            app.handle_drop(&paths, window, cx);
        });
        app.read_with(vcx, |app, _| {
            assert_eq!(app.pdf_path, Some(PathBuf::from("/tmp/referral.pdf")));
            assert!(!app.status_is_error);
            assert!(app.status.contains("referral.pdf"));
        });
    }

    #[gpui_kit::test]
    async fn test_send_fax_uploads_to_mock_server_and_clears_pdf(cx: &mut TestAppContext) {
        let server = MockDamFaxServer::start(MockBehavior {
            expected_token: "fax-token-123".into(),
            health_status: 200,
            fax_status: 200,
            ws_snapshot_json: None,
        });
        let pdf_file = temp_path("sample.pdf");
        std::fs::write(&pdf_file, b"%PDF-1.4 mock content").unwrap();

        let cfg = ClientConfig {
            server_url: server.base_url.clone(),
            api_token: "fax-token-123".into(),
        };
        let (app, vcx) = open_app(cx, Some((cfg, temp_path("cfg.toml"))));

        app.update_in(vcx, |app, window, cx| {
            app.fax_number_input.update(cx, |input, cx| {
                input.set_value("905-555-1234", window, cx);
            });
            let paths = ExternalPaths(vec![pdf_file.clone()].into());
            app.handle_drop(&paths, window, cx);
            app.send_fax(cx);
        });

        vcx.run_until_parked();

        app.read_with(vcx, |app, _| {
            assert!(!app.sending);
            assert!(app.pdf_path.is_none());
            assert!(!app.status_is_error);
            assert_eq!(app.status, "Queued for 9055551234");
        });
        assert!(server
            .recorded_requests()
            .iter()
            .any(|r| r.starts_with("POST /fax ")));

        let _ = std::fs::remove_file(&pdf_file);
    }

    #[gpui_kit::test]
    async fn test_websocket_history_sync_and_cancel_queued_fax(cx: &mut TestAppContext) {
        let snapshot = r#"{
            "jobs": [
                {
                    "id": "job-99",
                    "number": "9055550199",
                    "created_at": "2026-01-01T12:00:00Z",
                    "status": "queued",
                    "detail": "Queued for 9055550199",
                    "pages": null
                }
            ],
            "pending_count": 1
        }"#;
        let server = MockDamFaxServer::start(MockBehavior {
            expected_token: "ws-token".into(),
            health_status: 200,
            fax_status: 200,
            ws_snapshot_json: Some(snapshot.into()),
        });

        let cfg = ClientConfig {
            server_url: server.base_url.clone(),
            api_token: "ws-token".into(),
        };
        let (app, vcx) = open_app(cx, Some((cfg, temp_path("cfg.toml"))));

        // Give the background OS thread a moment to connect & push the WS snapshot,
        // then advance GPUI's simulated timer so the poll task drains the channel.
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(25));
            vcx.executor().advance_clock(Duration::from_millis(200));
            vcx.run_until_parked();
            let synced = app.read_with(vcx, |app, _| app.ws_connected && app.history.len() == 1);
            if synced {
                break;
            }
        }

        app.read_with(vcx, |app, _| {
            assert!(app.ws_connected, "expected WebSocket to connect");
            assert_eq!(app.history.len(), 1);
            assert_eq!(app.history[0].id, "job-99");
            assert_eq!(app.pending_count, 1);
        });

        // Cancel the queued fax via mocked POST /fax/job-99/cancel
        app.update(vcx, |app, cx| {
            app.cancel_job("job-99".into(), cx);
        });
        vcx.run_until_parked();

        app.read_with(vcx, |app, _| {
            assert!(!app.status_is_error);
            assert_eq!(app.status, "Fax cancelled.");
        });
        assert!(server
            .recorded_requests()
            .iter()
            .any(|r| r.starts_with("POST /fax/job-99/cancel ")));
    }

    #[gpui_kit::test]
    async fn test_server_errors_surface_in_status_bar(cx: &mut TestAppContext) {
        let server = MockDamFaxServer::start(MockBehavior {
            expected_token: "good-token".into(),
            health_status: 500,
            fax_status: 401,
            ws_snapshot_json: None,
        });
        let pdf_file = temp_path("err.pdf");
        std::fs::write(&pdf_file, b"%PDF-1.4").unwrap();

        let cfg = ClientConfig {
            server_url: server.base_url.clone(),
            api_token: "wrong-token".into(),
        };
        let (app, vcx) = open_app(cx, Some((cfg, temp_path("cfg.toml"))));

        // Health check 500
        app.update(vcx, |app, cx| {
            app.run_connection_test(cx);
        });
        vcx.run_until_parked();
        app.read_with(vcx, |app, _| {
            assert!(app.status_is_error);
            assert!(app.status.contains("Connection failed"));
        });

        // Fax upload 401
        app.update_in(vcx, |app, window, cx| {
            app.fax_number_input.update(cx, |input, cx| {
                input.set_value("9055551234", window, cx);
            });
            app.pdf_path = Some(pdf_file.clone());
            app.send_fax(cx);
        });
        vcx.run_until_parked();
        app.read_with(vcx, |app, _| {
            assert!(!app.sending);
            assert!(app.status_is_error);
            assert!(app.status.contains("401"));
            // PDF stays selected so the user can retry after fixing token
            assert!(app.pdf_path.is_some());
        });

        let _ = std::fs::remove_file(&pdf_file);
    }
}
