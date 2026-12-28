#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;

use config::ClientConfig;
use eframe::egui;
use serde::Deserialize;
use std::{
    path::PathBuf,
    sync::mpsc::{self, Receiver, Sender},
    thread,
    time::{Duration, Instant},
};

#[derive(Debug, Deserialize)]
struct FaxStatusResponse {
    id: String,
    status: String,
    detail: String,
    #[allow(dead_code)]
    pages: Option<u32>,
}

enum WorkerEvent {
    Progress(String),
    Done(Result<String, String>),
}

struct DamFaxApp {
    config: Option<ClientConfig>,
    config_path: Option<PathBuf>,
    show_settings: bool,
    settings_server_url: String,
    settings_api_token: String,
    show_token: bool,
    fax_number: String,
    pdf_path: Option<PathBuf>,
    status: String,
    status_is_error: bool,
    sending: bool,
    rx: Option<Receiver<WorkerEvent>>,
}

impl DamFaxApp {
    fn new() -> Self {
        match ClientConfig::load() {
            Ok((cfg, path)) => Self {
                settings_server_url: cfg.server_url.clone(),
                settings_api_token: cfg.api_token.clone(),
                config: Some(cfg),
                config_path: Some(path),
                show_settings: false,
                show_token: false,
                fax_number: String::new(),
                pdf_path: None,
                status: "Ready — enter a fax number and pick or drop a PDF.".into(),
                status_is_error: false,
                sending: false,
                rx: None,
            },
            Err(_err) => Self {
                config: None,
                config_path: None,
                show_settings: true,
                settings_server_url: "http://192.168.1.10:8090".into(),
                settings_api_token: String::new(),
                show_token: false,
                fax_number: String::new(),
                pdf_path: None,
                status: "First-time setup: enter your DamFax server URL and API token.".into(),
                status_is_error: false,
                sending: false,
                rx: None,
            },
        }
    }

    fn save_settings(&mut self) {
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
                self.config = Some(saved);
                self.config_path = Some(target_path.clone());
                self.show_settings = false;
                self.status = format!("Saved settings to {}", target_path.display());
                self.status_is_error = false;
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
        if !self.show_settings {
            ctx.input(|i| {
                if let Some(file) = i.raw.dropped_files.first() {
                    if let Some(path) = &file.path {
                        self.pdf_path = Some(path.clone());
                    }
                }
            });
        }

        // Drain worker updates
        if let Some(rx) = &self.rx {
            while let Ok(evt) = rx.try_recv() {
                match evt {
                    WorkerEvent::Progress(msg) => {
                        self.status = msg;
                        self.status_is_error = false;
                    }
                    WorkerEvent::Done(result) => {
                        self.sending = false;
                        self.rx = None;
                        match result {
                            Ok(msg) => {
                                self.status = msg;
                                self.status_is_error = false;
                            }
                            Err(err) => {
                                self.status = format!("Error: {err}");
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
                    let can_toggle = !self.sending && (!self.show_settings || self.config.is_some());
                    if ui.add_enabled(can_toggle, egui::Button::new(label)).clicked() {
                        self.show_settings = !self.show_settings;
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
                if ui.button("Save Settings").clicked() {
                    self.save_settings();
                }
            } else {
                ui.horizontal(|ui| {
                    ui.label("Fax Number:");
                    ui.add_enabled(
                        !self.sending && self.config.is_some(),
                        egui::TextEdit::singleline(&mut self.fax_number)
                            .hint_text("e.g. 905-555-1234"),
                    );
                });

                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    if ui
                        .add_enabled(
                            !self.sending && self.config.is_some(),
                            egui::Button::new("Choose PDF..."),
                        )
                        .clicked()
                    {
                        if let Some(path) = rfd::FileDialog::new()
                            .add_filter("PDF", &["pdf"])
                            .pick_file()
                        {
                            self.pdf_path = Some(path);
                        }
                    }
                    match &self.pdf_path {
                        Some(p) => ui.label(p.file_name().unwrap_or_default().to_string_lossy()),
                        None => ui.label("No PDF selected (or drag & drop here)"),
                    };
                });

                ui.add_space(12.0);
                let can_send = self.config.is_some()
                    && !self.sending
                    && !self.fax_number.trim().is_empty()
                    && self.pdf_path.is_some();

                if ui.add_enabled(can_send, egui::Button::new("Send Fax")).clicked() {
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
                        let res = send_and_poll(&cfg, &number, &path, &tx, &ctx_clone);
                        let _ = tx.send(WorkerEvent::Done(res));
                        ctx_clone.request_repaint();
                    });
                }
            }

            ui.add_space(12.0);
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

fn send_and_poll(
    cfg: &ClientConfig,
    number: &str,
    path: &PathBuf,
    tx: &Sender<WorkerEvent>,
    ctx: &egui::Context,
) -> Result<String, String> {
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

    let job: FaxStatusResponse = resp
        .json()
        .map_err(|e| format!("Invalid server response: {e}"))?;

    let _ = tx.send(WorkerEvent::Progress(job.detail.clone()));
    ctx.request_repaint();

    // Poll GET /fax/{id} until Asterisk reports success or failure (max 10 minutes)
    let deadline = Instant::now() + Duration::from_secs(10 * 60);
    let poll_url = format!("{}/fax/{}", cfg.server_url, job.id);

    while Instant::now() < deadline {
        thread::sleep(Duration::from_secs(2));

        let poll_resp = match client.get(&poll_url).bearer_auth(&cfg.api_token).send() {
            Ok(r) => r,
            Err(_) => continue,
        };

        if !poll_resp.status().is_success() {
            continue;
        }

        if let Ok(update) = poll_resp.json::<FaxStatusResponse>() {
            match update.status.as_str() {
                "success" => return Ok(update.detail),
                "failed" => return Err(update.detail),
                _ => {
                    let _ = tx.send(WorkerEvent::Progress(update.detail));
                    ctx.request_repaint();
                }
            }
        }
    }

    Err("Timed out waiting for delivery confirmation (fax may still be in progress)".into())
}

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([480.0, 240.0]),
        ..Default::default()
    };
    eframe::run_native(
        "DamFax — ByteBeaver",
        options,
        Box::new(|_cc| Ok(Box::new(DamFaxApp::new()))),
    )
}
