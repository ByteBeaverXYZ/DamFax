# DamFax (ByteBeaver)

Lightweight, self-hosted Send-Fax system for FreePBX / Asterisk written in Rust:

See [docs/00-09-meta/00.01-index.md](docs/00-09-meta/00.01-index.md) for architecture docs, operations guides, and ADRs (Johnny.Decimal format).
- **`damfax-server`** (`axum` + `tokio`): Runs on your FreePBX/Asterisk server, converts uploaded PDFs to fax-ready G4 TIFF via Ghostscript (`gs`), queues Asterisk `SendFAX()` `.call` files, tracks live delivery status over local Asterisk AMI (`127.0.0.1:5038`), and immediately deletes PDF/TIFF files after conversion/completion (zero PHI at rest).
- **`damfax`** (`damfax.exe` on Windows, `eframe` / `egui`): Native desktop client for staff PCs — enter a 10–11 digit fax number, pick or drag-and-drop a PDF, and watch live delivery confirmation (`Delivered (N pages)` or error).

## Build

### Server (`x86_64-unknown-linux-musl`)
```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release -p damfax-server --target x86_64-unknown-linux-musl
```

### Windows Client (`damfax.exe`)
On Windows (or via cross-compilation):
```bash
cargo build --release -p damfax-client
# Output: target/release/damfax.exe
```

Copy `damfax-client/config.example.toml` to `config.toml` next to `damfax.exe` (or `%APPDATA%\ByteBeaver\DamFax\config.toml`) and fill in `server_url` and `api_token`.

## Deploying `damfax-server` on FreePBX / Asterisk
1. Copy `target/x86_64-unknown-linux-musl/release/damfax-server` to `/usr/local/bin/damfax-server`.
2. Add the `[damfax]` user from `deploy/manager_custom.conf.snippet` to `/etc/asterisk/manager_custom.conf` and run `asterisk -rx "manager reload"`.
3. Create `/etc/damfax-server.env` from `deploy/damfax-server.env.example` (`chmod 0600`, `chown asterisk:asterisk`).
4. Install `deploy/damfax-server.service` to `/etc/systemd/system/damfax-server.service`, then:
   ```bash
   systemctl daemon-reload
   systemctl enable --now damfax-server.service
   ```
5. Allow `8090/tcp` on LAN / Internal zone only (never External/Internet).
