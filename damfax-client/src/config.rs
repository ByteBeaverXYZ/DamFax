use serde::{Deserialize, Serialize};
use std::{env, fs, path::PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ClientConfig {
    pub server_url: String,
    pub api_token: String,
}

impl ClientConfig {
    /// Load `config.toml` next to the executable first, then fall back to the OS config dir:
    /// - Windows: `%APPDATA%\ByteBeaver\DamFax\config.toml`
    /// - Unix: `~/.config/ByteBeaver/DamFax/config.toml`
    pub fn load() -> Result<(Self, PathBuf), String> {
        let mut candidates = Vec::new();

        if let Ok(exe) = env::current_exe() {
            if let Some(dir) = exe.parent() {
                candidates.push(dir.join("config.toml"));
            }
        }

        if let Some(app_dir) = fallback_config_dir() {
            candidates.push(app_dir.join("config.toml"));
        }

        Self::load_from_paths(&candidates)
    }

    /// Default path where the in-app Settings page writes `config.toml`
    /// (`%APPDATA%\ByteBeaver\DamFax\config.toml` on Windows).
    pub fn default_save_path() -> Result<PathBuf, String> {
        fallback_config_dir()
            .map(|dir| dir.join("config.toml"))
            .ok_or_else(|| "Could not determine OS config directory".into())
    }

    pub fn save_to_path(&self, path: &PathBuf) -> Result<Self, String> {
        let cleaned = ClientConfig {
            server_url: self.server_url.trim().trim_end_matches('/').to_string(),
            api_token: self.api_token.trim().to_string(),
        };
        if cleaned.server_url.is_empty() || cleaned.api_token.is_empty() {
            return Err("Server URL and API Token cannot be empty".into());
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("Failed to create {}: {e}", parent.display()))?;
        }
        let body = toml::to_string_pretty(&cleaned)
            .map_err(|e| format!("Failed to serialize config: {e}"))?;
        fs::write(path, body)
            .map_err(|e| format!("Failed to write {}: {e}", path.display()))?;
        Ok(cleaned)
    }

    pub fn load_from_paths(candidates: &[PathBuf]) -> Result<(Self, PathBuf), String> {
        for path in candidates {
            if path.is_file() {
                let raw = fs::read_to_string(path)
                    .map_err(|e| format!("Failed to read {}: {e}", path.display()))?;
                let mut cfg: ClientConfig = toml::from_str(&raw)
                    .map_err(|e| format!("Invalid TOML in {}: {e}", path.display()))?;
                cfg.server_url = cfg.server_url.trim().trim_end_matches('/').to_string();
                cfg.api_token = cfg.api_token.trim().to_string();
                if cfg.server_url.is_empty() || cfg.api_token.is_empty() {
                    return Err(format!(
                        "{} must set non-empty server_url and api_token",
                        path.display()
                    ));
                }
                return Ok((cfg, path.clone()));
            }
        }

        let searched = candidates
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(" or ");
        Err(format!("Missing config.toml (searched: {searched})"))
    }
}

fn fallback_config_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        env::var_os("APPDATA").map(|p| PathBuf::from(p).join("ByteBeaver").join("DamFax"))
    }
    #[cfg(not(windows))]
    {
        env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
            .map(|p| p.join("ByteBeaver").join("DamFax"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = env::temp_dir().join(format!("damfax-cfg-{label}-{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn loads_valid_config_and_trims_trailing_slash() {
        let dir = temp_dir("valid");
        let path = dir.join("config.toml");
        fs::write(
            &path,
            "server_url = \" http://192.168.1.10:8090/ \"\napi_token = \" secret-123 \"\n",
        )
        .unwrap();

        let (cfg, loaded_path) = ClientConfig::load_from_paths(std::slice::from_ref(&path)).unwrap();
        assert_eq!(loaded_path, path);
        assert_eq!(cfg.server_url, "http://192.168.1.10:8090");
        assert_eq!(cfg.api_token, "secret-123");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prefers_first_existing_candidate_path() {
        let dir = temp_dir("priority");
        let primary = dir.join("primary.toml");
        let fallback = dir.join("fallback.toml");
        fs::write(&primary, "server_url = \"http://primary\"\napi_token = \"p\"\n").unwrap();
        fs::write(&fallback, "server_url = \"http://fallback\"\napi_token = \"f\"\n").unwrap();

        let (cfg, _) = ClientConfig::load_from_paths(&[primary, fallback]).unwrap();
        assert_eq!(cfg.server_url, "http://primary");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_empty_fields_and_missing_files() {
        let dir = temp_dir("invalid");
        let empty = dir.join("empty.toml");
        fs::write(&empty, "server_url = \"\"\napi_token = \"tok\"\n").unwrap();
        assert!(ClientConfig::load_from_paths(&[empty]).is_err());

        let missing = dir.join("does-not-exist.toml");
        let err = ClientConfig::load_from_paths(&[missing]).unwrap_err();
        assert!(err.contains("Missing config.toml"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn saves_config_creating_parent_directories() {
        let dir = temp_dir("save");
        let nested = dir.join("ByteBeaver").join("DamFax").join("config.toml");
        let cfg = ClientConfig {
            server_url: "http://192.168.1.10:8090/".into(),
            api_token: "my-token".into(),
        };

        let saved = cfg.save_to_path(&nested).unwrap();
        assert_eq!(saved.server_url, "http://192.168.1.10:8090");
        assert!(nested.is_file());

        let (reloaded, _) = ClientConfig::load_from_paths(&[nested]).unwrap();
        assert_eq!(reloaded.server_url, "http://192.168.1.10:8090");
        assert_eq!(reloaded.api_token, "my-token");

        let _ = fs::remove_dir_all(&dir);
    }
}
