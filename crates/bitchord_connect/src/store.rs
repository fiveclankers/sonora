//! Cross-platform JSON persistence for desktop identity and paired BitChord phones.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};

use crate::crypto;
use crate::protocol::DEFAULT_PORT;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairedPhone {
    pub id: String,
    pub name: String,
    pub pairing_key_b64: String,
    #[serde(default)]
    pub last_host: Option<String>,
    #[serde(default)]
    pub last_port: Option<u16>,
    #[serde(default)]
    pub manual_addr: Option<String>,
}

impl PairedPhone {
    /// Decodes the stored 32-byte pairing key.
    pub fn pairing_key(&self) -> Result<[u8; 32]> {
        let bytes = STANDARD
            .decode(&self.pairing_key_b64)
            .context("invalid base64 pairing key")?;
        if bytes.len() != 32 {
            bail!("pairing key must be 32 bytes, got {}", bytes.len());
        }
        let mut key = [0u8; 32];
        key.copy_from_slice(&bytes);
        Ok(key)
    }

    /// Returns the preferred endpoint: `manual_addr` if valid, otherwise `(last_host, last_port)`.
    pub fn endpoint(&self) -> Option<(String, u16)> {
        if let Some(manual) = self.manual_addr.as_deref()
            && let Ok(ep) = parse_endpoint(manual)
        {
            return Some(ep);
        }
        self.last_host
            .as_deref()
            .filter(|h| !h.trim().is_empty())
            .map(|h| (h.trim().to_string(), self.last_port.unwrap_or(DEFAULT_PORT)))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectStoreData {
    pub client_id: String,
    pub device_name: String,
    #[serde(default)]
    pub phones: Vec<PairedPhone>,
}

/// Persisted BitChord Connect identity and paired-device registry.
pub struct ConnectStore {
    path: PathBuf,
    data: ConnectStoreData,
}

impl ConnectStore {
    /// Loads the store from [`default_store_path`], creating a new identity if absent.
    pub fn load() -> Result<Self> {
        Self::load_from(default_store_path()?)
    }

    /// Loads the store from an explicit path, creating a new identity if the file does not exist.
    pub fn load_from(path: PathBuf) -> Result<Self> {
        if path.exists() {
            let raw = fs::read_to_string(&path)
                .with_context(|| format!("reading Connect store {}", path.display()))?;
            let mut data: ConnectStoreData = serde_json::from_str(&raw)
                .with_context(|| format!("parsing Connect store {}", path.display()))?;
            let mut changed = false;
            if data.client_id.trim().is_empty() {
                data.client_id = crypto::random_id();
                changed = true;
            }
            if data.device_name.trim().is_empty() {
                data.device_name = default_device_name();
                changed = true;
            }
            let store = Self { path, data };
            if changed {
                let _ = store.save();
            }
            return Ok(store);
        }

        let data = ConnectStoreData {
            client_id: crypto::random_id(),
            device_name: default_device_name(),
            phones: Vec::new(),
        };
        let store = Self { path, data };
        store.save()?;
        Ok(store)
    }

    /// Persists the store atomically to disk.
    pub fn save(&self) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("creating Connect config dir {}", parent.display()))?;
        }
        let json = serde_json::to_vec_pretty(&self.data).context("serializing Connect store")?;
        let tmp_path = temp_path_for(&self.path);
        fs::write(&tmp_path, &json)
            .with_context(|| format!("writing temp Connect store {}", tmp_path.display()))?;
        set_private_permissions(&tmp_path);
        fs::rename(&tmp_path, &self.path)
            .with_context(|| format!("replacing Connect store {}", self.path.display()))?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn client_id(&self) -> &str {
        &self.data.client_id
    }

    pub fn device_name(&self) -> &str {
        &self.data.device_name
    }

    pub fn set_device_name(&mut self, name: String) -> Result<()> {
        let trimmed = name.trim();
        let next = if trimmed.is_empty() {
            default_device_name()
        } else {
            trimmed.to_string()
        };
        self.data.device_name = next;
        self.save()
    }

    pub fn phones(&self) -> &[PairedPhone] {
        &self.data.phones
    }

    pub fn find(&self, id: &str) -> Option<&PairedPhone> {
        self.data.phones.iter().find(|p| p.id == id)
    }

    pub fn key_of(&self, id: &str) -> Option<[u8; 32]> {
        self.find(id).and_then(|p| p.pairing_key().ok())
    }

    pub fn upsert_phone(&mut self, phone: PairedPhone) -> Result<()> {
        if let Some(existing) = self.data.phones.iter_mut().find(|p| p.id == phone.id) {
            *existing = phone;
        } else {
            self.data.phones.push(phone);
        }
        self.save()
    }

    pub fn update_last_endpoint(&mut self, id: &str, host: String, port: u16) -> Result<()> {
        let Some(phone) = self.data.phones.iter_mut().find(|p| p.id == id) else {
            return Ok(());
        };
        if phone.last_host.as_deref() == Some(host.as_str()) && phone.last_port == Some(port) {
            return Ok(());
        }
        phone.last_host = Some(host);
        phone.last_port = Some(port);
        self.save()
    }

    pub fn update_phone_name(&mut self, id: &str, name: String) -> Result<bool> {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Ok(false);
        }
        let Some(phone) = self.data.phones.iter_mut().find(|p| p.id == id) else {
            return Ok(false);
        };
        if phone.name == trimmed {
            return Ok(false);
        }
        phone.name = trimmed.to_string();
        self.save()?;
        Ok(true)
    }

    pub fn set_manual_addr(&mut self, id: &str, addr: Option<String>) -> Result<()> {
        let Some(phone) = self.data.phones.iter_mut().find(|p| p.id == id) else {
            return Ok(());
        };
        phone.manual_addr = addr;
        self.save()
    }

    pub fn remove_phone(&mut self, id: &str) -> Result<bool> {
        let before = self.data.phones.len();
        self.data.phones.retain(|p| p.id != id);
        if self.data.phones.len() != before {
            self.save()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Returns deduplicated remembered endpoints (both `manual_addr` and `last_host:last_port`).
    pub fn remembered_endpoints(&self) -> Vec<(String, u16)> {
        self.endpoints_for(|_| true)
    }

    pub(crate) fn endpoints_for(&self, include: impl Fn(&str) -> bool) -> Vec<(String, u16)> {
        let mut out: Vec<(String, u16)> = Vec::new();
        let mut push_unique = |host: String, port: u16| {
            if port == 0 || host.is_empty() {
                return;
            }
            if !out.iter().any(|(h, p)| h == &host && *p == port) {
                out.push((host, port));
            }
        };

        for phone in self.data.phones.iter().filter(|phone| include(&phone.id)) {
            if let Some(manual) = phone.manual_addr.as_deref()
                && let Ok((host, port)) = parse_endpoint(manual)
            {
                push_unique(host, port);
            }
            if let Some(host) = phone.last_host.as_deref() {
                let trimmed = host.trim();
                if !trimmed.is_empty() {
                    push_unique(trimmed.to_string(), phone.last_port.unwrap_or(DEFAULT_PORT));
                }
            }
        }
        out
    }
}

/// Resolves `dirs::config_dir()/sonora/bitchord_connect.json`.
pub fn default_store_path() -> Result<PathBuf> {
    let base = dirs::config_dir().context("could not resolve platform config directory")?;
    Ok(base.join("sonora").join("bitchord_connect.json"))
}

/// Parses a user-supplied or stored `host[:port]` (also accepting `ws://` prefix and `/connect` path).
pub fn parse_endpoint(raw: &str) -> Result<(String, u16)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("endpoint address is empty");
    }
    let without_scheme = trimmed
        .strip_prefix("ws://")
        .or_else(|| trimmed.strip_prefix("wss://"))
        .unwrap_or(trimmed);
    let authority = without_scheme
        .split('/')
        .next()
        .unwrap_or(without_scheme)
        .trim();
    if authority.is_empty() {
        bail!("endpoint host is empty");
    }

    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let Some((ipv6, tail)) = rest.split_once(']') else {
            bail!("unclosed IPv6 bracket in endpoint '{trimmed}'");
        };
        if ipv6.is_empty() {
            bail!("empty IPv6 host in endpoint '{trimmed}'");
        }
        if tail.is_empty() {
            (ipv6.to_string(), DEFAULT_PORT)
        } else if let Some(port_str) = tail.strip_prefix(':') {
            let port: u16 = port_str
                .parse()
                .with_context(|| format!("invalid port in endpoint '{trimmed}'"))?;
            (ipv6.to_string(), port)
        } else {
            bail!("unexpected suffix in endpoint '{trimmed}'");
        }
    } else if let Some((h, port_str)) = authority.rsplit_once(':')
        && !h.contains(':')
    {
        let host = h.trim();
        if host.is_empty() {
            bail!("endpoint host is empty");
        }
        let port: u16 = port_str
            .parse()
            .with_context(|| format!("invalid port in endpoint '{trimmed}'"))?;
        (host.to_string(), port)
    } else {
        (authority.to_string(), DEFAULT_PORT)
    };

    if port == 0 {
        bail!("endpoint port must be greater than 0");
    }
    if host.chars().any(char::is_whitespace) {
        bail!("endpoint host contains whitespace");
    }
    Ok((host, port))
}

/// Derives a friendly default name for this desktop machine.
pub fn default_device_name() -> String {
    for key in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    #[cfg(target_os = "linux")]
    if let Ok(val) = fs::read_to_string("/etc/hostname") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    "Sonora Desktop".to_string()
}

fn temp_path_for(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(format!(".{}.tmp", crypto::random_id()));
    path.with_file_name(name)
}

#[cfg(unix)]
fn set_private_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
}

#[cfg(not(unix))]
fn set_private_permissions(_path: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_parsing_handles_ipv4_ipv6_tailscale_and_defaults() {
        assert_eq!(
            parse_endpoint("192.168.1.42").unwrap(),
            ("192.168.1.42".into(), DEFAULT_PORT)
        );
        assert_eq!(
            parse_endpoint("100.64.0.10:48000").unwrap(),
            ("100.64.0.10".into(), 48000)
        );
        assert_eq!(
            parse_endpoint("ws://pixel.ts.net:47231/connect").unwrap(),
            ("pixel.ts.net".into(), 47231)
        );
        assert_eq!(
            parse_endpoint("[::1]:47235").unwrap(),
            ("::1".into(), 47235)
        );
        assert_eq!(
            parse_endpoint("[fe80::1]").unwrap(),
            ("fe80::1".into(), DEFAULT_PORT)
        );
        assert!(parse_endpoint("").is_err());
        assert!(parse_endpoint("192.168.1.1:0").is_err());
        assert!(parse_endpoint("[::1").is_err());
    }

    #[test]
    fn store_round_trips_identity_and_paired_phones() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sonora").join("bitchord_connect.json");

        let mut store = ConnectStore::load_from(path.clone()).unwrap();
        let id = store.client_id().to_string();
        assert_eq!(id.len(), 24);

        let key = [0xab; 32];
        store.set_device_name("Living Room PC".into()).unwrap();
        store
            .upsert_phone(PairedPhone {
                id: "phone-1".into(),
                name: "Pixel".into(),
                pairing_key_b64: STANDARD.encode(key),
                last_host: Some("192.168.1.20".into()),
                last_port: Some(47231),
                manual_addr: Some("100.64.0.9:47231".into()),
            })
            .unwrap();

        let reloaded = ConnectStore::load_from(path).unwrap();
        assert_eq!(reloaded.client_id(), id);
        assert_eq!(reloaded.device_name(), "Living Room PC");
        assert_eq!(reloaded.key_of("phone-1"), Some(key));
        assert!(reloaded.endpoints_for(|id| id != "phone-1").is_empty());
        assert_eq!(
            reloaded.remembered_endpoints(),
            vec![
                ("100.64.0.9".to_string(), 47231),
                ("192.168.1.20".to_string(), 47231),
            ]
        );
    }
}
