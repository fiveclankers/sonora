//! mDNS discovery for BitChord Android devices advertising `_bitchord._tcp.local.`.

use mdns_sd::{ServiceDaemon, ServiceEvent, instance_name_unescaped};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::protocol;

/// A BitChord peer resolved via mDNS on the local network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredPeer {
    pub fullname: String,
    pub id: Option<String>,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub platform: Option<String>,
}

/// Starts browsing for `_bitchord._tcp.local.` services over mDNS.
/// Returns `None` (and logs a warning) if the local mDNS daemon cannot be started,
/// allowing QR pairing and manual/Tailscale IP discovery to keep working.
pub fn spawn_mdns_browser(
    tx: mpsc::UnboundedSender<DiscoveredPeer>,
    mut shutdown: watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    let daemon = match ServiceDaemon::new() {
        Ok(d) => d,
        Err(err) => {
            log::warn!("BitChord Connect mDNS unavailable: {err}");
            return None;
        }
    };
    let receiver = match daemon.browse(protocol::SERVICE_TYPE) {
        Ok(r) => r,
        Err(err) => {
            log::warn!("BitChord Connect mDNS browse failed: {err}");
            let _ = daemon.shutdown();
            return None;
        }
    };

    Some(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                event = receiver.recv_async() => {
                    let Ok(event) = event else {
                        break;
                    };
                    if let ServiceEvent::ServiceResolved(info) = event {
                        let port = info.get_port();
                        if port == 0 {
                            continue;
                        }
                        let host = info
                            .get_addresses_v4()
                            .into_iter()
                            .next()
                            .map(|ip| ip.to_string())
                            .or_else(|| {
                                info.get_addresses()
                                    .iter()
                                    .next()
                                    .map(|ip| ip.to_ip_addr().to_string())
                            });
                        let Some(host) = host else {
                            continue;
                        };
                        let fullname = info.get_fullname().to_string();
                        let name = display_name_from_fullname(&fullname);
                        let id = info
                            .get_property_val_str("id")
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        let platform = info
                            .get_property_val_str("platform")
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        if tx
                            .send(DiscoveredPeer {
                                fullname,
                                id,
                                name,
                                host,
                                port,
                                platform,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
        }
        let _ = daemon.shutdown();
    }))
}

fn display_name_from_fullname(fullname: &str) -> String {
    let suffix = format!(".{}", protocol::SERVICE_TYPE);
    let raw = fullname
        .strip_suffix(&suffix)
        .or_else(|| fullname.strip_suffix(suffix.trim_end_matches('.')))
        .unwrap_or(fullname);
    let unescaped = instance_name_unescaped(raw);
    if unescaped.trim().is_empty() {
        "BitChord".to_string()
    } else {
        unescaped
    }
}
