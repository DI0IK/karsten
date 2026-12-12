use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use mdns_sd::{ResolvedService, ServiceDaemon, ServiceEvent, ServiceInfo};
use tokio::sync::mpsc;
use tracing::{debug, warn};

const MDNS_REQUERY_INTERVAL: Duration = Duration::from_secs(45);
const MDNS_STALE_TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Debug, Clone)]
pub struct DiscoveredService {
    pub fullname: String,
    pub instance_name: String,
    pub host: String,
    pub addresses: Vec<IpAddr>,
    pub port: u16,
    pub txt: HashMap<String, String>,
}

impl DiscoveredService {
    pub fn primary_ip(&self) -> Option<IpAddr> {
        self.addresses
            .iter()
            .copied()
            .find(|ip| ip.is_ipv4())
            .or_else(|| self.addresses.first().copied())
    }

    pub fn txt_get(&self, key: &str) -> Option<&str> {
        self.txt.get(key).map(|s| s.as_str())
    }
}

fn from_service_info(info: &ResolvedService) -> DiscoveredService {
    let mut txt = HashMap::new();
    for prop in info.get_properties().iter() {
        txt.insert(prop.key().to_string(), prop.val_str().to_string());
    }
    let fullname = info.get_fullname().to_string();
    let instance_name = fullname
        .split('.')
        .next()
        .unwrap_or(&fullname)
        .to_string();
    let addresses = info.get_addresses().iter().map(|s| s.to_ip_addr()).collect();
    DiscoveredService {
        fullname,
        instance_name,
        host: info.get_hostname().to_string(),
        addresses,
        port: info.get_port(),
        txt,
    }
}

/// Shared mDNS service browser backed by a single `mdns_sd::ServiceDaemon`.
#[derive(Clone)]
pub struct MdnsRegistry {
    daemon: Arc<ServiceDaemon>,
    active_types: Arc<Mutex<HashSet<&'static str>>>,
    stopped: Arc<AtomicBool>,
}

impl MdnsRegistry {
    pub fn new() -> Result<Self> {
        let daemon = ServiceDaemon::new().context("Failed to start mDNS-SD daemon")?;
        Ok(Self {
            daemon: Arc::new(daemon),
            active_types: Arc::new(Mutex::new(HashSet::new())),
            stopped: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        let _ = self.daemon.shutdown();
    }

    pub fn register(
        &self,
        service_type: &str,
        instance_name: &str,
        port: u16,
        properties: &[(&str, &str)],
    ) -> Result<String> {
        let host = format!("{}.local.", instance_name.replace(' ', "-"));
        let info = ServiceInfo::new(service_type, instance_name, &host, "", port, properties)
            .context("Failed to construct mDNS ServiceInfo")?
            .enable_addr_auto();
        let fullname = info.get_fullname().to_string();
        self.daemon
            .register(info)
            .with_context(|| format!("Failed to register mDNS service {fullname}"))?;
        Ok(fullname)
    }

    pub fn unregister(&self, fullname: &str) -> Result<()> {
        let _ = self.daemon.unregister(fullname);
        Ok(())
    }

    /// Browse `service_type` (e.g. `"_googlecast._tcp.local."`) and send full snapshots
    /// whenever services are resolved, removed, or expire due to staleness.
    pub fn browse(
        &self,
        service_type: &'static str,
        store: Arc<Mutex<HashMap<String, DiscoveredService>>>,
        on_change: mpsc::UnboundedSender<Vec<DiscoveredService>>,
    ) -> Result<()> {
        {
            let mut active = self.active_types.lock().unwrap();
            if !active.insert(service_type) {
                debug!("mDNS browser already active for {service_type}; skipping duplicate");
                return Ok(());
            }
        }

        let mut rx = self
            .daemon
            .browse(service_type)
            .with_context(|| format!("Failed to browse mDNS {service_type}"))?;

        let daemon = Arc::clone(&self.daemon);
        let active_types = Arc::clone(&self.active_types);
        let stopped = Arc::clone(&self.stopped);
        tokio::task::spawn_blocking(move || {
            let mut last_seen: HashMap<String, Instant> = HashMap::new();
            let mut last_requery = Instant::now();

            while !stopped.load(Ordering::Acquire) {
                let mut changed = false;
                match rx.recv_timeout(Duration::from_secs(15)) {
                    Ok(event) => match event {
                        ServiceEvent::ServiceFound(_, fullname) => {
                            last_seen.insert(fullname, Instant::now());
                        }
                        ServiceEvent::ServiceResolved(info) => {
                            let svc = from_service_info(&info);
                            debug!(
                                "mDNS resolved {service_type}: {} @ {:?}:{}",
                                svc.fullname, svc.addresses, svc.port
                            );
                            last_seen.insert(svc.fullname.clone(), Instant::now());
                            let mut map = store.lock().unwrap();
                            map.insert(svc.fullname.clone(), svc);
                            changed = true;
                        }
                        ServiceEvent::ServiceRemoved(_, fullname) => {
                            last_seen.remove(&fullname);
                            let mut map = store.lock().unwrap();
                            changed = map.remove(&fullname).is_some();
                        }
                        _ => {}
                    },
                    Err(mdns_sd::RecvTimeoutError::Timeout) => {}
                    Err(mdns_sd::RecvTimeoutError::Disconnected) => break,
                }

                // Periodically re-query mDNS so devices that powered off without a goodbye
                // packet don't stay in the list forever.
                if last_requery.elapsed() >= MDNS_REQUERY_INTERVAL {
                    last_requery = Instant::now();
                    let _ = daemon.stop_browse(service_type);
                    match daemon.browse(service_type) {
                        Ok(new_rx) => rx = new_rx,
                        Err(e) => {
                            warn!("mDNS re-browse failed for {service_type}: {e}");
                            break;
                        }
                    }
                }

                // Prune any service not seen within MDNS_STALE_TIMEOUT
                let now = Instant::now();
                {
                    let mut map = store.lock().unwrap();
                    let before = map.len();
                    map.retain(|k, _| {
                        let fresh = last_seen
                            .get(k)
                            .map(|t| now.duration_since(*t) <= MDNS_STALE_TIMEOUT)
                            .unwrap_or(false);
                        if !fresh {
                            last_seen.remove(k);
                        }
                        fresh
                    });
                    if map.len() != before {
                        changed = true;
                    }
                }

                if changed {
                    let snapshot: Vec<DiscoveredService> =
                        store.lock().unwrap().values().cloned().collect();
                    if on_change.send(snapshot).is_err() {
                        break;
                    }
                }
            }
            active_types.lock().unwrap().remove(service_type);
            warn!("mDNS browser loop ended for {service_type}");
        });

        Ok(())
    }
}
