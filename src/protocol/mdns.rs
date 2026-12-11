use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use tokio::sync::mpsc;
use tracing::{debug, warn};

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

fn from_service_info(info: &ServiceInfo) -> DiscoveredService {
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
    let addresses = info.get_addresses().iter().copied().collect();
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
}

impl MdnsRegistry {
    pub fn new() -> Result<Self> {
        let daemon = ServiceDaemon::new().context("Failed to start mDNS-SD daemon")?;
        Ok(Self {
            daemon: Arc::new(daemon),
        })
    }

    /// Browse `service_type` (e.g. `"_googlecast._tcp.local."`) and send full snapshots
    /// whenever services are resolved or removed.
    pub fn browse(
        &self,
        service_type: &'static str,
        store: Arc<Mutex<HashMap<String, DiscoveredService>>>,
        on_change: mpsc::UnboundedSender<Vec<DiscoveredService>>,
    ) -> Result<()> {
        let rx = self
            .daemon
            .browse(service_type)
            .with_context(|| format!("Failed to browse mDNS {service_type}"))?;

        tokio::task::spawn_blocking(move || {
            while let Ok(event) = rx.recv() {
                let changed = match event {
                    ServiceEvent::ServiceResolved(info) => {
                        let svc = from_service_info(&info);
                        debug!("mDNS resolved {service_type}: {} @ {:?}:{}", svc.fullname, svc.addresses, svc.port);
                        let mut map = store.lock().unwrap();
                        map.insert(svc.fullname.clone(), svc);
                        true
                    }
                    ServiceEvent::ServiceRemoved(_, fullname) => {
                        let mut map = store.lock().unwrap();
                        map.remove(&fullname).is_some()
                    }
                    ServiceEvent::SearchStarted(_) | ServiceEvent::SearchStopped(_) | ServiceEvent::ServiceFound(_, _) => false,
                };
                if changed {
                    let snapshot: Vec<DiscoveredService> =
                        store.lock().unwrap().values().cloned().collect();
                    if on_change.send(snapshot).is_err() {
                        break;
                    }
                }
            }
            warn!("mDNS browser loop ended for {service_type}");
        });

        Ok(())
    }
}
