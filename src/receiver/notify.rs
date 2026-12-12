use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::StreamExt;
use tracing::debug;
use zbus::{Connection, Proxy, Variant as Value};
use zbus::proxy::SignalStream;

const NOTIFY_SERVICE: &str = "org.freedesktop.Notifications";
const NOTIFY_PATH: &str = "/org/freedesktop/Notifications";
const NOTIFY_IFACE: &str = "org.freedesktop.Notifications";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationOutcome {
    Accepted,
    Declined,
    Closed,
}

pub struct PairingNotification {
    conn: Connection,
    id: u32,
    action_sig: SignalStream<'static>,
    closed_sig: SignalStream<'static>,
}

impl PairingNotification {
    pub async fn show_pin(peer_name: &str, pin: &str) -> Result<Self> {
        let formatted_pin = if pin.len() == 8 {
            format!("{} {}", &pin[..4], &pin[4..])
        } else {
            pin.to_string()
        };
        let body = format!("{peer_name} wants to cast.\nEnter PIN on your device: {formatted_pin}");
        Self::send("Miracast Connection Request", &body, &["cancel", "Decline"]).await
    }

    pub async fn show_pbc(peer_name: &str) -> Result<Self> {
        let body = format!("{peer_name} wants to cast to this display.");
        Self::send(
            "Wireless Display Request",
            &body,
            &["accept", "Accept", "cancel", "Decline"],
        )
        .await
    }

    async fn send(summary: &str, body: &str, actions: &[&str]) -> Result<Self> {
        let conn = Connection::session()
            .await
            .context("Failed to connect to session D-Bus for notifications")?;
        let proxy = Proxy::new(&conn, NOTIFY_SERVICE, NOTIFY_PATH, NOTIFY_IFACE).await?;
        // Subscribe before sending Notify so fast user clicks are never missed.
        let action_sig = proxy.receive_signal("ActionInvoked").await?;
        let closed_sig = proxy.receive_signal("NotificationClosed").await?;
        let hints: HashMap<&str, Value<'_>> = HashMap::new();
        let id: u32 = proxy
            .call(
                "Notify",
                &(
                    "karsten",
                    0u32,
                    "video-display",
                    summary,
                    body,
                    actions.to_vec(),
                    hints,
                    30_000i32,
                ),
            )
            .await
            .context("org.freedesktop.Notifications.Notify failed")?;
        debug!("Displayed pairing notification id={id}");
        Ok(Self {
            conn,
            id,
            action_sig,
            closed_sig,
        })
    }

    pub async fn wait_outcome(&mut self) -> NotificationOutcome {
        // Some notification daemons (e.g. swaync) emit NotificationClosed before or
        // alongside ActionInvoked when an action button is clicked. Keep listening
        // briefly after NotificationClosed so we don't drop the ActionInvoked signal.
        let mut closed_deadline: Option<tokio::time::Instant> = None;
        let wait = async {
            loop {
                tokio::select! {
                    biased;
                    Some(sig) = self.action_sig.next() => {
                        if let Ok((id, key)) = sig.body().deserialize::<(u32, String)>()
                            && id == self.id
                        {
                            debug!("Notification id={id} action invoked: {key:?}");
                            return match key.as_str() {
                                "accept" => NotificationOutcome::Accepted,
                                _ => NotificationOutcome::Declined,
                            };
                        }
                    }
                    Some(sig) = self.closed_sig.next(), if closed_deadline.is_none() => {
                        if let Ok((id, reason)) = sig.body().deserialize::<(u32, u32)>()
                            && id == self.id
                        {
                            debug!("Notification id={id} closed (reason={reason}), waiting briefly for ActionInvoked");
                            closed_deadline = Some(tokio::time::Instant::now() + Duration::from_millis(250));
                        }
                    }
                    _ = async {
                        match closed_deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => {
                        return NotificationOutcome::Closed;
                    }
                    else => return NotificationOutcome::Closed,
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(35), wait)
            .await
            .unwrap_or(NotificationOutcome::Closed)
    }

    pub async fn close(&self) {
        if let Ok(proxy) = Proxy::new(&self.conn, NOTIFY_SERVICE, NOTIFY_PATH, NOTIFY_IFACE).await {
            let _: Result<(), _> = proxy.call("CloseNotification", &(self.id,)).await;
        }
    }
}
