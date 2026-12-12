pub mod p2p_sink;
pub mod rtsp;
pub mod rtsp_codec;
pub mod rtsp_sink;
pub mod sys_p2p;
pub mod wfd;

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::protocol::{BackendEvent, ConnectParams, MediaControl, MediaTarget, SinkBackend};
use crate::types::{SinkInfo, SinkProtocol};

use self::sys_p2p::SysP2pClient;

struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn take(&mut self) -> Option<tokio::task::JoinHandle<T>> {
        self.0.take()
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

pub struct MiracastBackend {
    sys: Arc<SysP2pClient>,
    connected: Mutex<bool>,
    stop_watch: Mutex<Option<oneshot::Sender<()>>>,
    teardown_tx: Mutex<Option<oneshot::Sender<()>>>,
}

impl MiracastBackend {
    pub async fn new() -> Result<Self> {
        Ok(Self {
            sys: Arc::new(SysP2pClient::new()),
            connected: Mutex::new(false),
            stop_watch: Mutex::new(None),
            teardown_tx: Mutex::new(None),
        })
    }
}

#[async_trait]
impl SinkBackend for MiracastBackend {
    fn protocol(&self) -> SinkProtocol {
        SinkProtocol::MiracastP2p
    }

    async fn start_discovery(&self, events: mpsc::UnboundedSender<BackendEvent>) -> Result<()> {
        self.sys.start_find().await?;

        let (stop_tx, stop_rx) = oneshot::channel();
        *self.stop_watch.lock().await = Some(stop_tx);

        let sys = Arc::clone(&self.sys);
        let (peer_tx, mut peer_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            sys.watch_peers(peer_tx, stop_rx).await;
        });

        tokio::spawn(async move {
            while let Some(sinks) = peer_rx.recv().await {
                if events.send(BackendEvent::SinksChanged(sinks)).is_err() {
                    break;
                }
            }
        });

        Ok(())
    }

    async fn stop_discovery(&self) -> Result<()> {
        if let Some(tx) = self.stop_watch.lock().await.take() {
            let _ = tx.send(());
        }
        self.sys.stop_find().await
    }

    async fn list_sinks(&self) -> Result<Vec<SinkInfo>> {
        self.sys.list_peers().await
    }

    async fn request_pin(&self, sink_id: &str) -> Result<()> {
        self.sys.request_pin(sink_id).await
    }

    async fn connect(
        &self,
        sink_id: &str,
        params: ConnectParams<'_>,
        events: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<(MediaTarget, mpsc::UnboundedReceiver<MediaControl>)> {
        if let Some(tx) = self.stop_watch.lock().await.take() {
            let _ = tx.send(());
        }
        let _ = events.send(BackendEvent::StageUpdate("Connecting Wi-Fi Direct".into()));

        // Start RTSP listener BEFORE/CONCURRENTLY with P2P activation so we don't miss sink connect
        let rtsp_events = events.clone();
        let audio = params.audio;
        let touch = params.touch;
        let crop = params.crop;
        let touch_output = params.touch_output.map(str::to_string);
        let mut rtsp_guard = AbortOnDrop(Some(tokio::spawn(async move {
            rtsp::accept_and_negotiate(audio, touch, crop, touch_output, rtsp_events).await
        })));

        self.sys.connect_p2p(sink_id, params.pin).await?;
        *self.connected.lock().await = true;
        tracing::info!("Miracast P2P connected; waiting for sink RTSP handshake on :7236");
        let _ = events.send(BackendEvent::StageUpdate("Waiting for RTSP handshake".into()));

        let rtsp_fut = rtsp_guard.take().expect("rtsp task present");
        let (session, ctrl_rx, teardown_tx) = rtsp_fut.await??;
        *self.teardown_tx.lock().await = Some(teardown_tx);
        Ok((
            MediaTarget::RtpUdp {
                peer_ip: session.peer_ip,
                rtp_port: session.rtp_port,
                width: session.width,
                height: session.height,
                fps: session.fps,
                audio,
            },
            ctrl_rx,
        ))
    }

    async fn disconnect(&self) -> Result<()> {
        if let Some(tx) = self.teardown_tx.lock().await.take() {
            let _ = tx.send(());
            tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        }
        if std::mem::take(&mut *self.connected.lock().await) {
            self.sys.deactivate().await?;
        }
        Ok(())
    }
}
