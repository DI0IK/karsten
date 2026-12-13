use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};

use crate::sysd::ipc::{SysP2pEvent, SysRequest, SysResponse, sysd_socket_path};
use crate::types::SinkInfo;

pub struct SysP2pClient;

impl SysP2pClient {
    pub fn new() -> Self {
        Self
    }

    async fn connect_with_retry() -> Result<UnixStream> {
        let path = sysd_socket_path();
        let mut last_err = None;
        for _ in 0..10 {
            match UnixStream::connect(&path).await {
                Ok(s) => return Ok(s),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("Failed to connect to karsten-sysd at {}", path.display())
                    });
                }
            }
        }
        Err(last_err.unwrap()).with_context(|| {
            format!("Failed to connect to karsten-sysd at {}", path.display())
        })
    }

    async fn call(&self, req: &SysRequest) -> Result<SysResponse> {
        let mut stream = Self::connect_with_retry().await?;
        let mut line = serde_json::to_string(req)?;
        line.push('\n');
        stream.write_all(line.as_bytes()).await?;
        stream.flush().await?;

        let mut reader = BufReader::new(stream);
        let mut resp_line = String::new();
        if reader.read_line(&mut resp_line).await? == 0 {
            bail!("karsten-sysd closed connection");
        }
        let resp: SysResponse = serde_json::from_str(resp_line.trim())?;
        if let SysResponse::Error { message } = &resp {
            bail!("karsten-sysd: {message}");
        }
        Ok(resp)
    }

    pub async fn start_find(&self) -> Result<()> {
        self.call(&SysRequest::StartP2pFind).await?;
        Ok(())
    }

    pub async fn stop_find(&self) -> Result<()> {
        self.call(&SysRequest::StopP2pFind).await?;
        Ok(())
    }

    pub async fn list_peers(&self) -> Result<Vec<SinkInfo>> {
        match self.call(&SysRequest::ListP2pPeers).await? {
            SysResponse::Peers { peers } => Ok(peers),
            other => bail!("Unexpected sysd response: {other:?}"),
        }
    }

    pub async fn request_pin(&self, sink_id: &str) -> Result<()> {
        self.call(&SysRequest::RequestP2pPin {
            sink_id: sink_id.to_string(),
        })
        .await?;
        Ok(())
    }

    pub async fn connect_p2p(&self, sink_id: &str, pin: Option<&str>) -> Result<()> {
        match self
            .call(&SysRequest::ConnectP2pSource {
                sink_id: sink_id.to_string(),
                pin: pin.map(str::to_string),
            })
            .await?
        {
            SysResponse::SourceConnected { .. } => Ok(()),
            other => bail!("Unexpected sysd response: {other:?}"),
        }
    }

    pub async fn deactivate(&self) -> Result<()> {
        self.call(&SysRequest::DisconnectP2pSource).await?;
        Ok(())
    }

    pub async fn watch_peers(
        &self,
        tx: mpsc::UnboundedSender<Vec<SinkInfo>>,
        mut stop_rx: oneshot::Receiver<()>,
    ) {
        let path = sysd_socket_path();
        let Ok(mut stream) = UnixStream::connect(&path).await else {
            return;
        };
        let Ok(mut req) = serde_json::to_string(&SysRequest::SubscribeP2p) else {
            return;
        };
        req.push('\n');
        if stream.write_all(req.as_bytes()).await.is_err() {
            return;
        }
        let mut reader = BufReader::new(stream);
        let mut ack = String::new();
        let _ = reader.read_line(&mut ack).await;

        let mut line = String::new();
        loop {
            line.clear();
            tokio::select! {
                _ = &mut stop_rx => break,
                res = reader.read_line(&mut line) => {
                    let Ok(n) = res else { break; };
                    if n == 0 { break; }
                    if let Ok(SysResponse::Event { event: SysP2pEvent::PeersUpdated { peers } }) =
                        serde_json::from_str(line.trim())
                        && tx.send(peers).is_err()
                    {
                        break;
                    }
                }
            }
        }
    }
}

impl Default for SysP2pClient {
    fn default() -> Self {
        Self::new()
    }
}
