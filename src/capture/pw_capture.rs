use std::os::fd::OwnedFd;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use anyhow::{Context, Result, anyhow};
use pipewire as pw;
use pw::properties::properties;
use pw::spa::param::format::{MediaSubtype, MediaType};
use pw::spa::param::format_utils;
use pw::spa::param::video::VideoFormat;
use pw::spa::pod::Pod;
use pw::spa::pod::serialize::PodSerializer;
use pw::spa::utils::Direction;
use tracing::{debug, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapturePixelFormat {
    Bgra,
    Rgba,
}

#[derive(Debug, Clone)]
pub struct RawFrame {
    pub width: u32,
    pub height: u32,
    pub stride: u32,
    pub format: CapturePixelFormat,
    pub data: Vec<u8>,
    pub seq: u64,
}

pub type SharedFrame = Arc<Mutex<Option<RawFrame>>>;

pub struct PipeWireCapture {
    pub latest_frame: SharedFrame,
    quit_tx: Option<pw::channel::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PipeWireCapture {
    pub fn start(pipewire_fd: OwnedFd, node_id: u32) -> Result<Self> {
        pw::init();
        let latest_frame: SharedFrame = Arc::new(Mutex::new(None));
        let frame_out = Arc::clone(&latest_frame);
        let (quit_tx, quit_rx) = pw::channel::channel::<()>();

        let thread = std::thread::Builder::new()
            .name("karsten-pw".into())
            .spawn(move || {
                if let Err(e) = run_pipewire_loop(pipewire_fd, node_id, frame_out, quit_rx) {
                    warn!("PipeWire capture loop exited with error: {e:#}");
                }
            })
            .context("Failed to spawn PipeWire capture thread")?;

        Ok(Self {
            latest_frame,
            quit_tx: Some(quit_tx),
            thread: Some(thread),
        })
    }

    pub fn stop(mut self) {
        if let Some(tx) = self.quit_tx.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for PipeWireCapture {
    fn drop(&mut self) {
        if let Some(tx) = self.quit_tx.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[derive(Default)]
struct StreamState {
    width: u32,
    height: u32,
    format: Option<CapturePixelFormat>,
    seq: u64,
}

fn run_pipewire_loop(
    pipewire_fd: OwnedFd,
    node_id: u32,
    frame_out: SharedFrame,
    quit_rx: pw::channel::Receiver<()>,
) -> Result<()> {
    let mainloop = pw::main_loop::MainLoopRc::new(None)
        .map_err(|e| anyhow!("Failed to create PipeWire MainLoop: {e:?}"))?;
    let context = pw::context::ContextRc::new(&mainloop, None)
        .map_err(|e| anyhow!("Failed to create PipeWire Context: {e:?}"))?;
    let core = context
        .connect_fd_rc(pipewire_fd, None)
        .map_err(|e| anyhow!("Failed to connect PipeWire core FD: {e:?}"))?;

    let mainloop_quit = mainloop.clone();
    let _quit_listener = quit_rx.attach(mainloop.loop_(), move |_| {
        mainloop_quit.quit();
    });

    let stream = pw::stream::StreamRc::new(
        core,
        "karsten-capture",
        properties! {
            *pw::keys::MEDIA_TYPE => "Video",
            *pw::keys::MEDIA_CATEGORY => "Capture",
            *pw::keys::MEDIA_ROLE => "Screen",
        },
    )
    .map_err(|e| anyhow!("Failed to create PipeWire Stream: {e:?}"))?;

    let state = StreamState::default();
    let _listener = stream
        .add_local_listener_with_user_data(state)
        .state_changed(|_, _, old, new| {
            debug!("PipeWire stream state: {old:?} -> {new:?}");
        })
        .param_changed(|_, st, id, param| {
            let Some(param) = param else { return };
            if id != pw::spa::param::ParamType::Format.as_raw() {
                return;
            }
            let Ok((media_type, media_subtype)) = format_utils::parse_format(param) else {
                return;
            };
            if media_type != MediaType::Video || media_subtype != MediaSubtype::Raw {
                return;
            }
            let mut info = pw::spa::param::video::VideoInfoRaw::new();
            if info.parse(param).is_ok() {
                let sz = info.size();
                st.width = sz.width;
                st.height = sz.height;
                st.format = match info.format() {
                    VideoFormat::BGRA | VideoFormat::BGRx => Some(CapturePixelFormat::Bgra),
                    VideoFormat::RGBA | VideoFormat::RGBx => Some(CapturePixelFormat::Rgba),
                    other => {
                        warn!("Unsupported PipeWire video format: {other:?}");
                        None
                    }
                };
                info!(
                    "PipeWire negotiated {}x{} ({:?})",
                    st.width,
                    st.height,
                    info.format()
                );
            }
        })
        .process(move |stream, st| {
            let Some(mut buffer) = stream.dequeue_buffer() else {
                return;
            };
            let (Some(fmt), w, h) = (st.format, st.width, st.height) else {
                return;
            };
            if w == 0 || h == 0 {
                return;
            }
            let datas = buffer.datas_mut();
            if datas.is_empty() {
                return;
            }
            let stride = datas[0].chunk().stride().max((w * 4) as i32) as u32;
            let offset = datas[0].chunk().offset() as usize;
            let size = datas[0].chunk().size() as usize;
            if let Some(slice) = datas[0].data() {
                let start = offset.min(slice.len());
                let end = start.saturating_add(size).min(slice.len());
                let valid = &slice[start..end];
                let Some(needed) = (stride as usize).checked_mul(h as usize) else {
                    return;
                };
                if valid.len() >= needed && needed > 0 {
                    st.seq = st.seq.wrapping_add(1);
                    if let Ok(mut guard) = frame_out.lock() {
                        match &mut *guard {
                            Some(existing)
                                if existing.width == w
                                    && existing.height == h
                                    && existing.stride == stride
                                    && existing.format == fmt
                                    && existing.data.len() == needed =>
                            {
                                existing.data.copy_from_slice(&valid[..needed]);
                                existing.seq = st.seq;
                            }
                            slot => {
                                *slot = Some(RawFrame {
                                    width: w,
                                    height: h,
                                    stride,
                                    format: fmt,
                                    data: valid[..needed].to_vec(),
                                    seq: st.seq,
                                });
                            }
                        }
                    }
                }
            }
        })
        .register()
        .map_err(|e| anyhow!("Failed to register PipeWire listener: {e:?}"))?;

    let mut pod_buf = Vec::new();
    let obj = pw::spa::pod::object!(
        pw::spa::utils::SpaTypes::ObjectParamFormat,
        pw::spa::param::ParamType::EnumFormat,
        pw::spa::pod::property!(
            pw::spa::param::format::FormatProperties::MediaType,
            Id,
            MediaType::Video
        ),
        pw::spa::pod::property!(
            pw::spa::param::format::FormatProperties::MediaSubtype,
            Id,
            MediaSubtype::Raw
        ),
        pw::spa::pod::property!(
            pw::spa::param::format::FormatProperties::VideoFormat,
            Choice,
            Enum,
            Id,
            VideoFormat::BGRx,
            VideoFormat::BGRA,
            VideoFormat::BGRx,
            VideoFormat::RGBx,
            VideoFormat::RGBA
        ),
        pw::spa::pod::property!(
            pw::spa::param::format::FormatProperties::VideoSize,
            Choice,
            Range,
            Rectangle,
            pw::spa::utils::Rectangle { width: 1920, height: 1080 },
            pw::spa::utils::Rectangle { width: 1, height: 1 },
            pw::spa::utils::Rectangle { width: 8192, height: 8192 }
        ),
        pw::spa::pod::property!(
            pw::spa::param::format::FormatProperties::VideoFramerate,
            Choice,
            Range,
            Fraction,
            pw::spa::utils::Fraction { num: 30, denom: 1 },
            pw::spa::utils::Fraction { num: 0, denom: 1 },
            pw::spa::utils::Fraction { num: 120, denom: 1 }
        ),
    );
    PodSerializer::serialize(std::io::Cursor::new(&mut pod_buf), &pw::spa::pod::Value::Object(obj))
        .map_err(|e| anyhow!("Failed to serialize PipeWire format pod: {e:?}"))?;

    let pod = Pod::from_bytes(&pod_buf).context("Invalid PipeWire format pod")?;
    let mut params = [pod];

    stream
        .connect(
            Direction::Input,
            Some(node_id),
            pw::stream::StreamFlags::AUTOCONNECT | pw::stream::StreamFlags::MAP_BUFFERS,
            &mut params,
        )
        .map_err(|e| anyhow!("Failed to connect PipeWire stream to node {node_id}: {e:?}"))?;

    mainloop.run();
    Ok(())
}
