use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use anyhow::{Context, Result};
use pipewire as pw;
use pw::spa;
use spa::param::audio::{AudioFormat, AudioInfoRaw};
use tracing::{debug, info, warn};

pub const AUDIO_SAMPLE_RATE: u32 = 48_000;
pub const AUDIO_CHANNELS: u32 = 2;

/// Thread-safe ring buffer of interleaved f32le stereo samples at 48 kHz.
pub type SharedAudioBuffer = Arc<Mutex<VecDeque<f32>>>;

pub struct PipeWireAudioCapture {
    pub samples: SharedAudioBuffer,
    stop: Arc<AtomicBool>,
    quit_tx: Option<pw::channel::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PipeWireAudioCapture {
    pub fn start() -> Result<Self> {
        pw::init();
        let samples: SharedAudioBuffer = Arc::new(Mutex::new(VecDeque::with_capacity(
            (AUDIO_SAMPLE_RATE as usize) * (AUDIO_CHANNELS as usize),
        )));
        let stop = Arc::new(AtomicBool::new(false));
        let (quit_tx, quit_rx) = pw::channel::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<()>>();

        let samples_t = Arc::clone(&samples);
        let stop_t = Arc::clone(&stop);

        let thread = std::thread::Builder::new()
            .name("karsten-pw-audio".into())
            .spawn(move || {
                if let Err(e) = run_pw_audio_loop(samples_t, stop_t, quit_rx, ready_tx) {
                    warn!("PipeWire audio capture exited: {e:#}");
                }
            })
            .context("Failed to spawn PipeWire audio thread")?;

        match ready_rx.recv_timeout(std::time::Duration::from_secs(3)) {
            Ok(Ok(())) => Ok(Self {
                samples,
                stop,
                quit_tx: Some(quit_tx),
                thread: Some(thread),
            }),
            Ok(Err(e)) => {
                let _ = quit_tx.send(());
                let _ = thread.join();
                Err(e)
            }
            Err(_) => {
                stop.store(true, Ordering::Release);
                let _ = quit_tx.send(());
                let _ = thread.join();
                Err(anyhow::anyhow!("Timed out starting PipeWire audio capture"))
            }
        }
    }

    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(tx) = self.quit_tx.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for PipeWireAudioCapture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(tx) = self.quit_tx.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn run_pw_audio_loop(
    samples_buf: SharedAudioBuffer,
    stop: Arc<AtomicBool>,
    quit_rx: pw::channel::Receiver<()>,
    ready_tx: std::sync::mpsc::Sender<Result<()>>,
) -> Result<()> {
    pw::init();

    let mainloop = pw::main_loop::MainLoopRc::new(None).context("PipeWire audio MainLoop failed")?;
    let context = pw::context::ContextRc::new(&mainloop, None).context("PipeWire audio Context failed")?;
    let core = context.connect_rc(None).context("PipeWire audio connect failed")?;

    let mainloop_quit = mainloop.clone();
    let _quit_listener = quit_rx.attach(mainloop.loop_(), move |_| {
        mainloop_quit.quit();
    });

    let props = pw::properties::properties! {
        *pw::keys::MEDIA_TYPE => "Audio",
        *pw::keys::MEDIA_CATEGORY => "Capture",
        *pw::keys::MEDIA_ROLE => "Screen",
        *pw::keys::STREAM_CAPTURE_SINK => "true",
    };

    let stream = pw::stream::StreamRc::new(core, "karsten-audio-capture", props)
        .context("Failed to create PipeWire audio stream")?;

    let mainloop_weak = mainloop.downgrade();
    let stop_cb = Arc::clone(&stop);

    let _listener = stream
        .add_local_listener_with_user_data(())
        .state_changed(move |_, _, old, new| {
            debug!("PipeWire audio stream state: {old:?} -> {new:?}");
            if (matches!(new, pw::stream::StreamState::Error(_)) || stop_cb.load(Ordering::Relaxed))
                && let Some(ml) = mainloop_weak.upgrade() {
                    ml.quit();
                }
        })
        .process(move |stream, _| {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            if let Some(mut buf) = stream.dequeue_buffer() {
                let datas = buf.datas_mut();
                if let Some(data) = datas.first_mut() {
                    let offset = data.chunk().offset() as usize;
                    let size = data.chunk().size() as usize;
                    if size >= 4
                        && let Some(slice) = data.data() {
                            let start = offset.min(slice.len());
                            let end = start.saturating_add(size).min(slice.len());
                            let valid = &slice[start..end];
                            let floats: Vec<f32> = valid
                                .as_chunks::<4>().0.iter()
                                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                                .collect();
                            if !floats.is_empty()
                                && let Ok(mut q) = samples_buf.try_lock() {
                                    // Cap buffer at ~500ms, dropping whole stereo frames.
                                    let ch = AUDIO_CHANNELS as usize;
                                    let max_samples = (AUDIO_SAMPLE_RATE as usize) * ch / 2;
                                    let excess = (q.len() + floats.len()).saturating_sub(max_samples);
                                    let drop_n = ((excess + ch - 1) / ch * ch).min(q.len());
                                    q.drain(..drop_n);
                                    q.extend(floats);
                                }
                        }
                }
            }
        })
        .register()
        .context("Failed to register PipeWire audio listener")?;

    let mut audio_info = AudioInfoRaw::new();
    audio_info.set_format(AudioFormat::F32LE);
    audio_info.set_rate(AUDIO_SAMPLE_RATE);
    audio_info.set_channels(AUDIO_CHANNELS);

    let obj = spa::pod::Object {
        type_: spa::utils::SpaTypes::ObjectParamFormat.as_raw(),
        id: spa::param::ParamType::EnumFormat.as_raw(),
        properties: audio_info.into(),
    };
    let values: Vec<u8> = spa::pod::serialize::PodSerializer::serialize(
        std::io::Cursor::new(Vec::new()),
        &spa::pod::Value::Object(obj),
    )
    .map_err(|e| anyhow::anyhow!("SPA audio pod serialize error: {e:?}"))?
    .0
    .into_inner();

    let mut params = [spa::pod::Pod::from_bytes(&values)
        .ok_or_else(|| anyhow::anyhow!("Invalid SPA audio pod"))?];

    stream
        .connect(
            spa::utils::Direction::Input,
            None,
            pw::stream::StreamFlags::AUTOCONNECT
                | pw::stream::StreamFlags::MAP_BUFFERS
                | pw::stream::StreamFlags::RT_PROCESS,
            &mut params,
        )
        .context("Failed to connect PipeWire audio stream")?;

    info!("PipeWire audio capture started (48kHz stereo f32le)");
    let _ = ready_tx.send(Ok(()));
    mainloop.run();
    Ok(())
}
