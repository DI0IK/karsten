use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::{JoinHandle, Thread};

use anyhow::{Context, Result};
use pipewire as pw;
use pw::spa;
use spa::param::audio::{AudioFormat, AudioInfoRaw};
use tracing::{debug, info, warn};

use crate::media::audio_ring::{AudioRingConsumer, AudioRingProducer, spsc_ring};

pub const AUDIO_SAMPLE_RATE: u32 = 48_000;
pub const AUDIO_CHANNELS: u32 = 2;

/// Ring buffer capacity (~1.36 s at 48 kHz stereo when rounded to power of two).
const CAPTURE_RING_MIN_FLOATS: usize = (AUDIO_SAMPLE_RATE as usize) * (AUDIO_CHANNELS as usize);
const WAKE_THRESHOLD_FLOATS: usize = 1024 * (AUDIO_CHANNELS as usize);

pub struct AudioCaptureInput {
    pub consumer: AudioRingConsumer,
    pub wake_thread: Arc<OnceLock<Thread>>,
}

pub struct PipeWireAudioCapture {
    consumer: Option<AudioRingConsumer>,
    wake_thread: Arc<OnceLock<Thread>>,
    stop: Arc<AtomicBool>,
    quit_tx: Option<pw::channel::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PipeWireAudioCapture {
    pub fn start() -> Result<Self> {
        pw::init();
        let (producer, consumer) = spsc_ring(CAPTURE_RING_MIN_FLOATS);
        let wake_thread = Arc::new(OnceLock::new());
        let stop = Arc::new(AtomicBool::new(false));
        let (quit_tx, quit_rx) = pw::channel::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<()>>();

        let wake_t = Arc::clone(&wake_thread);
        let stop_t = Arc::clone(&stop);

        let thread = std::thread::Builder::new()
            .name("karsten-pw-audio".into())
            .spawn(move || {
                if let Err(e) = run_pw_audio_loop(producer, wake_t, stop_t, quit_rx, ready_tx) {
                    warn!("PipeWire audio capture exited: {e:#}");
                }
            })
            .context("Failed to spawn PipeWire audio thread")?;

        match ready_rx.recv_timeout(std::time::Duration::from_secs(3)) {
            Ok(Ok(())) => Ok(Self {
                consumer: Some(consumer),
                wake_thread,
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

    pub fn take_input(&mut self) -> Option<AudioCaptureInput> {
        self.consumer.take().map(|consumer| AudioCaptureInput {
            consumer,
            wake_thread: Arc::clone(&self.wake_thread),
        })
    }

    pub fn stop(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.wake_thread.get() {
            t.unpark();
        }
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
        self.stop_inner();
    }
}

fn run_pw_audio_loop(
    mut producer: AudioRingProducer,
    wake_thread: Arc<OnceLock<Thread>>,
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
        *pw::keys::NODE_LATENCY => "512/48000",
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
                && let Some(ml) = mainloop_weak.upgrade()
            {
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
                    let frame_bytes = (AUDIO_CHANNELS as usize) * std::mem::size_of::<f32>();
                    if size >= frame_bytes
                        && let Some(slice) = data.data()
                    {
                        let start = offset.min(slice.len());
                        let end = start.saturating_add(size).min(slice.len());
                        let valid_len = ((end - start) / frame_bytes) * frame_bytes;
                        let valid = &slice[start..start + valid_len];

                        let mut stack = [0.0f32; 512];
                        let mut idx = 0usize;
                        for c in valid.as_chunks::<4>().0 {
                            stack[idx] = f32::from_le_bytes(*c);
                            idx += 1;
                            if idx == stack.len() {
                                producer.push_slice(&stack[..idx]);
                                idx = 0;
                            }
                        }
                        if idx > 0 {
                            producer.push_slice(&stack[..idx]);
                        }

                        if producer.available_read() >= WAKE_THRESHOLD_FLOATS
                            && let Some(t) = wake_thread.get()
                        {
                            t.unpark();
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
