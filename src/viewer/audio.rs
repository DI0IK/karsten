use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use anyhow::{Context, Result};
use pipewire as pw;
use pw::spa;
use spa::param::audio::{AudioFormat, AudioInfoRaw};
use tracing::{debug, info, warn};

pub const PLAYBACK_SAMPLE_RATE: u32 = 48_000;
pub const PLAYBACK_CHANNELS: u32 = 2;
/// 50 ms jitter buffer prefill before starting/resuming playback.
const PREFILL_FLOATS: usize = (PLAYBACK_SAMPLE_RATE as usize / 20) * (PLAYBACK_CHANNELS as usize);

pub type SharedPlaybackBuffer = Arc<Mutex<VecDeque<f32>>>;

pub struct PipeWireAudioPlayback {
    pub samples: SharedPlaybackBuffer,
    stop: Arc<AtomicBool>,
    quit_tx: Option<pw::channel::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PipeWireAudioPlayback {
    pub fn start() -> Result<Self> {
        pw::init();
        let samples: SharedPlaybackBuffer = Arc::new(Mutex::new(VecDeque::with_capacity(
            (PLAYBACK_SAMPLE_RATE as usize) * (PLAYBACK_CHANNELS as usize),
        )));
        let stop = Arc::new(AtomicBool::new(false));
        let (quit_tx, quit_rx) = pw::channel::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<()>>();

        let samples_t = Arc::clone(&samples);
        let stop_t = Arc::clone(&stop);

        let thread = std::thread::Builder::new()
            .name("karsten-pw-playback".into())
            .spawn(move || {
                if let Err(e) = run_pw_playback_loop(samples_t, stop_t, quit_rx, ready_tx) {
                    warn!("PipeWire audio playback exited: {e:#}");
                }
            })
            .context("Failed to spawn PipeWire playback thread")?;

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
                anyhow::bail!("Timed out starting PipeWire audio playback")
            }
        }
    }

    pub fn stop(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(tx) = self.quit_tx.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for PipeWireAudioPlayback {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

fn run_pw_playback_loop(
    samples: SharedPlaybackBuffer,
    stop: Arc<AtomicBool>,
    quit_rx: pw::channel::Receiver<()>,
    ready_tx: std::sync::mpsc::Sender<Result<()>>,
) -> Result<()> {
    let mainloop = pw::main_loop::MainLoopRc::new(None)?;
    let context = pw::context::ContextRc::new(&mainloop, None)?;
    let core = context.connect_rc(None)?;

    let mainloop_quit = mainloop.clone();
    let _quit_watch = quit_rx.attach(mainloop.loop_(), move |_| {
        mainloop_quit.quit();
    });

    let props = pw::properties::properties! {
        *pw::keys::MEDIA_TYPE => "Audio",
        *pw::keys::MEDIA_CATEGORY => "Playback",
        *pw::keys::MEDIA_ROLE => "Movie",
        *pw::keys::NODE_NAME => "karsten-viewer",
    };

    let stream = pw::stream::StreamRc::new(core, "karsten-viewer-audio", props)?;
    let mut ready_tx = Some(ready_tx);
    let mut primed = false;

    let _listener = stream
        .add_local_listener_with_user_data(())
        .state_changed(move |_, _, _old, new| {
            debug!("PipeWire playback stream state -> {new:?}");
            if matches!(new, pw::stream::StreamState::Streaming) {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Ok(()));
                }
            } else if let pw::stream::StreamState::Error(err) = new {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err(anyhow::anyhow!("PipeWire playback error: {err}")));
                }
            }
        })
        .process(move |stream, _| {
            if stop.load(Ordering::Acquire) {
                return;
            }
            let Some(mut buf) = stream.dequeue_buffer() else {
                return;
            };
            let datas = buf.datas_mut();
            let Some(data) = datas.first_mut() else {
                return;
            };
            let Some(slice) = data.data() else {
                return;
            };
            let max_floats = slice.len() / std::mem::size_of::<f32>();
            let frames = max_floats / (PLAYBACK_CHANNELS as usize);
            let float_count = frames * (PLAYBACK_CHANNELS as usize);
            let byte_len = float_count * std::mem::size_of::<f32>();

            let mut written = 0usize;
            if let Ok(mut q) = samples.try_lock() {
                if !primed {
                    if q.len() >= PREFILL_FLOATS {
                        primed = true;
                    }
                }
                if primed {
                    let avail = q.len().min(float_count);
                    for (i, sample) in q.drain(..avail).enumerate() {
                        let off = i * 4;
                        slice[off..off + 4].copy_from_slice(&sample.to_le_bytes());
                    }
                    written = avail * 4;
                    if q.is_empty() && avail < float_count {
                        primed = false;
                    }
                }
            }
            if written < byte_len {
                slice[written..byte_len].fill(0);
            }
            let chunk = data.chunk_mut();
            *chunk.offset_mut() = 0;
            *chunk.stride_mut() = (PLAYBACK_CHANNELS * 4) as i32;
            *chunk.size_mut() = byte_len as u32;
        })
        .register()?;

    let mut audio_info = AudioInfoRaw::new();
    audio_info.set_format(AudioFormat::F32LE);
    audio_info.set_rate(PLAYBACK_SAMPLE_RATE);
    audio_info.set_channels(PLAYBACK_CHANNELS);

    let pod_bytes = pw::spa::pod::serialize::PodSerializer::serialize(
        std::io::Cursor::new(Vec::new()),
        &pw::spa::pod::Value::Object(pw::spa::pod::Object {
            type_: spa::sys::SPA_TYPE_OBJECT_Format,
            id: spa::sys::SPA_PARAM_EnumFormat,
            properties: audio_info.into(),
        }),
    )?
    .0
    .into_inner();

    let mut params = [spa::pod::Pod::from_bytes(&pod_bytes).unwrap()];
    stream.connect(
        spa::utils::Direction::Output,
        None,
        pw::stream::StreamFlags::AUTOCONNECT
            | pw::stream::StreamFlags::MAP_BUFFERS
            | pw::stream::StreamFlags::RT_PROCESS,
        &mut params,
    )?;

    info!("PipeWire audio playback started (48kHz stereo f32le)");
    mainloop.run();
    Ok(())
}
