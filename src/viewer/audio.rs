use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use anyhow::{Context, Result};
use pipewire as pw;
use pw::spa;
use spa::param::audio::{AudioFormat, AudioInfoRaw};
use tracing::{debug, info, warn};

use crate::media::audio_ring::{AudioRingConsumer, AudioRingProducer, spsc_ring};

pub const PLAYBACK_SAMPLE_RATE: u32 = 48_000;
pub const PLAYBACK_CHANNELS: u32 = 2;

/// Target jitter buffer fill: 50 ms at 48 kHz.
const TARGET_FILL_FRAMES: usize = PLAYBACK_SAMPLE_RATE as usize / 20;
/// Hard ceiling (250 ms) above which excess frames are skipped with a short fade-in.
const MAX_LATENCY_FRAMES: usize = PLAYBACK_SAMPLE_RATE as usize / 4;
/// Ring buffer capacity (~1.36 s at 48 kHz stereo when rounded to power of two).
const PLAYBACK_RING_MIN_FLOATS: usize = (PLAYBACK_SAMPLE_RATE as usize) * (PLAYBACK_CHANNELS as usize);
const FADE_FRAMES: usize = 64;

pub struct PipeWireAudioPlayback {
    producer: Option<AudioRingProducer>,
    stop: Arc<AtomicBool>,
    quit_tx: Option<pw::channel::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PipeWireAudioPlayback {
    pub fn start() -> Result<Self> {
        pw::init();
        let (producer, consumer) = spsc_ring(PLAYBACK_RING_MIN_FLOATS);
        let stop = Arc::new(AtomicBool::new(false));
        let (quit_tx, quit_rx) = pw::channel::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<()>>();

        let stop_t = Arc::clone(&stop);

        let thread = std::thread::Builder::new()
            .name("karsten-pw-playback".into())
            .spawn(move || {
                if let Err(e) = run_pw_playback_loop(consumer, stop_t, quit_rx, ready_tx) {
                    warn!("PipeWire audio playback exited: {e:#}");
                }
            })
            .context("Failed to spawn PipeWire playback thread")?;

        match ready_rx.recv_timeout(std::time::Duration::from_secs(3)) {
            Ok(Ok(())) => Ok(Self {
                producer: Some(producer),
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

    pub fn take_producer(&mut self) -> Option<AudioRingProducer> {
        self.producer.take()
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

struct PlaybackResampler {
    primed: bool,
    have_pair: bool,
    cur_frame: [f32; 2],
    next_frame: [f32; 2],
    phase: f64,
    pi_integral: f64,
    fade_in_rem: usize,
}

impl PlaybackResampler {
    fn new() -> Self {
        Self {
            primed: false,
            have_pair: false,
            cur_frame: [0.0; 2],
            next_frame: [0.0; 2],
            phase: 0.0,
            pi_integral: 0.0,
            fade_in_rem: 0,
        }
    }

    fn reset_underrun(&mut self) {
        self.primed = false;
        self.have_pair = false;
        self.phase = 0.0;
        self.pi_integral = 0.0;
    }

    fn fill_bytes(&mut self, consumer: &mut AudioRingConsumer, slice: &mut [u8], out_frames: usize) {
        let byte_len = out_frames * (PLAYBACK_CHANNELS as usize) * std::mem::size_of::<f32>();
        let avail_frames = consumer.available_read() / (PLAYBACK_CHANNELS as usize);
        let target_frames = TARGET_FILL_FRAMES.max(out_frames * 2);

        if !self.primed {
            if avail_frames >= target_frames {
                self.primed = true;
                self.have_pair = false;
                self.phase = 0.0;
                self.pi_integral = 0.0;
                self.fade_in_rem = FADE_FRAMES;
            } else {
                slice[..byte_len].fill(0);
                return;
            }
        }

        if avail_frames > MAX_LATENCY_FRAMES.max(target_frames * 2) {
            let drop_frames = avail_frames - target_frames;
            consumer.skip(drop_frames * (PLAYBACK_CHANNELS as usize));
            self.have_pair = false;
            self.phase = 0.0;
            self.pi_integral = 0.0;
            self.fade_in_rem = FADE_FRAMES;
        }

        let avail_after = consumer.available_read() / (PLAYBACK_CHANNELS as usize);
        let err = (avail_after as f64) - (target_frames as f64);
        self.pi_integral = (self.pi_integral + err * 1.0e-7).clamp(-0.005, 0.005);
        let ratio = (1.0 + err * 2.0e-6 + self.pi_integral).clamp(0.99, 1.01);

        if !self.have_pair {
            if !consumer.pop_exact(&mut self.cur_frame) || !consumer.pop_exact(&mut self.next_frame) {
                self.reset_underrun();
                slice[..byte_len].fill(0);
                return;
            }
            self.have_pair = true;
        }

        for i in 0..out_frames {
            while self.phase >= 1.0 {
                self.cur_frame = self.next_frame;
                if consumer.pop_exact(&mut self.next_frame) {
                    self.phase -= 1.0;
                } else {
                    // Smooth fade-out over up to FADE_FRAMES to prevent a hard click on underrun.
                    let rem = out_frames - i;
                    let fade_len = rem.min(FADE_FRAMES);
                    for j in 0..fade_len {
                        let gain = (fade_len - j) as f32 / (fade_len as f32 + 1.0);
                        write_stereo_frame(
                            slice,
                            i + j,
                            self.cur_frame[0] * gain,
                            self.cur_frame[1] * gain,
                        );
                    }
                    let zero_start = (i + fade_len) * (PLAYBACK_CHANNELS as usize) * 4;
                    slice[zero_start..byte_len].fill(0);
                    self.reset_underrun();
                    return;
                }
            }

            let t = self.phase as f32;
            let mut l = self.cur_frame[0] + (self.next_frame[0] - self.cur_frame[0]) * t;
            let mut r = self.cur_frame[1] + (self.next_frame[1] - self.cur_frame[1]) * t;

            if self.fade_in_rem > 0 {
                let gain = (FADE_FRAMES + 1 - self.fade_in_rem) as f32 / FADE_FRAMES as f32;
                l *= gain;
                r *= gain;
                self.fade_in_rem -= 1;
            }

            write_stereo_frame(slice, i, l, r);
            self.phase += ratio;
        }
    }
}

#[inline]
fn write_stereo_frame(slice: &mut [u8], frame_idx: usize, l: f32, r: f32) {
    let off = frame_idx * 8;
    slice[off..off + 4].copy_from_slice(&l.to_le_bytes());
    slice[off + 4..off + 8].copy_from_slice(&r.to_le_bytes());
}

fn run_pw_playback_loop(
    mut consumer: AudioRingConsumer,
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
        *pw::keys::NODE_LATENCY => "512/48000",
    };

    let stream = pw::stream::StreamRc::new(core, "karsten-viewer-audio", props)?;
    let mut ready_tx = Some(ready_tx);
    let mut resampler = PlaybackResampler::new();

    let _listener = stream
        .add_local_listener_with_user_data(())
        .state_changed(move |_, _, _old, new| {
            debug!("PipeWire playback stream state -> {new:?}");
            if matches!(new, pw::stream::StreamState::Streaming) {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Ok(()));
                }
            } else if let pw::stream::StreamState::Error(err) = new
                && let Some(tx) = ready_tx.take()
            {
                let _ = tx.send(Err(anyhow::anyhow!("PipeWire playback error: {err}")));
            }
        })
        .process(move |stream, _| {
            if stop.load(Ordering::Acquire) {
                return;
            }
            let Some(mut buf) = stream.dequeue_buffer() else {
                return;
            };
            let requested = buf.requested() as usize;
            let datas = buf.datas_mut();
            let Some(data) = datas.first_mut() else {
                return;
            };
            let Some(slice) = data.data() else {
                return;
            };
            let max_floats = slice.len() / std::mem::size_of::<f32>();
            let max_frames = max_floats / (PLAYBACK_CHANNELS as usize);
            let frames = if requested > 0 {
                requested.min(max_frames)
            } else {
                max_frames
            };
            let byte_len = frames * (PLAYBACK_CHANNELS as usize) * std::mem::size_of::<f32>();

            resampler.fill_bytes(&mut consumer, slice, frames);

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resampler_prefills_and_recovers_underrun_smoothly() {
        let (mut prod, mut cons) = spsc_ring(PLAYBACK_RING_MIN_FLOATS);
        let mut r = PlaybackResampler::new();
        let mut out = vec![0u8; 512 * 8];

        // Below prefill threshold -> outputs silence
        let partial = vec![0.5f32; (TARGET_FILL_FRAMES - 100) * 2];
        prod.push_slice(&partial);
        r.fill_bytes(&mut cons, &mut out, 512);
        assert!(out.iter().all(|&b| b == 0));
        assert!(!r.primed);

        // Reach prefill -> primes and outputs non-zero audio
        let top_up = vec![0.5f32; 200 * 2];
        prod.push_slice(&top_up);
        r.fill_bytes(&mut cons, &mut out, 512);
        assert!(r.primed);
        let last_sample = f32::from_le_bytes(out[out.len() - 4..].try_into().unwrap());
        assert!((last_sample - 0.5).abs() < 1e-4);

        // Drain to trigger underrun -> fades out rather than hard-dropping immediately
        while r.primed {
            r.fill_bytes(&mut cons, &mut out, 512);
        }
        assert!(!r.primed);
    }
}
