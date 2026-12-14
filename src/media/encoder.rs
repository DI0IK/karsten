use std::ffi::CString;
use std::ptr;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use ffmpeg_next as ffmpeg;
use ffmpeg::ffi;
use ffmpeg::format::Pixel;
use ffmpeg::software::scaling::{Context as SwsContext, Flags as SwsFlags};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::capture::pw_audio::{AUDIO_CHANNELS, AUDIO_SAMPLE_RATE, AudioCaptureInput};
use crate::capture::pw_capture::{CapturePixelFormat, RawFrame, SharedFrame};
use crate::media::fmp4_http::Fmp4Broadcaster;
use crate::media::fmp4_muxer::Fmp4Muxer;
use crate::media::ts_rtp::TsRtpSender;
use crate::protocol::AirPlayFrame;
use crate::types::CropRect;

pub enum EncodeTarget {
    RtpUdp {
        peer_ip: String,
        rtp_port: u16,
    },
    HttpFmp4 {
        broadcaster: Fmp4Broadcaster,
    },
    AirPlayMirror {
        frame_tx: mpsc::Sender<AirPlayFrame>,
    },
}

enum EncoderBackend {
    Vaapi {
        enc: ffmpeg::encoder::Video,
        hw_frames_ctx: *mut ffi::AVBufferRef,
        hw_device_ctx: *mut ffi::AVBufferRef,
    },
    Software {
        enc: ffmpeg::encoder::Video,
    },
}

impl Drop for EncoderBackend {
    fn drop(&mut self) {
        if let Self::Vaapi {
            hw_frames_ctx,
            hw_device_ctx,
            ..
        } = self
        {
            unsafe {
                if !(*hw_frames_ctx).is_null() {
                    ffi::av_buffer_unref(hw_frames_ctx);
                }
                if !(*hw_device_ctx).is_null() {
                    ffi::av_buffer_unref(hw_device_ctx);
                }
            }
        }
    }
}

/// Compute `(scaled_w, scaled_h, offset_x, offset_y)` to fit `(src_w, src_h)` inside
/// `(dst_w, dst_h)` preserving aspect ratio, with even dimensions/offsets for NV12.
pub fn fit_aspect_even(src_w: u32, src_h: u32, dst_w: u32, dst_h: u32) -> (u32, u32, u32, u32) {
    if src_w == 0 || src_h == 0 || dst_w == 0 || dst_h == 0 {
        return (dst_w, dst_h, 0, 0);
    }
    let (mut w, mut h) = if (src_w as u64) * (dst_h as u64) >= (dst_w as u64) * (src_h as u64) {
        let w = dst_w;
        let h = ((dst_w as u64 * src_h as u64) / src_w as u64) as u32;
        (w, h)
    } else {
        let h = dst_h;
        let w = ((dst_h as u64 * src_w as u64) / src_h as u64) as u32;
        (w, h)
    };
    w = (w & !1).max(2).min(dst_w);
    h = (h & !1).max(2).min(dst_h);
    let off_x = ((dst_w - w) / 2) & !1;
    let off_y = ((dst_h - h) / 2) & !1;
    (w, h, off_x, off_y)
}

#[allow(clippy::too_many_arguments)]
pub fn run_encode_loop(
    latest_frame: SharedFrame,
    audio_input: Option<AudioCaptureInput>,
    crop: Option<CropRect>,
    target: EncodeTarget,
    width: u32,
    height: u32,
    fps: u32,
    force_idr: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    encoder_name_tx: std::sync::mpsc::Sender<String>,
) {
    if let Err(e) = encode_loop_inner(
        latest_frame,
        audio_input,
        crop,
        target,
        width,
        height,
        fps,
        force_idr,
        stop,
        encoder_name_tx,
    ) {
        warn!("Encode loop exited with error: {e:#}");
    }
}

enum OutputSink {
    RtpUdp(TsRtpSender),
    HttpFmp4(Fmp4Muxer),
    AirPlayMirror(mpsc::Sender<AirPlayFrame>, u32, u32),
}

impl OutputSink {
    fn send_video(&mut self, annex_b: &[u8], pts_90k: u64, is_idr: bool) -> Result<()> {
        match self {
            Self::RtpUdp(s) => s.send_h264_access_unit(annex_b, pts_90k, is_idr),
            Self::HttpFmp4(m) => m.write_video_annex_b(annex_b, pts_90k, is_idr),
            Self::AirPlayMirror(tx, w, h) => {
                let (avcc, sps_pps) = annex_b_to_avcc(annex_b);
                let frame = AirPlayFrame::VideoAvcc {
                    data: avcc,
                    pts_us: pts_90k * 1000 / 90,
                    is_idr,
                    width: *w,
                    height: *h,
                    sps_pps,
                };
                let _ = tx.try_send(frame);
                Ok(())
            }
        }
    }

    fn send_audio(&mut self, raw_aac: &[u8], pts_90k: u64) -> Result<()> {
        match self {
            Self::RtpUdp(s) => {
                let adts = wrap_aac_adts(raw_aac);
                s.send_aac_adts_frame(&adts, pts_90k)
            }
            Self::HttpFmp4(m) => m.write_audio_aac(raw_aac, pts_90k),
            Self::AirPlayMirror(tx, _, _) => {
                let frame = AirPlayFrame::AudioAac {
                    data: raw_aac.to_vec(),
                    pts_us: pts_90k * 1000 / 90,
                };
                let _ = tx.try_send(frame);
                Ok(())
            }
        }
    }
}

struct SwsState {
    src_w: u32,
    src_h: u32,
    fmt: CapturePixelFormat,
    off_x: u32,
    off_y: u32,
    ctx: SwsContext,
}

#[allow(clippy::too_many_arguments)]
fn encode_loop_inner(
    latest_frame: SharedFrame,
    audio_input: Option<AudioCaptureInput>,
    crop: Option<CropRect>,
    target: EncodeTarget,
    width: u32,
    height: u32,
    fps: u32,
    force_idr: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    encoder_name_tx: std::sync::mpsc::Sender<String>,
) -> Result<()> {
    ffmpeg::init().context("Failed to initialize FFmpeg")?;

    let short_gop = matches!(target, EncodeTarget::HttpFmp4 { .. });
    let gop_size = if short_gop { fps * 2 } else { fps * 10 };

    let (mut backend, enc_name) = match open_vaapi_encoder(width, height, fps, gop_size) {
        Ok(b) => (b, "h264_vaapi".to_string()),
        Err(e) => {
            warn!("h264_vaapi unavailable ({e:#}), falling back to libx264");
            (open_x264_encoder(width, height, fps, gop_size)?, "libx264".to_string())
        }
    };
    let _ = encoder_name_tx.send(enc_name.clone());

    let audio_enabled = audio_input.is_some();
    let aac_enc = if audio_enabled {
        match open_aac_encoder() {
            Ok(enc) => Some(enc),
            Err(e) => {
                warn!("AAC encoder unavailable ({e:#}), continuing video-only");
                None
            }
        }
    } else {
        None
    };

    let sink = Arc::new(Mutex::new(match target {
        EncodeTarget::RtpUdp { peer_ip, rtp_port } => {
            info!("Started FFmpeg {enc_name} -> MPEG-TS/RTP to {peer_ip}:{rtp_port}");
            OutputSink::RtpUdp(TsRtpSender::connect(&peer_ip, rtp_port, aac_enc.is_some())?)
        }
        EncodeTarget::HttpFmp4 { broadcaster } => {
            info!("Started FFmpeg {enc_name} -> HTTP fMP4 stream");
            OutputSink::HttpFmp4(Fmp4Muxer::new(broadcaster, width, height, fps, aac_enc.is_some())?)
        }
        EncodeTarget::AirPlayMirror { frame_tx } => {
            info!("Started FFmpeg {enc_name} -> AirPlay mirror stream");
            OutputSink::AirPlayMirror(frame_tx, width, height)
        }
    }));

    let mut sws: Option<SwsState> = None;
    let mut nv12_frame = ffmpeg::frame::Video::new(Pixel::NV12, width, height);
    fill_nv12_black(&mut nv12_frame, width, height);

    let mut have_frame = false;
    let mut last_seq = 0u64;

    let frame_period = Duration::from_nanos(1_000_000_000 / fps.max(1) as u64);
    let keepalive_period = Duration::from_millis(100);
    let start = Instant::now();
    let mut next_tick = start;
    let mut last_sent = start - keepalive_period;
    let mut frame_idx: u64 = 0;

    let audio_thread = if let (Some(input), Some(a_enc)) = (audio_input, aac_enc) {
        let wake = Arc::clone(&input.wake_thread);
        let sink_a = Arc::clone(&sink);
        let stop_a = Arc::clone(&stop);
        let handle = std::thread::Builder::new()
            .name("karsten-audio-enc".into())
            .spawn(move || {
                if let Err(e) = run_audio_encode_loop(input, a_enc, sink_a, start, stop_a) {
                    warn!("Audio encode loop exited with error: {e:#}");
                }
            })
            .context("Failed to spawn audio encode thread")?;
        let _ = wake.set(handle.thread().clone());
        Some(handle)
    } else {
        None
    };

    // Per-second bottleneck telemetry
    let mut stat_window_start = Instant::now();
    let mut stat_frames: u64 = 0;
    let mut stat_pw_updates: u64 = 0;
    let mut stat_convert_us: u64 = 0;
    let mut stat_encode_us: u64 = 0;
    let mut stat_send_us: u64 = 0;
    let mut stat_bytes: u64 = 0;
    let mut stat_idrs: u64 = 0;

    while !stop.load(Ordering::Relaxed) {
        let maybe_raw: Option<RawFrame> = {
            let guard = latest_frame.lock().ok();
            guard.and_then(|g| {
                g.as_ref().and_then(|f| {
                    if f.seq != last_seq {
                        Some(f.clone())
                    } else {
                        None
                    }
                })
            })
        };

        let has_new_damage = maybe_raw.is_some();
        if let Some(raw) = maybe_raw {
            last_seq = raw.seq;
            stat_pw_updates += 1;
            let t0 = Instant::now();
            convert_to_nv12(&raw, crop, width, height, &mut sws, &mut nv12_frame)?;
            stat_convert_us += t0.elapsed().as_micros() as u64;
            have_frame = true;
        }

        let want_idr = force_idr.load(Ordering::Acquire) || frame_idx == 0;
        let should_send = have_frame
            && (has_new_damage || want_idr || last_sent.elapsed() >= keepalive_period);

        if should_send {
            let pts_90k = start.elapsed().as_micros() as u64 * 90 / 1000;
            let is_idr_req = force_idr.swap(false, Ordering::AcqRel) || frame_idx == 0;
            frame_idx += 1;
            last_sent = Instant::now();

            let (enc_us, recv_us, send_us, bytes, idrs) =
                encode_and_send(&mut backend, &mut nv12_frame, pts_90k, is_idr_req, &sink)?;
            stat_encode_us += enc_us + recv_us;
            stat_send_us += send_us;
            stat_bytes += bytes;
            stat_idrs += idrs;
            stat_frames += 1;
        }

        let elapsed = stat_window_start.elapsed();
        if elapsed >= Duration::from_secs(1) && stat_frames > 0 {
            let secs = elapsed.as_secs_f64();
            let avg_conv = (stat_convert_us as f64 / stat_pw_updates.max(1) as f64) / 1000.0;
            let avg_enc = (stat_encode_us as f64 / stat_frames as f64) / 1000.0;
            let avg_send = (stat_send_us as f64 / stat_frames as f64) / 1000.0;
            let kbps = (stat_bytes as f64 * 8.0) / secs / 1000.0;
            info!(
                "Perf ({stat_frames}f, pw_updates={stat_pw_updates}): convert={avg_conv:.2}ms encode={avg_enc:.2}ms send={avg_send:.2}ms bitrate={kbps:.0}kbps idrs={stat_idrs}"
            );
            stat_window_start = Instant::now();
            stat_frames = 0;
            stat_pw_updates = 0;
            stat_convert_us = 0;
            stat_encode_us = 0;
            stat_send_us = 0;
            stat_bytes = 0;
            stat_idrs = 0;
        }

        next_tick += frame_period;
        let now = Instant::now();
        if next_tick > now {
            std::thread::sleep(next_tick - now);
        } else {
            next_tick = now;
        }
    }

    if let Some(t) = audio_thread {
        t.thread().unpark();
        let _ = t.join();
    }

    Ok(())
}

fn fill_nv12_black(frame: &mut ffmpeg::frame::Video, width: u32, height: u32) {
    let y_stride = frame.stride(0);
    let y_plane = frame.data_mut(0);
    for row in 0..height as usize {
        let start = row * y_stride;
        if let Some(dst) = y_plane.get_mut(start..start + width as usize) {
            dst.fill(16);
        }
    }
    let uv_stride = frame.stride(1);
    let uv_plane = frame.data_mut(1);
    for row in 0..(height as usize / 2) {
        let start = row * uv_stride;
        if let Some(dst) = uv_plane.get_mut(start..start + width as usize) {
            dst.fill(128);
        }
    }
}

fn open_vaapi_encoder(width: u32, height: u32, fps: u32, gop_size: u32) -> Result<EncoderBackend> {
    let codec = ffmpeg::encoder::find_by_name("h264_vaapi")
        .ok_or_else(|| anyhow!("FFmpeg h264_vaapi codec not found"))?;

    let mut hw_device_ctx: *mut ffi::AVBufferRef = ptr::null_mut();
    let dev_path = CString::new("/dev/dri/renderD128")?;
    let ret = unsafe {
        ffi::av_hwdevice_ctx_create(
            &mut hw_device_ctx,
            ffi::AVHWDeviceType::AV_HWDEVICE_TYPE_VAAPI,
            dev_path.as_ptr(),
            ptr::null_mut(),
            0,
        )
    };
    if ret < 0 || hw_device_ctx.is_null() {
        anyhow::bail!("av_hwdevice_ctx_create(/dev/dri/renderD128) failed: {ret}");
    }

    let hw_frames_ctx = unsafe { ffi::av_hwframe_ctx_alloc(hw_device_ctx) };
    if hw_frames_ctx.is_null() {
        unsafe { ffi::av_buffer_unref(&mut hw_device_ctx) };
        anyhow::bail!("av_hwframe_ctx_alloc failed");
    }

    unsafe {
        let frames_ctx = &mut *((*hw_frames_ctx).data as *mut ffi::AVHWFramesContext);
        frames_ctx.format = ffi::AVPixelFormat::AV_PIX_FMT_VAAPI;
        frames_ctx.sw_format = ffi::AVPixelFormat::AV_PIX_FMT_NV12;
        frames_ctx.width = width as i32;
        frames_ctx.height = height as i32;
        frames_ctx.initial_pool_size = 4;
        let init_ret = ffi::av_hwframe_ctx_init(hw_frames_ctx);
        if init_ret < 0 {
            let mut f = hw_frames_ctx;
            let mut d = hw_device_ctx;
            ffi::av_buffer_unref(&mut f);
            ffi::av_buffer_unref(&mut d);
            anyhow::bail!("av_hwframe_ctx_init failed: {init_ret}");
        }
    }

    let mut ctx = ffmpeg::codec::context::Context::new_with_codec(codec);
    unsafe {
        let raw = ctx.as_mut_ptr();
        (*raw).width = width as i32;
        (*raw).height = height as i32;
        (*raw).time_base = ffi::AVRational { num: 1, den: 90_000 };
        (*raw).framerate = ffi::AVRational { num: fps as i32, den: 1 };
        (*raw).pix_fmt = ffi::AVPixelFormat::AV_PIX_FMT_VAAPI;
        (*raw).bit_rate = 4_500_000;
        (*raw).rc_max_rate = 4_500_000;
        (*raw).rc_buffer_size = 562_500;
        (*raw).gop_size = gop_size as i32;
        (*raw).max_b_frames = 0;
        (*raw).hw_frames_ctx = ffi::av_buffer_ref(hw_frames_ctx);
    }

    let mut opts = ffmpeg::Dictionary::new();
    opts.set("rc_mode", "CBR");
    opts.set("aud", "1");
    opts.set("profile", "high");

    let enc = ctx
        .encoder()
        .video()?
        .open_with(opts)
        .context("Failed to open h264_vaapi encoder")?;

    Ok(EncoderBackend::Vaapi {
        enc,
        hw_frames_ctx,
        hw_device_ctx,
    })
}

fn open_x264_encoder(width: u32, height: u32, fps: u32, gop_size: u32) -> Result<EncoderBackend> {
    let codec = ffmpeg::encoder::find_by_name("libx264")
        .or_else(|| ffmpeg::encoder::find(ffmpeg::codec::Id::H264))
        .ok_or_else(|| anyhow!("No software H.264 encoder found"))?;

    let mut ctx = ffmpeg::codec::context::Context::new_with_codec(codec);
    unsafe {
        let raw = ctx.as_mut_ptr();
        (*raw).width = width as i32;
        (*raw).height = height as i32;
        (*raw).time_base = ffi::AVRational { num: 1, den: 90_000 };
        (*raw).framerate = ffi::AVRational { num: fps as i32, den: 1 };
        (*raw).pix_fmt = ffi::AVPixelFormat::AV_PIX_FMT_NV12;
        (*raw).bit_rate = 4_096_000;
        (*raw).rc_max_rate = 4_096_000;
        (*raw).rc_buffer_size = 512_000;
        (*raw).gop_size = gop_size as i32;
        (*raw).max_b_frames = 0;
    }

    let mut opts = ffmpeg::Dictionary::new();
    opts.set("preset", "ultrafast");
    opts.set("tune", "zerolatency");
    opts.set("profile", "baseline");
    opts.set("aud", "1");

    let enc = ctx
        .encoder()
        .video()?
        .open_with(opts)
        .context("Failed to open libx264 encoder")?;

    Ok(EncoderBackend::Software { enc })
}

fn open_aac_encoder() -> Result<ffmpeg::encoder::Audio> {
    let codec = ffmpeg::encoder::find(ffmpeg::codec::Id::AAC)
        .ok_or_else(|| anyhow!("FFmpeg AAC encoder not found"))?;
    let mut ctx = ffmpeg::codec::context::Context::new_with_codec(codec);
    unsafe {
        let raw = ctx.as_mut_ptr();
        (*raw).sample_rate = AUDIO_SAMPLE_RATE as i32;
        (*raw).sample_fmt = ffi::AVSampleFormat::AV_SAMPLE_FMT_FLTP;
        (*raw).bit_rate = 128_000;
        (*raw).time_base = ffi::AVRational {
            num: 1,
            den: AUDIO_SAMPLE_RATE as i32,
        };
        ffi::av_channel_layout_default(&mut (*raw).ch_layout, AUDIO_CHANNELS as i32);
    }
    let enc = ctx
        .encoder()
        .audio()?
        .open()
        .context("Failed to open AAC encoder")?;
    Ok(enc)
}

fn run_audio_encode_loop(
    mut input: AudioCaptureInput,
    mut enc: ffmpeg::encoder::Audio,
    sink: Arc<Mutex<OutputSink>>,
    start: Instant,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    const AAC_FRAME_SAMPLES: usize = 1024;
    const NEEDED_FLOATS: usize = AAC_FRAME_SAMPLES * (AUDIO_CHANNELS as usize);
    const PTS_PER_FRAME_90K: u64 = (AAC_FRAME_SAMPLES as u64 * 90_000) / AUDIO_SAMPLE_RATE as u64;
    const RESYNC_THRESHOLD_90K: u64 = 9_000; // 100 ms

    let mut interleaved = [0.0f32; NEEDED_FLOATS];
    let mut frame = ffmpeg::frame::Audio::new(
        ffmpeg::format::Sample::F32(ffmpeg::format::sample::Type::Planar),
        AAC_FRAME_SAMPLES,
        ffmpeg::ChannelLayout::STEREO,
    );
    frame.set_rate(AUDIO_SAMPLE_RATE);
    let mut pkt = ffmpeg::Packet::empty();

    let mut anchor_pts_90k: Option<u64> = None;
    let mut frames_since_anchor: u64 = 0;

    while !stop.load(Ordering::Acquire) {
        let mut encoded_any = false;
        while input.consumer.pop_exact(&mut interleaved) {
            encoded_any = true;
            {
                let left = frame.plane_mut::<f32>(0);
                for (i, sample) in left.iter_mut().take(AAC_FRAME_SAMPLES).enumerate() {
                    *sample = interleaved[i * 2];
                }
            }
            {
                let right = frame.plane_mut::<f32>(1);
                for (i, sample) in right.iter_mut().take(AAC_FRAME_SAMPLES).enumerate() {
                    *sample = interleaved[i * 2 + 1];
                }
            }

            let wall_pts_90k = start.elapsed().as_micros() as u64 * 90 / 1000;
            let pts_90k = match anchor_pts_90k {
                Some(base) => {
                    let expected = base + frames_since_anchor * PTS_PER_FRAME_90K;
                    if wall_pts_90k.abs_diff(expected) > RESYNC_THRESHOLD_90K {
                        anchor_pts_90k = Some(wall_pts_90k);
                        frames_since_anchor = 1;
                        wall_pts_90k
                    } else {
                        frames_since_anchor += 1;
                        expected
                    }
                }
                None => {
                    anchor_pts_90k = Some(wall_pts_90k);
                    frames_since_anchor = 1;
                    wall_pts_90k
                }
            };

            frame.set_pts(Some(pts_90k as i64));
            enc.send_frame(&frame)?;

            while enc.receive_packet(&mut pkt).is_ok() {
                if let Some(data) = pkt.data() {
                    let mut guard = sink.lock().unwrap_or_else(|e| e.into_inner());
                    guard.send_audio(data, pts_90k)?;
                }
            }
        }
        if !encoded_any {
            std::thread::park_timeout(Duration::from_millis(10));
        }
    }
    Ok(())
}

fn convert_to_nv12(
    raw: &RawFrame,
    crop: Option<CropRect>,
    dst_w: u32,
    dst_h: u32,
    sws_cache: &mut Option<SwsState>,
    nv12_frame: &mut ffmpeg::frame::Video,
) -> Result<()> {
    let (src_x, src_y, src_w, src_h) = match crop {
        Some(c) if c.x + c.width <= raw.width && c.y + c.height <= raw.height => {
            (c.x, c.y, c.width, c.height)
        }
        _ => (0, 0, raw.width, raw.height),
    };

    let src_pix = match raw.format {
        CapturePixelFormat::Bgra => Pixel::BGRA,
        CapturePixelFormat::Rgba => Pixel::RGBA,
    };

    let need_new = !matches!(
        sws_cache,
        Some(s) if s.src_w == src_w && s.src_h == src_h && s.fmt == raw.format
    );
    if need_new {
        let (scaled_w, scaled_h, off_x, off_y) = fit_aspect_even(src_w, src_h, dst_w, dst_h);
        // Re-fill black YUV borders whenever geometry changes
        fill_nv12_black(nv12_frame, dst_w, dst_h);
        let mut ctx = SwsContext::get(
            src_pix,
            src_w,
            src_h,
            Pixel::NV12,
            scaled_w,
            scaled_h,
            SwsFlags::BILINEAR,
        )?;
        unsafe {
            let opt_name = CString::new("threads").unwrap();
            ffi::av_opt_set_int(ctx.as_mut_ptr() as *mut std::ffi::c_void, opt_name.as_ptr(), 4, 0);
        }
        *sws_cache = Some(SwsState {
            src_w,
            src_h,
            fmt: raw.format,
            off_x,
            off_y,
            ctx,
        });
    }

    let state = sws_cache.as_mut().unwrap();
    let src_stride = raw.stride as usize;
    let src_offset = (src_y as usize) * src_stride + (src_x as usize) * 4;
    let src_ptr = raw.data[src_offset..].as_ptr();
    let src_slice: [*const u8; 4] = [src_ptr, ptr::null(), ptr::null(), ptr::null()];
    let src_linesize: [i32; 4] = [raw.stride as i32, 0, 0, 0];

    unsafe {
        let dst_frame = nv12_frame.as_mut_ptr();
        let y_stride = (*dst_frame).linesize[0];
        let uv_stride = (*dst_frame).linesize[1];
        let y_ptr = (*dst_frame)
            .data[0]
            .add((state.off_y as usize) * (y_stride as usize) + (state.off_x as usize));
        let uv_ptr = (*dst_frame)
            .data[1]
            .add(((state.off_y as usize) / 2) * (uv_stride as usize) + (state.off_x as usize));
        let mut dst_slice: [*mut u8; 4] = [y_ptr, uv_ptr, ptr::null_mut(), ptr::null_mut()];
        let dst_linesize: [i32; 4] = [y_stride, uv_stride, 0, 0];
        ffi::sws_scale(
            state.ctx.as_mut_ptr(),
            src_slice.as_ptr(),
            src_linesize.as_ptr(),
            0,
            src_h as i32,
            dst_slice.as_mut_ptr(),
            dst_linesize.as_ptr(),
        );
    }
    Ok(())
}

fn encode_and_send(
    backend: &mut EncoderBackend,
    sw_frame: &mut ffmpeg::frame::Video,
    pts_90k: u64,
    want_idr: bool,
    sink: &Arc<Mutex<OutputSink>>,
) -> Result<(u64, u64, u64, u64, u64)> {
    let t_enc = Instant::now();
    match backend {
        EncoderBackend::Vaapi {
            enc,
            hw_frames_ctx,
            ..
        } => {
            let mut hw_frame = unsafe {
                let f = ffmpeg::frame::Video::empty();
                let ret = ffi::av_hwframe_get_buffer(*hw_frames_ctx, f.as_ptr() as *mut ffi::AVFrame, 0);
                if ret < 0 {
                    anyhow::bail!("av_hwframe_get_buffer failed: {ret}");
                }
                f
            };

            let ret = unsafe {
                ffi::av_hwframe_transfer_data(
                    hw_frame.as_mut_ptr(),
                    sw_frame.as_ptr(),
                    0,
                )
            };
            if ret < 0 {
                anyhow::bail!("av_hwframe_transfer_data failed: {ret}");
            }

            hw_frame.set_pts(Some(pts_90k as i64));
            if want_idr {
                unsafe {
                    (*hw_frame.as_mut_ptr()).pict_type = ffi::AVPictureType::AV_PICTURE_TYPE_I;
                }
            }
            enc.send_frame(&hw_frame)?;
            let enc_us = t_enc.elapsed().as_micros() as u64;
            let (recv_us, send_us, bytes, idrs) = drain_packets(enc, pts_90k, sink)?;
            Ok((enc_us, recv_us, send_us, bytes, idrs))
        }
        EncoderBackend::Software { enc } => {
            sw_frame.set_pts(Some(pts_90k as i64));
            unsafe {
                (*sw_frame.as_mut_ptr()).pict_type = if want_idr {
                    ffi::AVPictureType::AV_PICTURE_TYPE_I
                } else {
                    ffi::AVPictureType::AV_PICTURE_TYPE_NONE
                };
            }
            enc.send_frame(sw_frame)?;
            let enc_us = t_enc.elapsed().as_micros() as u64;
            let (recv_us, send_us, bytes, idrs) = drain_packets(enc, pts_90k, sink)?;
            Ok((enc_us, recv_us, send_us, bytes, idrs))
        }
    }
}

fn drain_packets(
    enc: &mut ffmpeg::encoder::Video,
    fallback_pts: u64,
    sink: &Arc<Mutex<OutputSink>>,
) -> Result<(u64, u64, u64, u64)> {
    let mut pkt = ffmpeg::Packet::empty();
    let mut total_bytes = 0u64;
    let mut idrs = 0u64;
    let mut recv_us = 0u64;
    let mut send_us = 0u64;
    loop {
        let t_r = Instant::now();
        let ok = enc.receive_packet(&mut pkt).is_ok();
        recv_us += t_r.elapsed().as_micros() as u64;
        if !ok {
            break;
        }
        if let Some(data) = pkt.data() {
            let pts = pkt.pts().map(|p| p.max(0) as u64).unwrap_or(fallback_pts);
            let is_idr = pkt.is_key();
            if is_idr {
                idrs += 1;
                debug!("Encoded IDR packet ({} bytes)", data.len());
            }
            total_bytes += data.len() as u64;
            let t_s = Instant::now();
            {
                let mut guard = sink.lock().unwrap_or_else(|e| e.into_inner());
                guard.send_video(data, pts, is_idr)?;
            }
            send_us += t_s.elapsed().as_micros() as u64;
        }
    }
    Ok((recv_us, send_us, total_bytes, idrs))
}

fn wrap_aac_adts(raw_aac: &[u8]) -> Vec<u8> {
    let frame_len = raw_aac.len() + 7;
    let profile = 1u8; // AAC-LC (object type 2 - 1)
    let freq_idx = 3u8; // 48000 Hz
    let chan_cfg = 2u8; // Stereo
    let mut out = Vec::with_capacity(frame_len);
    out.push(0xFF);
    out.push(0xF1);
    out.push(((profile & 0x03) << 6) | ((freq_idx & 0x0F) << 2) | ((chan_cfg >> 2) & 0x01));
    out.push(((chan_cfg & 0x03) << 6) | (((frame_len >> 11) & 0x03) as u8));
    out.push(((frame_len >> 3) & 0xFF) as u8);
    out.push((((frame_len & 0x07) as u8) << 5) | 0x1F);
    out.push(0xFC);
    out.extend_from_slice(raw_aac);
    out
}

pub(crate) type SpsPps = (Vec<u8>, Vec<u8>);

/// Convert H.264 Annex-B byte stream into 4-byte length-prefixed AVCC NALUs and extract (SPS, PPS).
pub(crate) fn annex_b_to_avcc(annex_b: &[u8]) -> (Vec<u8>, Option<SpsPps>) {
    let mut nalus = Vec::new();
    let mut i = 0;
    while i < annex_b.len() {
        let sc_len = if i + 4 <= annex_b.len() && annex_b[i..i + 4] == [0, 0, 0, 1] {
            4
        } else if i + 3 <= annex_b.len() && annex_b[i..i + 3] == [0, 0, 1] {
            3
        } else {
            i += 1;
            continue;
        };
        let start = i + sc_len;
        let mut end = start;
        while end < annex_b.len() {
            if (end + 4 <= annex_b.len() && annex_b[end..end + 4] == [0, 0, 0, 1])
                || (end + 3 <= annex_b.len() && annex_b[end..end + 3] == [0, 0, 1])
            {
                break;
            }
            end += 1;
        }
        if start < end {
            nalus.push(&annex_b[start..end]);
        }
        i = end;
    }

    let mut sps: Option<Vec<u8>> = None;
    let mut pps: Option<Vec<u8>> = None;
    let mut avcc = Vec::with_capacity(annex_b.len());
    for nalu in nalus {
        let nalu_type = nalu[0] & 0x1F;
        if nalu_type == 7 {
            sps = Some(nalu.to_vec());
            continue;
        }
        if nalu_type == 8 {
            pps = Some(nalu.to_vec());
            continue;
        }
        if nalu_type == 9 {
            continue;
        }
        avcc.extend_from_slice(&(nalu.len() as u32).to_be_bytes());
        avcc.extend_from_slice(nalu);
    }

    let sps_pps = match (sps, pps) {
        (Some(s), Some(p)) => Some((s, p)),
        _ => None,
    };
    (avcc, sps_pps)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fit_aspect_letterboxes_ultrawide_to_16_9() {
        let (w, h, ox, oy) = fit_aspect_even(3440, 1440, 1920, 1080);
        assert_eq!(w, 1920);
        assert_eq!(ox, 0);
        assert!((800..=804).contains(&h));
        assert_eq!(h % 2, 0);
        assert_eq!(oy % 2, 0);
        assert_eq!(oy, ((1080 - h) / 2) & !1);
    }

    #[test]
    fn fit_aspect_pillarboxes_4_3_to_16_9() {
        let (w, h, ox, oy) = fit_aspect_even(1024, 768, 1920, 1080);
        assert_eq!(w, 1440);
        assert_eq!(h, 1080);
        assert_eq!(ox, 240);
        assert_eq!(oy, 0);
    }
}
