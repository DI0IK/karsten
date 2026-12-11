use std::ffi::CString;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use ffmpeg_next as ffmpeg;
use ffmpeg::ffi;
use ffmpeg::format::Pixel;
use ffmpeg::software::scaling::{Context as SwsContext, Flags as SwsFlags};
use tracing::{debug, info, warn};

use crate::capture::pw_capture::{CapturePixelFormat, RawFrame, SharedFrame};
use crate::media::ts_rtp::TsRtpSender;
use crate::types::CropRect;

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

unsafe impl Send for EncoderBackend {}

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

pub fn run_encode_loop(
    latest_frame: SharedFrame,
    crop: Option<CropRect>,
    peer_ip: String,
    rtp_port: u16,
    width: u32,
    height: u32,
    fps: u32,
    force_idr: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    encoder_name_tx: std::sync::mpsc::Sender<String>,
) {
    if let Err(e) = encode_loop_inner(
        latest_frame,
        crop,
        &peer_ip,
        rtp_port,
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

fn encode_loop_inner(
    latest_frame: SharedFrame,
    crop: Option<CropRect>,
    peer_ip: &str,
    rtp_port: u16,
    width: u32,
    height: u32,
    fps: u32,
    force_idr: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    encoder_name_tx: std::sync::mpsc::Sender<String>,
) -> Result<()> {
    ffmpeg::init().context("Failed to initialize FFmpeg")?;

    let (mut backend, enc_name) = match open_vaapi_encoder(width, height, fps) {
        Ok(b) => (b, "h264_vaapi".to_string()),
        Err(e) => {
            warn!("h264_vaapi unavailable ({e:#}), falling back to libx264");
            (open_x264_encoder(width, height, fps)?, "libx264".to_string())
        }
    };
    let _ = encoder_name_tx.send(enc_name.clone());
    info!("Started direct FFmpeg {enc_name} -> pure-Rust MPEG-TS/RTP to {peer_ip}:{rtp_port}");

    let mut sender = TsRtpSender::connect(peer_ip, rtp_port)?;
    let mut sws: Option<(u32, u32, CapturePixelFormat, SwsContext)> = None;
    let mut nv12_frame = ffmpeg::frame::Video::new(Pixel::NV12, width, height);
    let mut have_frame = false;
    let mut last_seq = 0u64;

    let frame_period = Duration::from_nanos(1_000_000_000 / fps.max(1) as u64);
    let keepalive_period = Duration::from_millis(100);
    let start = Instant::now();
    let mut next_tick = start;
    let mut last_sent = start - keepalive_period;
    let mut frame_idx: u64 = 0;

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
        // Pull newest PipeWire frame if available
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
                encode_and_send(&mut backend, &mut nv12_frame, pts_90k, is_idr_req, &mut sender)?;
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

    Ok(())
}

fn open_vaapi_encoder(width: u32, height: u32, fps: u32) -> Result<EncoderBackend> {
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
        (*raw).gop_size = (fps * 10) as i32;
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

fn open_x264_encoder(width: u32, height: u32, fps: u32) -> Result<EncoderBackend> {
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
        (*raw).gop_size = (fps * 10) as i32;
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

fn convert_to_nv12(
    raw: &RawFrame,
    crop: Option<CropRect>,
    dst_w: u32,
    dst_h: u32,
    sws_cache: &mut Option<(u32, u32, CapturePixelFormat, SwsContext)>,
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
        Some((w, h, f, _)) if *w == src_w && *h == src_h && *f == raw.format
    );
    if need_new {
        let mut ctx = SwsContext::get(
            src_pix,
            src_w,
            src_h,
            Pixel::NV12,
            dst_w,
            dst_h,
            SwsFlags::POINT,
        )?;
        unsafe {
            let opt_name = CString::new("threads").unwrap();
            ffi::av_opt_set_int(ctx.as_mut_ptr() as *mut std::ffi::c_void, opt_name.as_ptr(), 4, 0);
        }
        *sws_cache = Some((src_w, src_h, raw.format, ctx));
    }

    let (_, _, _, sws) = sws_cache.as_mut().unwrap();
    let src_stride = raw.stride as usize;
    let src_offset = (src_y as usize) * src_stride + (src_x as usize) * 4;
    let src_ptr = unsafe { raw.data.as_ptr().add(src_offset) };
    let src_slice: [*const u8; 4] = [src_ptr, ptr::null(), ptr::null(), ptr::null()];
    let src_linesize: [i32; 4] = [raw.stride as i32, 0, 0, 0];

    unsafe {
        let dst_frame = nv12_frame.as_mut_ptr();
        ffi::sws_scale(
            sws.as_mut_ptr(),
            src_slice.as_ptr(),
            src_linesize.as_ptr(),
            0,
            src_h as i32,
            (*dst_frame).data.as_ptr() as *const *mut u8,
            (*dst_frame).linesize.as_ptr(),
        );
    }
    Ok(())
}

fn encode_and_send(
    backend: &mut EncoderBackend,
    sw_frame: &mut ffmpeg::frame::Video,
    pts_90k: u64,
    want_idr: bool,
    sender: &mut TsRtpSender,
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
            let (recv_us, send_us, bytes, idrs) = drain_packets(enc, pts_90k, sender)?;
            Ok((enc_us, recv_us, send_us, bytes, idrs))
        }
        EncoderBackend::Software { enc } => {
            sw_frame.set_pts(Some(pts_90k as i64));
            if want_idr {
                unsafe {
                    (*sw_frame.as_mut_ptr()).pict_type = ffi::AVPictureType::AV_PICTURE_TYPE_I;
                }
            }
            enc.send_frame(sw_frame)?;
            let enc_us = t_enc.elapsed().as_micros() as u64;
            let (recv_us, send_us, bytes, idrs) = drain_packets(enc, pts_90k, sender)?;
            Ok((enc_us, recv_us, send_us, bytes, idrs))
        }
    }
}

fn drain_packets(
    enc: &mut ffmpeg::encoder::Video,
    fallback_pts: u64,
    sender: &mut TsRtpSender,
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
            sender.send_h264_access_unit(data, pts, is_idr)?;
            send_us += t_s.elapsed().as_micros() as u64;
        }
    }
    Ok((recv_us, send_us, total_bytes, idrs))
}
