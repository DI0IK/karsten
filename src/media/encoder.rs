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
    let start = Instant::now();
    let mut next_tick = start;
    let mut frame_idx: u64 = 0;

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

        if let Some(raw) = maybe_raw {
            last_seq = raw.seq;
            convert_to_nv12(&raw, crop, width, height, &mut sws, &mut nv12_frame)?;
            have_frame = true;
        }

        if have_frame {
            let pts_90k = start.elapsed().as_micros() as u64 * 90 / 1000;
            let want_idr = force_idr.swap(false, Ordering::AcqRel) || frame_idx == 0;
            frame_idx += 1;

            encode_and_send(&mut backend, &mut nv12_frame, pts_90k, want_idr, &mut sender)?;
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
        (*raw).bit_rate = 6_000_000;
        (*raw).rc_max_rate = 6_000_000;
        (*raw).rc_buffer_size = 750_000;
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
        let ctx = SwsContext::get(
            src_pix,
            src_w,
            src_h,
            Pixel::NV12,
            dst_w,
            dst_h,
            SwsFlags::FAST_BILINEAR,
        )?;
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
) -> Result<()> {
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
            drain_packets(enc, pts_90k, sender)?;
        }
        EncoderBackend::Software { enc } => {
            sw_frame.set_pts(Some(pts_90k as i64));
            if want_idr {
                unsafe {
                    (*sw_frame.as_mut_ptr()).pict_type = ffi::AVPictureType::AV_PICTURE_TYPE_I;
                }
            }
            enc.send_frame(sw_frame)?;
            drain_packets(enc, pts_90k, sender)?;
        }
    }
    Ok(())
}

fn drain_packets(
    enc: &mut ffmpeg::encoder::Video,
    fallback_pts: u64,
    sender: &mut TsRtpSender,
) -> Result<()> {
    let mut pkt = ffmpeg::Packet::empty();
    while enc.receive_packet(&mut pkt).is_ok() {
        if let Some(data) = pkt.data() {
            let pts = pkt.pts().map(|p| p.max(0) as u64).unwrap_or(fallback_pts);
            let is_idr = pkt.is_key();
            if is_idr {
                debug!("Encoded IDR packet ({} bytes)", data.len());
            }
            sender.send_h264_access_unit(data, pts, is_idr)?;
        }
    }
    Ok(())
}
