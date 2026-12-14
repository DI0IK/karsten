use std::ffi::CString;
use std::io::Read;
use std::net::IpAddr;
use std::os::raw::{c_int, c_void};
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result, bail};
use ffmpeg_next as ffmpeg;
use ffmpeg::ffi;
use ffmpeg::format::Pixel;
use ffmpeg::software::resampling;
use ffmpeg::software::scaling::{Context as SwsContext, Flags as SwsFlags};
use tracing::{debug, info, warn};

use crate::media::audio_ring::AudioRingProducer;
use crate::media::ts_rtp_recv::TsRtpReceiver;
use crate::viewer::audio::{PLAYBACK_CHANNELS, PLAYBACK_SAMPLE_RATE};

#[derive(Clone)]
pub struct YuvFrame {
    pub width: u32,
    pub height: u32,
    pub y: Vec<u8>,
    pub u: Vec<u8>,
    pub v: Vec<u8>,
}

const AVIO_BUF_SIZE: usize = 32 * 1024;

unsafe extern "C" fn avio_read_packet(
    opaque: *mut c_void,
    buf: *mut u8,
    buf_size: c_int,
) -> c_int {
    if opaque.is_null() || buf.is_null() || buf_size <= 0 {
        return ffi::AVERROR(ffi::EINVAL);
    }
    let recv = unsafe { &mut *(opaque as *mut TsRtpReceiver) };
    let slice = unsafe { std::slice::from_raw_parts_mut(buf, buf_size as usize) };
    match recv.read(slice) {
        Ok(0) => ffi::AVERROR_EOF,
        Ok(n) => n as c_int,
        Err(_) => ffi::AVERROR(ffi::EIO),
    }
}

struct AvioGuard(*mut ffi::AVIOContext);
impl Drop for AvioGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                ffi::av_freep(&mut (*self.0).buffer as *mut *mut u8 as *mut c_void);
                ffi::avio_context_free(&mut self.0);
            }
        }
    }
}

pub fn run_demux_decode(
    port: u16,
    peer_ip: Option<IpAddr>,
    stop: Arc<AtomicBool>,
    frame_tx: std::sync::mpsc::SyncSender<YuvFrame>,
    mut audio_prod: Option<AudioRingProducer>,
) -> Result<()> {
    ffmpeg::init().context("Failed to initialize FFmpeg")?;

    let recv = TsRtpReceiver::bind(port, peer_ip, Arc::clone(&stop))?;
    let mut boxed_recv = Box::new(recv);
    let opaque_ptr = (&mut *boxed_recv as *mut TsRtpReceiver) as *mut c_void;

    unsafe {
        let avio_buf = ffi::av_malloc(AVIO_BUF_SIZE) as *mut u8;
        if avio_buf.is_null() {
            bail!("av_malloc failed");
        }
        let avio_ctx = ffi::avio_alloc_context(
            avio_buf,
            AVIO_BUF_SIZE as c_int,
            0,
            opaque_ptr,
            Some(avio_read_packet),
            None,
            None,
        );
        if avio_ctx.is_null() {
            ffi::av_free(avio_buf as *mut c_void);
            bail!("avio_alloc_context failed");
        }
        // Guard declared before `ictx` so `ictx` (AVFormatContext) is dropped first,
        // then `avio_ctx` and its internal buffer are freed (since AVFMT_FLAG_CUSTOM_IO is set).
        let _avio_guard = AvioGuard(avio_ctx);

        let mut fmt_ctx = ffi::avformat_alloc_context();
        if fmt_ctx.is_null() {
            bail!("avformat_alloc_context failed");
        }
        (*fmt_ctx).pb = avio_ctx;
        (*fmt_ctx).flags |= ffi::AVFMT_FLAG_CUSTOM_IO;

        let mpegts_name = CString::new("mpegts").unwrap();
        let input_fmt = ffi::av_find_input_format(mpegts_name.as_ptr());
        let ret = ffi::avformat_open_input(&mut fmt_ctx, ptr::null(), input_fmt, ptr::null_mut());
        if ret < 0 {
            // avformat_open_input frees fmt_ctx on failure and sets it to NULL.
            bail!("avformat_open_input(mpegts) failed: {ret}");
        }

        let mut ictx = ffmpeg::format::context::Input::wrap(fmt_ctx);
        if ffi::avformat_find_stream_info(ictx.as_mut_ptr(), ptr::null_mut()) < 0 {
            warn!("avformat_find_stream_info returned non-zero");
        }

        let video_stream_idx = ictx
            .streams()
            .best(ffmpeg::media::Type::Video)
            .map(|s| s.index());
        let audio_stream_idx = ictx
            .streams()
            .best(ffmpeg::media::Type::Audio)
            .map(|s| s.index());

        let (video_tx, vdec_thread) = if let Some(idx) = video_stream_idx {
            let params = ictx.stream(idx).unwrap().parameters();
            let (tx, rx) = std::sync::mpsc::sync_channel::<ffmpeg::Packet>(64);
            let stop_v = Arc::clone(&stop);
            let handle = std::thread::Builder::new()
                .name("karsten-viewer-vdec".into())
                .spawn(move || {
                    if let Err(e) = run_video_decode(params, rx, frame_tx, stop_v) {
                        warn!("Video decode thread exited: {e:#}");
                    }
                })
                .context("Failed to spawn video decode thread")?;
            (Some(tx), Some(handle))
        } else {
            (None, None)
        };

        let mut audio_dec = if let Some(idx) = audio_stream_idx {
            let stream = ictx.stream(idx).unwrap();
            let ctx = ffmpeg::codec::context::Context::from_parameters(stream.parameters())?;
            ctx.decoder().audio().ok()
        } else {
            None
        };

        let mut swr: Option<resampling::Context> = None;
        let mut decoded_audio = ffmpeg::frame::Audio::empty();

        info!(
            "Demuxing MPEG-TS on UDP :{port} (video={video_stream_idx:?}, audio={audio_stream_idx:?})"
        );

        for (stream, packet) in ictx.packets() {
            if stop.load(Ordering::Acquire) {
                break;
            }
            let idx = stream.index();
            if Some(idx) == video_stream_idx {
                if let Some(tx) = video_tx.as_ref()
                    && tx.send(packet).is_err()
                {
                    break;
                }
            } else if Some(idx) == audio_stream_idx
                && let (Some(dec), Some(prod)) = (audio_dec.as_mut(), audio_prod.as_mut())
                && dec.send_packet(&packet).is_ok()
            {
                while dec.receive_frame(&mut decoded_audio).is_ok() {
                    if swr.is_none()
                        && let Ok(ctx) = resampling::Context::get(
                            decoded_audio.format(),
                            decoded_audio.channel_layout(),
                            decoded_audio.rate(),
                            ffmpeg::format::Sample::F32(
                                ffmpeg::format::sample::Type::Packed,
                            ),
                            ffmpeg::ChannelLayout::STEREO,
                            PLAYBACK_SAMPLE_RATE,
                        )
                    {
                        swr = Some(ctx);
                    }
                    if let Some(resampler) = swr.as_mut() {
                        let mut out = ffmpeg::frame::Audio::empty();
                        if resampler.run(&decoded_audio, &mut out).is_ok() {
                            let samples = out.samples() * (PLAYBACK_CHANNELS as usize);
                            let data = out.data(0);
                            let byte_len = (samples * 4).min(data.len());
                            let floats: &[f32] = std::slice::from_raw_parts(
                                data.as_ptr() as *const f32,
                                byte_len / 4,
                            );
                            prod.push_slice(floats);
                        }
                    }
                }
            }
        }

        drop(video_tx);
        if let Some(t) = vdec_thread {
            let _ = t.join();
        }
    }

    debug!("Demux/decode thread exited");
    Ok(())
}

fn run_video_decode(
    params: ffmpeg::codec::Parameters,
    packet_rx: std::sync::mpsc::Receiver<ffmpeg::Packet>,
    frame_tx: std::sync::mpsc::SyncSender<YuvFrame>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let ctx = ffmpeg::codec::context::Context::from_parameters(params)?;
    let mut video_dec = ctx.decoder().video()?;
    let mut sws: Option<(u32, u32, Pixel, SwsContext)> = None;
    let mut decoded_video = ffmpeg::frame::Video::empty();

    while let Ok(packet) = packet_rx.recv() {
        if stop.load(Ordering::Acquire) {
            break;
        }
        if video_dec.send_packet(&packet).is_ok() {
            while video_dec.receive_frame(&mut decoded_video).is_ok() {
                let w = decoded_video.width();
                let h = decoded_video.height();
                let fmt = decoded_video.format();
                if w == 0 || h == 0 {
                    continue;
                }
                let needs_new = sws
                    .as_ref()
                    .is_none_or(|(sw, sh, sf, _)| *sw != w || *sh != h || *sf != fmt);
                if needs_new {
                    let sws_ctx = SwsContext::get(
                        fmt,
                        w,
                        h,
                        Pixel::YUV420P,
                        w,
                        h,
                        SwsFlags::BILINEAR,
                    )?;
                    sws = Some((w, h, fmt, sws_ctx));
                }
                let mut yuv = ffmpeg::frame::Video::empty();
                sws.as_mut().unwrap().3.run(&decoded_video, &mut yuv)?;
                let frame = extract_yuv420p(&yuv, w, h);
                let _ = frame_tx.try_send(frame);
            }
        }
    }
    Ok(())
}

fn extract_yuv420p(frame: &ffmpeg::frame::Video, w: u32, h: u32) -> YuvFrame {
    let copy_plane = |plane_idx: usize, pw: usize, ph: usize| -> Vec<u8> {
        let stride = frame.stride(plane_idx);
        let src = frame.data(plane_idx);
        let mut out = Vec::with_capacity(pw * ph);
        for row in 0..ph {
            let start = row * stride;
            let end = start + pw;
            if end <= src.len() {
                out.extend_from_slice(&src[start..end]);
            }
        }
        out
    };

    let uw = (w as usize).div_ceil(2);
    let uh = (h as usize).div_ceil(2);
    YuvFrame {
        width: w,
        height: h,
        y: copy_plane(0, w as usize, h as usize),
        u: copy_plane(1, uw, uh),
        v: copy_plane(2, uw, uh),
    }
}
