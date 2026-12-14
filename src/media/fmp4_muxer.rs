use std::ffi::CString;
use std::ptr;

use anyhow::Result;
use ffmpeg_next::ffi;

use crate::capture::pw_audio::{AUDIO_CHANNELS, AUDIO_SAMPLE_RATE};
use crate::media::encoder::annex_b_to_avcc;
use crate::media::fmp4_http::Fmp4Broadcaster;

/// FFmpeg fragmented MP4 muxer writing directly into `Fmp4Broadcaster` via custom `AVIOContext`.
pub struct Fmp4Muxer {
    fmt_ctx: *mut ffi::AVFormatContext,
    avio_ctx: *mut ffi::AVIOContext,
    broadcaster_ptr: *mut Fmp4Broadcaster,
    video_stream_idx: i32,
    audio_stream_idx: Option<i32>,
    header_written: bool,
    width: u32,
    height: u32,
}

// Safety: `Fmp4Muxer` exclusively owns its FFmpeg contexts and `Fmp4Broadcaster` is `Send + Sync`;
// all operations require `&mut self`, so synchronized access across threads (e.g. via `Mutex`) is safe.
unsafe impl Send for Fmp4Muxer {}

unsafe extern "C" fn avio_write_cb(
    opaque: *mut std::ffi::c_void,
    buf: *const u8,
    buf_size: std::os::raw::c_int,
) -> std::os::raw::c_int {
    if opaque.is_null() || buf.is_null() || buf_size <= 0 {
        return 0;
    }
    let bc = unsafe { &*(opaque as *const Fmp4Broadcaster) };
    let slice = unsafe { std::slice::from_raw_parts(buf, buf_size as usize) };
    bc.push_bytes(slice);
    buf_size
}

impl Fmp4Muxer {
    pub fn new(
        broadcaster: Fmp4Broadcaster,
        width: u32,
        height: u32,
        _fps: u32,
        audio: bool,
    ) -> Result<Self> {
        unsafe {
            let mut fmt_ctx: *mut ffi::AVFormatContext = ptr::null_mut();
            let fmt_name = CString::new("mp4")?;
            let ret = ffi::avformat_alloc_output_context2(
                &mut fmt_ctx,
                ptr::null_mut(),
                fmt_name.as_ptr(),
                ptr::null(),
            );
            if ret < 0 || fmt_ctx.is_null() {
                anyhow::bail!("avformat_alloc_output_context2(mp4) failed: {ret}");
            }

            let io_buf_size = 64 * 1024;
            let io_buf = ffi::av_malloc(io_buf_size) as *mut u8;
            if io_buf.is_null() {
                ffi::avformat_free_context(fmt_ctx);
                anyhow::bail!("av_malloc failed for fMP4 AVIO buffer");
            }
            let broadcaster_ptr = Box::into_raw(Box::new(broadcaster));
            // FFmpeg 6 uses *mut u8 and FFmpeg 7 uses *const u8 for write_packet;
            // both have identical C ABI and avio_write_cb only reads from `buf`.
            #[allow(clippy::missing_transmute_annotations)]
            let write_cb = std::mem::transmute(avio_write_cb as *const ());
            let avio_ctx = ffi::avio_alloc_context(
                io_buf,
                io_buf_size as i32,
                1,
                broadcaster_ptr as *mut std::ffi::c_void,
                None,
                Some(write_cb),
                None,
            );
            if avio_ctx.is_null() {
                ffi::av_free(io_buf as *mut std::ffi::c_void);
                let _ = Box::from_raw(broadcaster_ptr);
                ffi::avformat_free_context(fmt_ctx);
                anyhow::bail!("avio_alloc_context failed");
            }
            (*fmt_ctx).pb = avio_ctx;
            (*fmt_ctx).flags |= ffi::AVFMT_FLAG_CUSTOM_IO;

            let cleanup_on_err = |mut avio: *mut ffi::AVIOContext| {
                ffi::avformat_free_context(fmt_ctx);
                ffi::av_freep(&mut (*avio).buffer as *mut *mut u8 as *mut std::ffi::c_void);
                ffi::avio_context_free(&mut avio);
                let _ = Box::from_raw(broadcaster_ptr);
            };

            let v_st = ffi::avformat_new_stream(fmt_ctx, ptr::null());
            if v_st.is_null() {
                cleanup_on_err(avio_ctx);
                anyhow::bail!("Failed to create fMP4 video stream");
            }
            let v_par = (*v_st).codecpar;
            (*v_par).codec_type = ffi::AVMediaType::AVMEDIA_TYPE_VIDEO;
            (*v_par).codec_id = ffi::AVCodecID::AV_CODEC_ID_H264;
            (*v_par).width = width as i32;
            (*v_par).height = height as i32;
            (*v_st).time_base = ffi::AVRational { num: 1, den: 90_000 };
            let video_stream_idx = (*v_st).index;

            let audio_stream_idx = if audio {
                let a_st = ffi::avformat_new_stream(fmt_ctx, ptr::null());
                if a_st.is_null() {
                    cleanup_on_err(avio_ctx);
                    anyhow::bail!("Failed to create fMP4 audio stream");
                }
                let a_par = (*a_st).codecpar;
                (*a_par).codec_type = ffi::AVMediaType::AVMEDIA_TYPE_AUDIO;
                (*a_par).codec_id = ffi::AVCodecID::AV_CODEC_ID_AAC;
                (*a_par).sample_rate = AUDIO_SAMPLE_RATE as i32;
                ffi::av_channel_layout_default(&mut (*a_par).ch_layout, AUDIO_CHANNELS as i32);
                // AudioSpecificConfig for 48kHz stereo AAC-LC: 0x11 0x90
                let asc = [0x11u8, 0x90u8];
                let a_extra =
                    ffi::av_mallocz(asc.len() + ffi::AV_INPUT_BUFFER_PADDING_SIZE as usize)
                        as *mut u8;
                if !a_extra.is_null() {
                    ptr::copy_nonoverlapping(asc.as_ptr(), a_extra, asc.len());
                    (*a_par).extradata = a_extra;
                    (*a_par).extradata_size = asc.len() as i32;
                }
                (*a_st).time_base = ffi::AVRational { num: 1, den: 90_000 };
                Some((*a_st).index)
            } else {
                None
            };

            Ok(Self {
                fmt_ctx,
                avio_ctx,
                broadcaster_ptr,
                video_stream_idx,
                audio_stream_idx,
                header_written: false,
                width,
                height,
            })
        }
    }

    fn ensure_header(&mut self, sps_pps: Option<(Vec<u8>, Vec<u8>)>) -> Result<()> {
        if self.header_written {
            return Ok(());
        }
        if let Some((sps, pps)) = sps_pps {
            unsafe {
                let v_st = *(*self.fmt_ctx).streams.add(self.video_stream_idx as usize);
                let par = (*v_st).codecpar;
                let mut avcc = Vec::with_capacity(11 + sps.len() + pps.len());
                avcc.push(1);
                avcc.push(*sps.get(1).unwrap_or(&0x42));
                avcc.push(*sps.get(2).unwrap_or(&0xC0));
                avcc.push(*sps.get(3).unwrap_or(&0x28));
                avcc.push(0xFF);
                avcc.push(0xE1);
                avcc.extend_from_slice(&(sps.len() as u16).to_be_bytes());
                avcc.extend_from_slice(&sps);
                avcc.push(1);
                avcc.extend_from_slice(&(pps.len() as u16).to_be_bytes());
                avcc.extend_from_slice(&pps);

                let extra = ffi::av_mallocz(avcc.len() + ffi::AV_INPUT_BUFFER_PADDING_SIZE as usize) as *mut u8;
                if extra.is_null() {
                    anyhow::bail!("av_mallocz failed for H.264 extradata");
                }
                ptr::copy_nonoverlapping(avcc.as_ptr(), extra, avcc.len());
                if !(*par).extradata.is_null() {
                    ffi::av_free((*par).extradata as *mut std::ffi::c_void);
                }
                (*par).extradata = extra;
                (*par).extradata_size = avcc.len() as i32;
                (*par).width = self.width as i32;
                (*par).height = self.height as i32;

                let mut opts: *mut ffi::AVDictionary = ptr::null_mut();
                let k = CString::new("movflags").unwrap();
                let v = CString::new("frag_keyframe+empty_moov+default_base_moof").unwrap();
                ffi::av_dict_set(&mut opts, k.as_ptr(), v.as_ptr(), 0);
                let ret = ffi::avformat_write_header(self.fmt_ctx, &mut opts);
                ffi::av_dict_free(&mut opts);
                if ret < 0 {
                    anyhow::bail!("avformat_write_header(fmp4) failed: {ret}");
                }
                self.header_written = true;
            }
        }
        Ok(())
    }

    pub fn write_video_annex_b(&mut self, annex_b: &[u8], pts_90k: u64, is_idr: bool) -> Result<()> {
        let (avcc, sps_pps) = annex_b_to_avcc(annex_b);
        self.ensure_header(sps_pps)?;
        if !self.header_written || avcc.is_empty() {
            return Ok(());
        }
        unsafe {
            let mut pkt = ffi::av_packet_alloc();
            if pkt.is_null() {
                return Ok(());
            }
            if ffi::av_new_packet(pkt, avcc.len() as i32) < 0 {
                ffi::av_packet_free(&mut pkt);
                return Ok(());
            }
            ptr::copy_nonoverlapping(avcc.as_ptr(), (*pkt).data, avcc.len());
            (*pkt).stream_index = self.video_stream_idx;
            (*pkt).pts = pts_90k as i64;
            (*pkt).dts = pts_90k as i64;
            let v_st = *(*self.fmt_ctx).streams.add(self.video_stream_idx as usize);
            ffi::av_packet_rescale_ts(pkt, ffi::AVRational { num: 1, den: 90_000 }, (*v_st).time_base);
            if is_idr {
                (*pkt).flags |= ffi::AV_PKT_FLAG_KEY;
            }
            let _ = ffi::av_interleaved_write_frame(self.fmt_ctx, pkt);
            ffi::av_packet_free(&mut pkt);
        }
        Ok(())
    }

    pub fn write_audio_aac(&mut self, raw_aac: &[u8], pts_90k: u64) -> Result<()> {
        let Some(a_idx) = self.audio_stream_idx else {
            return Ok(());
        };
        if !self.header_written || raw_aac.is_empty() {
            return Ok(());
        }
        unsafe {
            let mut pkt = ffi::av_packet_alloc();
            if pkt.is_null() {
                return Ok(());
            }
            if ffi::av_new_packet(pkt, raw_aac.len() as i32) < 0 {
                ffi::av_packet_free(&mut pkt);
                return Ok(());
            }
            ptr::copy_nonoverlapping(raw_aac.as_ptr(), (*pkt).data, raw_aac.len());
            (*pkt).stream_index = a_idx;
            (*pkt).pts = pts_90k as i64;
            (*pkt).dts = pts_90k as i64;
            let a_st = *(*self.fmt_ctx).streams.add(a_idx as usize);
            ffi::av_packet_rescale_ts(pkt, ffi::AVRational { num: 1, den: 90_000 }, (*a_st).time_base);
            let _ = ffi::av_interleaved_write_frame(self.fmt_ctx, pkt);
            ffi::av_packet_free(&mut pkt);
        }
        Ok(())
    }
}

impl Drop for Fmp4Muxer {
    fn drop(&mut self) {
        unsafe {
            if self.header_written {
                ffi::av_write_trailer(self.fmt_ctx);
            }
            if !self.avio_ctx.is_null() {
                if !(*self.avio_ctx).buffer.is_null() {
                    ffi::av_free((*self.avio_ctx).buffer as *mut std::ffi::c_void);
                }
                ffi::avio_context_free(&mut self.avio_ctx);
            }
            if !self.fmt_ctx.is_null() {
                ffi::avformat_free_context(self.fmt_ctx);
            }
            if !self.broadcaster_ptr.is_null() {
                let _ = Box::from_raw(self.broadcaster_ptr);
            }
        }
    }
}
