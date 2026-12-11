use std::os::fd::AsRawFd;

use anyhow::{Context, Result, anyhow};
use gstreamer as gst;
use gstreamer::prelude::*;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::capture::CaptureSession;
use crate::protocol::{MediaControl, MediaTarget};

pub struct ActivePipeline {
    pipeline: gst::Pipeline,
    pub encoder_name: String,
    _capture: CaptureSession,
}

impl ActivePipeline {
    pub fn force_keyframe(&self) {
        if let Some(enc) = self.pipeline.by_name("wfd-encoder") {
            let s = gst::Structure::builder("GstForceKeyUnit")
                .field("all-headers", true)
                .build();
            let ev = gst::event::CustomUpstream::new(s);
            let _ = enc.send_event(ev);
        }
    }

    pub fn stop(self) {
        let _ = self.pipeline.set_state(gst::State::Null);
        self._capture.cleanup();
    }
}

pub fn start_pipeline(
    capture: CaptureSession,
    target: MediaTarget,
    mut ctrl_rx: mpsc::UnboundedReceiver<MediaControl>,
) -> Result<ActivePipeline> {
    gst::init().context("Failed to initialize GStreamer")?;

    let MediaTarget::RtpUdp {
        peer_ip,
        rtp_port,
        width,
        height,
        fps,
        audio,
    } = target;

    let fd = capture.pipewire_fd.as_raw_fd();
    let node_id = capture.node_id;

    let crop_stage = if let Some(c) = capture.crop {
        // Use videocrop top/left with videoconvert/videoscale downstream;
        // exact bottom/right crop depends on source resolution, so we crop by
        // setting left/top and letting capsfilter/videoscale handle size.
        format!(
            " ! videocrop left={} top={}",
            c.x, c.y
        )
    } else {
        String::new()
    };

    let (encoder_desc, encoder_name) = if gst::ElementFactory::find("vah264enc").is_some() {
        (
            "vah264enc name=wfd-encoder qos=true key-int-max=30 num-slices=1 cabac=false dct8x8=false aud=true ref-frames=1 b-frames=0 rate-control=cbr bitrate=4096 target-usage=7",
            "vah264enc",
        )
    } else {
        (
            "x264enc name=wfd-encoder qos=true pass=cbr tune=zerolatency speed-preset=ultrafast threads=4 sliced-threads=true key-int-max=30 bitrate=4096 bframes=0 cabac=false dct8x8=false insert-vui=true",
            "x264enc",
        )
    };

    let audio_branch = if audio {
        if gst::ElementFactory::find("fdkaacenc").is_some() {
            " pulsesrc ! audioconvert ! audioresample ! audio/x-raw,channels=2,rate=48000 ! fdkaacenc bitrate=128000 ! aacparse ! queue max-size-time=200000000 ! mux."
        } else {
            " pulsesrc ! audioconvert ! audioresample ! audio/x-raw,channels=2,rate=48000 ! avenc_aac bitrate=128000 ! aacparse ! queue max-size-time=200000000 ! mux."
        }
    } else {
        ""
    };

    let launch_str = format!(
        "pipewiresrc fd={fd} path={node_id} do-timestamp=true keepalive-time=1000 ! \
         queue max-size-buffers=1 leaky=downstream{crop_stage} ! \
         videoconvert ! videoscale ! \
         video/x-raw,width={width},height={height},framerate={fps}/1,format=NV12 ! \
         {encoder_desc} ! \
         h264parse config-interval=-1 ! \
         video/x-h264,stream-format=byte-stream,profile=constrained-baseline ! \
         mpegtsmux name=mux ! \
         rtpmp2tpay pt=33 ! \
         udpsink host={peer_ip} port={rtp_port} sync=false async=false\
         {audio_branch}"
    );

    info!("Starting GStreamer pipeline ({encoder_name}): {launch_str}");
    let elem = gst::parse::launch(&launch_str).context("Failed to build GStreamer pipeline")?;
    let pipeline = elem
        .downcast::<gst::Pipeline>()
        .map_err(|_| anyhow!("Expected GstPipeline"))?;

    // Lower latency floor when audio is off, 200ms when audio is enabled for A/V sync
    let latency_ms = if audio { 200 } else { 50 };
    pipeline.set_latency(gst::ClockTime::from_mseconds(latency_ms));

    pipeline
        .set_state(gst::State::Playing)
        .context("Failed to set GStreamer pipeline to Playing")?;

    let weak_pipe = pipeline.downgrade();
    tokio::spawn(async move {
        while let Some(cmd) = ctrl_rx.recv().await {
            let Some(p) = weak_pipe.upgrade() else { break };
            match cmd {
                MediaControl::ForceKeyframe => {
                    if let Some(enc) = p.by_name("wfd-encoder") {
                        debug!("Sending GstForceKeyUnit upstream");
                        let s = gst::Structure::builder("GstForceKeyUnit")
                            .field("all-headers", true)
                            .build();
                        let _ = enc.send_event(gst::event::CustomUpstream::new(s));
                    }
                }
                MediaControl::Stop => {
                    warn!("Received stop from RTSP control loop");
                    let _ = p.set_state(gst::State::Null);
                    break;
                }
            }
        }
    });

    Ok(ActivePipeline {
        pipeline,
        encoder_name: encoder_name.to_string(),
        _capture: capture,
    })
}
