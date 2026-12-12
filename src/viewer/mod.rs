pub mod audio;
pub mod decode;

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use tracing::warn;
use wgpu::util::DeviceExt;
use winit::application::ApplicationHandler;
use winit::event::{ElementState, WindowEvent};
use winit::event_loop::{ActiveEventLoop, ControlFlow, EventLoop};
use winit::keyboard::{Key, NamedKey};
use winit::window::{Fullscreen, Window, WindowId};

use self::audio::PipeWireAudioPlayback;
use self::decode::{YuvFrame, run_demux_decode};

const YUV_SHADER: &str = r#"
struct Uniforms {
    scale: vec2<f32>,
};
@group(0) @binding(0) var tex_y: texture_2d<f32>;
@group(0) @binding(1) var tex_u: texture_2d<f32>;
@group(0) @binding(2) var tex_v: texture_2d<f32>;
@group(0) @binding(3) var samp: sampler;
@group(0) @binding(4) var<uniform> u_uni: Uniforms;

struct VsOut {
    @builtin(position) pos: vec4<f32>,
    @location(0) uv: vec2<f32>,
};

@vertex
fn vs_main(@builtin(vertex_index) idx: u32) -> VsOut {
    var pos = array<vec2<f32>, 4>(
        vec2<f32>(-1.0,  1.0),
        vec2<f32>( 1.0,  1.0),
        vec2<f32>(-1.0, -1.0),
        vec2<f32>( 1.0, -1.0),
    );
    var uv = array<vec2<f32>, 4>(
        vec2<f32>(0.0, 0.0),
        vec2<f32>(1.0, 0.0),
        vec2<f32>(0.0, 1.0),
        vec2<f32>(1.0, 1.0),
    );
    var out: VsOut;
    out.pos = vec4<f32>(pos[idx] * u_uni.scale, 0.0, 1.0);
    out.uv = uv[idx];
    return out;
}

@fragment
fn fs_main(in: VsOut) -> @location(0) vec4<f32> {
    // Limited-range BT.709 YUV -> RGB
    let y = (textureSample(tex_y, samp, in.uv).r - (16.0 / 255.0)) * (255.0 / 219.0);
    let u = (textureSample(tex_u, samp, in.uv).r - (128.0 / 255.0)) * (255.0 / 224.0);
    let v = (textureSample(tex_v, samp, in.uv).r - (128.0 / 255.0)) * (255.0 / 224.0);
    let r = y + 1.5748 * v;
    let g = y - 0.1873 * u - 0.4681 * v;
    let b = y + 1.8556 * u;
    return vec4<f32>(clamp(vec3<f32>(r, g, b), vec3<f32>(0.0), vec3<f32>(1.0)), 1.0);
}
"#;

pub fn run_viewer(port: u16, peer: Option<IpAddr>, title: String) -> Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    let playback = match PipeWireAudioPlayback::start() {
        Ok(p) => Some(p),
        Err(e) => {
            warn!("Audio playback unavailable: {e:#}");
            None
        }
    };
    let audio_buf = playback.as_ref().map(|p| Arc::clone(&p.samples));

    let (frame_tx, frame_rx) = std::sync::mpsc::sync_channel::<YuvFrame>(4);
    let stop_dec = Arc::clone(&stop);
    let dec_thread = std::thread::Builder::new()
        .name("karsten-viewer-decode".into())
        .spawn(move || {
            if let Err(e) = run_demux_decode(port, peer, stop_dec, frame_tx, audio_buf) {
                warn!("Decoder exited: {e:#}");
            }
        })?;

    let event_loop = EventLoop::new()?;
    event_loop.set_control_flow(ControlFlow::WaitUntil(
        std::time::Instant::now() + std::time::Duration::from_millis(8),
    ));

    let mut app = ViewerApp {
        title,
        frame_rx,
        stop: Arc::clone(&stop),
        window: None,
        gpu: None,
        latest_frame: None,
        frame_dirty: false,
    };
    let res = event_loop.run_app(&mut app);

    stop.store(true, Ordering::Release);
    if let Some(p) = playback {
        p.stop();
    }
    let _ = dec_thread.join();
    res?;
    Ok(())
}

struct GpuState {
    surface: wgpu::Surface<'static>,
    device: wgpu::Device,
    queue: wgpu::Queue,
    config: wgpu::SurfaceConfiguration,
    pipeline: wgpu::RenderPipeline,
    sampler: wgpu::Sampler,
    bind_group_layout: wgpu::BindGroupLayout,
    uniform_buf: wgpu::Buffer,
    textures: Option<(u32, u32, wgpu::Texture, wgpu::Texture, wgpu::Texture, wgpu::BindGroup)>,
}

struct ViewerApp {
    title: String,
    frame_rx: std::sync::mpsc::Receiver<YuvFrame>,
    stop: Arc<AtomicBool>,
    window: Option<Arc<Window>>,
    gpu: Option<GpuState>,
    latest_frame: Option<YuvFrame>,
    frame_dirty: bool,
}

impl ViewerApp {
    fn init_gpu(&mut self, window: Arc<Window>) {
        let size = window.inner_size();
        let instance = wgpu::Instance::default();
        let surface = instance.create_surface(Arc::clone(&window)).unwrap();
        let adapter = pollster::block_on(instance.request_adapter(&wgpu::RequestAdapterOptions {
            power_preference: wgpu::PowerPreference::LowPower,
            compatible_surface: Some(&surface),
            force_fallback_adapter: false,
        }))
        .expect("No suitable GPU adapter found");

        let (device, queue) =
            pollster::block_on(adapter.request_device(&wgpu::DeviceDescriptor::default(), None))
                .expect("Failed to create wgpu device");

        let caps = surface.get_capabilities(&adapter);
        let format = caps
            .formats
            .iter()
            .copied()
            .find(|f| !f.is_srgb())
            .unwrap_or(caps.formats[0]);

        let config = wgpu::SurfaceConfiguration {
            usage: wgpu::TextureUsages::RENDER_ATTACHMENT,
            format,
            width: size.width.max(1),
            height: size.height.max(1),
            present_mode: wgpu::PresentMode::Fifo,
            alpha_mode: caps.alpha_modes[0],
            view_formats: vec![],
            desired_maximum_frame_latency: 1,
        };
        surface.configure(&device, &config);

        let shader = device.create_shader_module(wgpu::ShaderModuleDescriptor {
            label: Some("yuv_shader"),
            source: wgpu::ShaderSource::Wgsl(YUV_SHADER.into()),
        });

        let sampler = device.create_sampler(&wgpu::SamplerDescriptor {
            mag_filter: wgpu::FilterMode::Linear,
            min_filter: wgpu::FilterMode::Linear,
            ..Default::default()
        });

        let uniform_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
            label: Some("scale_uniform"),
            contents: bytemuck_f32(&[1.0f32, 1.0f32]),
            usage: wgpu::BufferUsages::UNIFORM | wgpu::BufferUsages::COPY_DST,
        });

        let bind_group_layout = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
            label: Some("yuv_bgl"),
            entries: &[
                tex_entry(0),
                tex_entry(1),
                tex_entry(2),
                wgpu::BindGroupLayoutEntry {
                    binding: 3,
                    visibility: wgpu::ShaderStages::FRAGMENT,
                    ty: wgpu::BindingType::Sampler(wgpu::SamplerBindingType::Filtering),
                    count: None,
                },
                wgpu::BindGroupLayoutEntry {
                    binding: 4,
                    visibility: wgpu::ShaderStages::VERTEX,
                    ty: wgpu::BindingType::Buffer {
                        ty: wgpu::BufferBindingType::Uniform,
                        has_dynamic_offset: false,
                        min_binding_size: None,
                    },
                    count: None,
                },
            ],
        });

        let pipeline_layout = device.create_pipeline_layout(&wgpu::PipelineLayoutDescriptor {
            label: Some("yuv_pl"),
            bind_group_layouts: &[&bind_group_layout],
            push_constant_ranges: &[],
        });

        let pipeline = device.create_render_pipeline(&wgpu::RenderPipelineDescriptor {
            label: Some("yuv_pipeline"),
            layout: Some(&pipeline_layout),
            vertex: wgpu::VertexState {
                module: &shader,
                entry_point: Some("vs_main"),
                buffers: &[],
                compilation_options: Default::default(),
            },
            fragment: Some(wgpu::FragmentState {
                module: &shader,
                entry_point: Some("fs_main"),
                targets: &[Some(wgpu::ColorTargetState {
                    format,
                    blend: Some(wgpu::BlendState::REPLACE),
                    write_mask: wgpu::ColorWrites::ALL,
                })],
                compilation_options: Default::default(),
            }),
            primitive: wgpu::PrimitiveState {
                topology: wgpu::PrimitiveTopology::TriangleStrip,
                ..Default::default()
            },
            depth_stencil: None,
            multisample: wgpu::MultisampleState::default(),
            multiview: None,
            cache: None,
        });

        self.gpu = Some(GpuState {
            surface,
            device,
            queue,
            config,
            pipeline,
            sampler,
            bind_group_layout,
            uniform_buf,
            textures: None,
        });
    }

    fn render(&mut self) {
        while let Ok(f) = self.frame_rx.try_recv() {
            self.latest_frame = Some(f);
        }
        let (Some(gpu), Some(frame)) = (self.gpu.as_mut(), self.latest_frame.as_ref()) else {
            return;
        };

        let needs_tex = gpu
            .textures
            .as_ref()
            .is_none_or(|(w, h, ..)| *w != frame.width || *h != frame.height);
        if needs_tex {
            let ty = create_r8_tex(&gpu.device, frame.width, frame.height);
            let tu = create_r8_tex(&gpu.device, frame.width.div_ceil(2), frame.height.div_ceil(2));
            let tv = create_r8_tex(&gpu.device, frame.width.div_ceil(2), frame.height.div_ceil(2));
            let bg = gpu.device.create_bind_group(&wgpu::BindGroupDescriptor {
                label: Some("yuv_bg"),
                layout: &gpu.bind_group_layout,
                entries: &[
                    wgpu::BindGroupEntry {
                        binding: 0,
                        resource: wgpu::BindingResource::TextureView(
                            &ty.create_view(&Default::default()),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 1,
                        resource: wgpu::BindingResource::TextureView(
                            &tu.create_view(&Default::default()),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 2,
                        resource: wgpu::BindingResource::TextureView(
                            &tv.create_view(&Default::default()),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 3,
                        resource: wgpu::BindingResource::Sampler(&gpu.sampler),
                    },
                    wgpu::BindGroupEntry {
                        binding: 4,
                        resource: gpu.uniform_buf.as_entire_binding(),
                    },
                ],
            });
            gpu.textures = Some((frame.width, frame.height, ty, tu, tv, bg));
        }

        let (_, _, ty, tu, tv, bg) = gpu.textures.as_ref().unwrap();
        if self.frame_dirty {
            upload_r8(&gpu.queue, ty, frame.width, frame.height, &frame.y);
            upload_r8(
                &gpu.queue,
                tu,
                frame.width.div_ceil(2),
                frame.height.div_ceil(2),
                &frame.u,
            );
            upload_r8(
                &gpu.queue,
                tv,
                frame.width.div_ceil(2),
                frame.height.div_ceil(2),
                &frame.v,
            );
            self.frame_dirty = false;
        }

        // Aspect-preserving letterboxing
        let win_aspect = gpu.config.width as f32 / gpu.config.height.max(1) as f32;
        let vid_aspect = frame.width as f32 / frame.height.max(1) as f32;
        let (sx, sy) = if win_aspect > vid_aspect {
            (vid_aspect / win_aspect, 1.0)
        } else {
            (1.0, win_aspect / vid_aspect)
        };
        gpu.queue
            .write_buffer(&gpu.uniform_buf, 0, bytemuck_f32(&[sx, sy]));

        let output = match gpu.surface.get_current_texture() {
            Ok(tex) => tex,
            Err(wgpu::SurfaceError::Lost | wgpu::SurfaceError::Outdated) => {
                gpu.surface.configure(&gpu.device, &gpu.config);
                return;
            }
            Err(_) => return,
        };
        let view = output.texture.create_view(&Default::default());
        let mut encoder = gpu.device.create_command_encoder(&Default::default());
        {
            let mut pass = encoder.begin_render_pass(&wgpu::RenderPassDescriptor {
                label: Some("yuv_pass"),
                color_attachments: &[Some(wgpu::RenderPassColorAttachment {
                    view: &view,
                    resolve_target: None,
                    ops: wgpu::Operations {
                        load: wgpu::LoadOp::Clear(wgpu::Color::BLACK),
                        store: wgpu::StoreOp::Store,
                    },
                })],
                depth_stencil_attachment: None,
                occlusion_query_set: None,
                timestamp_writes: None,
            });
            pass.set_pipeline(&gpu.pipeline);
            pass.set_bind_group(0, bg, &[]);
            pass.draw(0..4, 0..1);
        }
        gpu.queue.submit(std::iter::once(encoder.finish()));
        output.present();
    }
}

impl ApplicationHandler for ViewerApp {
    fn resumed(&mut self, event_loop: &ActiveEventLoop) {
        if self.window.is_none() {
            let attrs = Window::default_attributes()
                .with_title(format!("karsten — {}", self.title))
                .with_inner_size(winit::dpi::LogicalSize::new(1280.0, 720.0));
            let win = Arc::new(event_loop.create_window(attrs).unwrap());
            self.init_gpu(Arc::clone(&win));
            self.window = Some(win);
        }
    }

    fn window_event(&mut self, event_loop: &ActiveEventLoop, _id: WindowId, event: WindowEvent) {
        match event {
            WindowEvent::CloseRequested => {
                self.stop.store(true, Ordering::Release);
                event_loop.exit();
            }
            WindowEvent::Resized(new_size) => {
                if let Some(gpu) = self.gpu.as_mut() {
                    gpu.config.width = new_size.width.max(1);
                    gpu.config.height = new_size.height.max(1);
                    gpu.surface.configure(&gpu.device, &gpu.config);
                }
            }
            WindowEvent::KeyboardInput { event, .. }
                if event.state == ElementState::Pressed =>
            {
                let toggle_fs = matches!(
                    event.logical_key,
                    Key::Named(NamedKey::F11)
                ) || matches!(event.logical_key.as_ref(), Key::Character("f" | "F"));
                if toggle_fs {
                    if let Some(win) = self.window.as_ref() {
                        let fs = if win.fullscreen().is_some() {
                            None
                        } else {
                            Some(Fullscreen::Borderless(None))
                        };
                        win.set_fullscreen(fs);
                    }
                } else if matches!(event.logical_key, Key::Named(NamedKey::Escape)) {
                    if let Some(win) = self.window.as_ref() {
                        win.set_fullscreen(None);
                    }
                }
            }
            WindowEvent::RedrawRequested => {
                self.render();
            }
            _ => {}
        }
    }

    fn about_to_wait(&mut self, event_loop: &ActiveEventLoop) {
        while let Ok(f) = self.frame_rx.try_recv() {
            self.latest_frame = Some(f);
            self.frame_dirty = true;
        }
        if self.frame_dirty
            && let Some(win) = self.window.as_ref()
        {
            win.request_redraw();
        }
        event_loop.set_control_flow(ControlFlow::WaitUntil(
            std::time::Instant::now() + std::time::Duration::from_millis(8),
        ));
    }
}

fn tex_entry(binding: u32) -> wgpu::BindGroupLayoutEntry {
    wgpu::BindGroupLayoutEntry {
        binding,
        visibility: wgpu::ShaderStages::FRAGMENT,
        ty: wgpu::BindingType::Texture {
            sample_type: wgpu::TextureSampleType::Float { filterable: true },
            view_dimension: wgpu::TextureViewDimension::D2,
            multisampled: false,
        },
        count: None,
    }
}

fn create_r8_tex(device: &wgpu::Device, width: u32, height: u32) -> wgpu::Texture {
    device.create_texture(&wgpu::TextureDescriptor {
        label: Some("yuv_plane"),
        size: wgpu::Extent3d {
            width: width.max(1),
            height: height.max(1),
            depth_or_array_layers: 1,
        },
        mip_level_count: 1,
        sample_count: 1,
        dimension: wgpu::TextureDimension::D2,
        format: wgpu::TextureFormat::R8Unorm,
        usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
        view_formats: &[],
    })
}

fn upload_r8(queue: &wgpu::Queue, tex: &wgpu::Texture, w: u32, h: u32, data: &[u8]) {
    if data.len() < (w as usize) * (h as usize) {
        return;
    }
    queue.write_texture(
        wgpu::TexelCopyTextureInfo {
            texture: tex,
            mip_level: 0,
            origin: wgpu::Origin3d::ZERO,
            aspect: wgpu::TextureAspect::All,
        },
        data,
        wgpu::TexelCopyBufferLayout {
            offset: 0,
            bytes_per_row: Some(w),
            rows_per_image: Some(h),
        },
        wgpu::Extent3d {
            width: w,
            height: h,
            depth_or_array_layers: 1,
        },
    );
}

fn bytemuck_f32(floats: &[f32]) -> &[u8] {
    unsafe {
        std::slice::from_raw_parts(floats.as_ptr() as *const u8, std::mem::size_of_val(floats))
    }
}
