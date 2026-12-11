# karsten

Low-latency wireless display daemon (`karstend`), TUI/CLI (`karsten`), and privilege-separated UIBC touch injector (`karsten-inputd`) for Linux / Wayland.

## Features

- **Multi-Protocol Discovery & Casting**
  - **Miracast (Wi-Fi Direct)**: NetworkManager P2P discovery, PIN/PBC pairing, RTSP M1–M7 server, and MPEG-TS/RTP/UDP streaming.
  - **MS-MICE (Miracast over Infrastructure)**: mDNS (`_display._tcp.local.`) discovery + TCP projection handshake over LAN reusing the RTSP + MPEG-TS/RTP pipeline.
  - **Chromecast**: mDNS (`_googlecast._tcp.local.`) discovery, TLS/Protobuf CastChannel, Default Media Receiver (`CC1AD845`) launch, and local HTTP fragmented MP4 (`fMP4`) live streaming.
  - **AirPlay Screen Mirroring**: mDNS (`_airplay._tcp.local.`) discovery, HAP/PIN pairing (`POST /pair-pin-start`, SRP-6a `/pair-setup`), and H.264 AVCC mirroring (`POST /stream`). *(Note: Receivers enforcing FairPlay SAP v3 DRM are not supported.)*
- **Capture & Scaling**
  - **Mirror**, **Extend** (Hyprland virtual headless monitor `karsten-ext`), and **Region** (`slurp` crop) capture modes via `xdg-desktop-portal` + PipeWire.
  - **Aspect-preserving scaling**: Automatically scales, centers, and pads with black YUV borders (letterbox/pillarbox) instead of stretching.
  - **Hardware Encoding**: FFmpeg `h264_vaapi` with automatic `libx264` (`zerolatency`) fallback.
  - **Audio**: Optional PipeWire system-sink audio capture (`--audio` / `[a]`) encoded as AAC-LC.
- **Miracast Touch Receive (UIBC) with Privilege Separation**
  - Opt-in per session (`--touch` / `[t]`).
  - `karstend` decodes WFD UIBC Generic Touch events and forwards them over `/run/karsten-inputd.sock` to `karsten-inputd`.
  - `karsten-inputd` runs as an isolated system user (`karsten-input`), owns `/dev/uinput` (`0600`), verifies `SO_PEERCRED` (`/proc/<pid>/exe == karstend`), and only exposes a virtual touchscreen (`ABS_MT_*`, `BTN_TOUCH` — never a keyboard).

---

## Quick Start

### Launch the TUI
```bash
karsten
```
Keybindings:
- `↑` / `↓` (or `j` / `k`): Select display
- `Enter`: Connect
- `r`: Request PIN on target display
- `m`: Cycle capture mode (`Mirror`, `Extend`, `Region`)
- `a`: Toggle audio (`AAC-LC`)
- `t`: Toggle UIBC touch receive (Miracast / MS-MICE)
- `d`: Disconnect
- `q`: Quit

### CLI Usage
```bash
# List all discovered displays (or filter by protocol)
karsten list
karsten list --protocol chromecast

# Request a PIN to be shown on a Miracast or AirPlay display
karsten request-pin "Living Room TV"

# Cast with audio and opt-in touch receive
karsten connect "Living Room TV" --mode mirror --audio --touch

# Cast an extended 1080p60 virtual monitor on Hyprland
karsten connect "Chromecast" --mode extend --width 1920 --height 1080 --fps 60 --audio

# Check status or disconnect
karsten status
karsten disconnect
```

---

## NixOS Setup

Add the flake to your NixOS configuration and enable both the system module (for NetworkManager P2P patches, firewall ports, `uinput` udev rules, and `karsten-inputd`) and the Home Manager user service (`karstend`):

```nix
{
  services.karsten.enable = true;
  users.users.<your-user>.extraGroups = [ "karsten" "networkmanager" ];
}
```

---

## Building & Testing

```bash
cargo test
cargo clippy --all-targets
nix build
```
