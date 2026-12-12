# karsten

Low-latency wireless display daemon (`karstend`), TUI/CLI + MPEG-TS viewer (`karsten`), and privilege-separated P2P & `uinput` system service (`karsten-sysd`) for Linux / Wayland.

Supports both **outgoing casting (Source)** and **incoming screen mirroring (Sink)** over Miracast Wi-Fi Direct and MS-MICE, without any NetworkManager patches.

## Architecture

- **`karsten-sysd`** (system service, `karsten-sys` user, `/run/karsten-sysd.sock`):
  - Talks directly to `wpa_supplicant` (`fi.w1.wpa_supplicant1.Interface.P2PDevice`) over D-Bus for both Source and Sink Wi-Fi Direct connections.
  - Pure-Rust `SIOCSIFADDR`/`SIOCSIFFLAGS` interface configuration, `AF_PACKET` DHCPv4 client, and `SO_BINDTODEVICE` UDP DHCPv4 server (no external `dhclient`/`dnsmasq` needed).
  - Owns `/dev/uinput` (`0600`) and exposes a virtual touchscreen (`karsten-uibc-touch`) for Source-side UIBC touch injection.
  - Verifies `SO_PEERCRED` so only `karstend` can connect.
- **`karstend`** (user session service, `/run/user/$UID/karstend.sock`):
  - Manages outgoing Source backends (Miracast, MS-MICE, Chromecast, AirPlay), `xdg-desktop-portal` + PipeWire capture, and FFmpeg encoding.
  - Runs `ReceiverSupervisor` for incoming Miracast P2P and MS-MICE sessions, desktop pairing notifications (`org.freedesktop.Notifications` PIN/PBC), and spawns `karsten viewer`.
  - Auto-pauses idle P2P `Listen` while the TUI is open for Source discovery, and resumes `Listen` immediately when the TUI closes.
- **`karsten`** (CLI, TUI, and `karsten viewer`):
  - Interactive TUI and CLI for casting, status, and receiver control.
  - `karsten viewer`: Hardware-accelerated `winit` + `wgpu` YUV420P window with FFmpeg MPEG-TS/RTP demuxing, PipeWire audio playback (50 ms jitter buffer), and UIBC mouse/touch/scroll/keyboard input forwarding.

---

## Features

### Outgoing Casting (Source)
- **Miracast (Wi-Fi Direct)**: Direct `wpa_supplicant` P2P discovery & GO negotiation, PIN/PBC pairing, RTSP M1–M7 server, and MPEG-TS/RTP/UDP streaming.
- **MS-MICE (Miracast over Infrastructure)**: mDNS (`_display._tcp.local.`) discovery + TCP projection handshake over LAN reusing the RTSP + MPEG-TS/RTP pipeline.
- **Chromecast**: mDNS (`_googlecast._tcp.local.`) discovery, TLS/Protobuf CastChannel, Default Media Receiver (`CC1AD845`) launch, and local HTTP fragmented MP4 (`fMP4`) live streaming.
- **AirPlay Screen Mirroring**: mDNS (`_airplay._tcp.local.`) discovery, HAP/PIN pairing (`POST /pair-pin-start`, SRP-6a `/pair-setup`), and H.264 AVCC mirroring (`POST /stream`). *(Receivers enforcing FairPlay SAP v3 DRM are not supported.)*
- **Capture & Encoding**:
  - **Mirror**, **Extend** (Hyprland virtual headless monitor `karsten-ext`), and **Region** (`slurp` crop) capture via `xdg-desktop-portal` + PipeWire.
  - Aspect-preserving scaling with black YUV padding (letterbox/pillarbox).
  - FFmpeg `h264_vaapi` hardware encoding with automatic `libx264` (`zerolatency`) fallback.
  - Optional PipeWire system-sink audio capture (`--audio` / `[a]`) encoded as AAC-LC.
- **Source-side Touch Receive (UIBC)**: Opt-in per session (`--touch` / `[t]`), decoding WFD UIBC Generic Touch events and injecting them via `karsten-sysd`.

### Incoming Mirroring (Sink / Receiver)
- **Miracast P2P Sink**: Advertises WFD `PrimarySink` IEs, handles both `GONegotiationRequest`/`ProvisionDiscovery` and Samsung Smart View `InvitationReceived` flows, runs RTSP M1–M7 client (`rtsp_sink`), and spawns `karsten viewer`.
- **MS-MICE Receiver**: Advertises `_display._tcp.local.` on TCP `:7250` for Windows 10/11 "Cast" / infrastructure Miracast.
- **Desktop Pairing Notifications**: Shows 8-digit WPS PIN (`DisplayPin`) or Accept/Decline (`PushButton`) desktop notifications.
- **Sink-side Input Forwarding (UIBC)**: When enabled by the Source in RTSP M4, `karsten viewer` forwards mouse clicks/drags, touch, scroll wheel, and keyboard input back to the Source over UIBC. (`F11` toggles fullscreen when UIBC is active; `f`/`F` and `Escape` are forwarded to the remote device.)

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

# Control incoming receiver (Sink) mode
karsten receiver status
karsten receiver enable
karsten receiver disable
karsten stop-receiving
```

---

## Configuration

`karstend` loads `~/.config/karsten/config.toml` if present, falling back to `/etc/karsten/config.toml`:

```toml
[receiver]
enabled = true
device_name = "fw13"
protocols = ["miracast_p2p", "ms_mice"]
preferred_pairing = "pin_display" # or "pbc"
auto_accept_pbc = false           # set true to auto-accept Push-Button requests without a prompt
```

---

## NixOS Setup

Add the flake to your NixOS configuration and enable `services.karsten`:

```nix
{
  services.karsten = {
    enable = true;
    receiver = {
      enable = true;
      deviceName = "fw13";
      protocols = [ "miracast_p2p" "ms_mice" ];
      preferredPairing = "pin_display";
      autoAcceptPbc = false;
    };
  };

  users.users.<your-user>.extraGroups = [ "karsten" ];
}
```

The NixOS module automatically configures `karsten-sysd`, the `karstend` user service, `wpa_supplicant` D-Bus policies, `uinput` udev rules, `/etc/karsten/config.toml`, and firewall ports.

---

## Building, Testing & Debugging

```bash
cargo test
cargo clippy --all-targets
nix build
```

Both `karsten-sysd` and `karstend` default to `RUST_LOG=info`. Set `RUST_LOG=debug` on either service for verbose P2P D-Bus signals, RTSP message traces, and notification/UIBC diagnostics:

```bash
journalctl -u karsten-sysd -u wpa_supplicant -n 60 --no-pager
journalctl --user -u karstend -n 40 --no-pager
```
