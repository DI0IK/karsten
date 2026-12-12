{
  description = "karsten: Low-latency wireless display daemon (karstend) and TUI/CLI (cast)";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
  };

  outputs =
    {
      self,
      nixpkgs,
    }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
    in
    {
      packages = forAllSystems (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
        in
        {
          karsten = pkgs.rustPlatform.buildRustPackage {
            pname = "karsten";
            version = "0.1.0";
            src = self;
            cargoLock.lockFile = ./Cargo.lock;

            nativeBuildInputs = with pkgs; [
              cmake
              pkg-config
              makeWrapper
              rustPlatform.bindgenHook
            ];

            buildInputs = with pkgs; [
              ffmpeg_7
              pipewire
              libva
              wayland
              libxkbcommon
              vulkan-loader
              libGL
              libx11
              libxcursor
              libxi
              libxrandr
            ];

            preBuild = ''
              unset AWS_LC_SYS_USE_SYSTEM
            '';

            preCheck = ''
              unset AWS_LC_SYS_USE_SYSTEM
            '';

            postInstall = ''
              wrapProgram "$out/bin/karstend" \
                --prefix PATH : "${pkgs.lib.makeBinPath [ pkgs.slurp pkgs.hyprland ]}"
              wrapProgram "$out/bin/karsten" \
                --prefix PATH : "${pkgs.lib.makeBinPath [ pkgs.slurp pkgs.hyprland ]}" \
                --prefix LD_LIBRARY_PATH : "${pkgs.lib.makeLibraryPath [ pkgs.wayland pkgs.libxkbcommon pkgs.vulkan-loader pkgs.libGL pkgs.libx11 pkgs.libxcursor pkgs.libxi pkgs.libxrandr ]}"
            '';
          };

          default = self.packages.${system}.karsten;
        }
      );

      devShells = forAllSystems (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
        in
        {
          default = pkgs.mkShell {
            nativeBuildInputs = with pkgs; [
              cargo
              rustc
              rust-analyzer
              clippy
              rustfmt
              pkg-config
              rustPlatform.bindgenHook
            ];
            buildInputs = with pkgs; [
              ffmpeg_7
              pipewire
              libva
              wayland
              libxkbcommon
              vulkan-loader
              libGL
              libx11
              libxcursor
              libxi
              libxrandr
              slurp
            ];
          };
        }
      );

      nixosModules.default =
        {
          config,
          lib,
          pkgs,
          ...
        }:
        let
          cfg = config.services.karsten;
        in
        {
          options.services.karsten = {
            enable = lib.mkEnableOption "karsten wireless display daemon and CLI/TUI";

            package = lib.mkOption {
              type = lib.types.package;
              default = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
              description = "The karsten package to install.";
            };

            receiver = {
              enable = lib.mkOption {
                type = lib.types.bool;
                default = true;
                description = "Enable wireless display receiver (Sink) mode by default.";
              };
              deviceName = lib.mkOption {
                type = lib.types.str;
                default = config.networking.hostName;
                description = "Device name advertised to casting sources.";
              };
              protocols = lib.mkOption {
                type = lib.types.listOf (lib.types.enum [ "miracast_p2p" "ms_mice" ]);
                default = [ "miracast_p2p" "ms_mice" ];
                description = "Enabled receiver protocols.";
              };
              preferredPairing = lib.mkOption {
                type = lib.types.enum [ "pin_display" "pbc" ];
                default = "pin_display";
                description = "Preferred Miracast P2P pairing method.";
              };
              autoAcceptPbc = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Automatically accept Push-Button / LAN pairing requests without prompting.";
              };
            };
          };

          config = lib.mkIf cfg.enable {
            users.groups.karsten = { };
            users.groups.karsten-sys = { };
            users.users.karsten-sys = {
              isSystemUser = true;
              group = "karsten-sys";
              description = "Privilege-separated P2P and uinput service for karsten";
            };

            boot.kernelModules = [ "uinput" ];

            environment.systemPackages = [ cfg.package ];

            environment.etc."karsten/config.toml".text = ''
              [receiver]
              enabled = ${lib.boolToString cfg.receiver.enable}
              device_name = ${builtins.toJSON cfg.receiver.deviceName}
              protocols = ${builtins.toJSON cfg.receiver.protocols}
              preferred_pairing = ${builtins.toJSON cfg.receiver.preferredPairing}
              auto_accept_pbc = ${lib.boolToString cfg.receiver.autoAcceptPbc}
            '';

            services.dbus.packages = [
              (pkgs.writeTextDir "share/dbus-1/system.d/karsten-wpa-sysd.conf" ''
                <!DOCTYPE busconfig PUBLIC
                 "-//freedesktop//DTD D-BUS Bus Configuration 1.0//EN"
                 "http://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
                <busconfig>
                  <policy user="karsten-sys">
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Properties"/>
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Introspectable"/>
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="fi.w1.wpa_supplicant1"/>
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="fi.w1.wpa_supplicant1.Interface.P2PDevice"/>
                    <allow receive_sender="fi.w1.wpa_supplicant1"
                           receive_type="signal"/>
                  </policy>
                </busconfig>
              '')
            ];

            services.udev.extraRules = lib.mkAfter ''
              ACTION=="add|remove", SUBSYSTEM=="net", KERNEL=="p2p-*", ENV{DEVTYPE}=="wlan", RUN="${lib.getExe' pkgs.coreutils "true"}"
              KERNEL=="uinput", OWNER="karsten-sys", MODE="0600"
            '';

            systemd.sockets.karsten-sysd = {
              description = "karsten-sysd P2P and uinput socket";
              wantedBy = [ "sockets.target" ];
              socketConfig = {
                ListenStream = "/run/karsten-sysd.sock";
                SocketUser = "karsten-sys";
                SocketGroup = "karsten";
                SocketMode = "0660";
              };
            };

            systemd.services.karsten-sysd = {
              description = "karsten privilege-separated P2P and uinput service";
              requires = [ "karsten-sysd.socket" ];
              after = [ "karsten-sysd.socket" ];
              serviceConfig = {
                ExecStart = "${cfg.package}/bin/karsten-sysd";
                User = "karsten-sys";
                Group = "karsten-sys";
                ProtectSystem = "strict";
                ProtectHome = true;
                PrivateTmp = true;
                NoNewPrivileges = true;
                CapabilityBoundingSet = [ "CAP_NET_ADMIN" "CAP_NET_RAW" "CAP_NET_BIND_SERVICE" ];
                AmbientCapabilities = [ "CAP_NET_ADMIN" "CAP_NET_RAW" "CAP_NET_BIND_SERVICE" ];
                RestrictAddressFamilies = [ "AF_UNIX" "AF_INET" "AF_NETLINK" "AF_PACKET" ];
              };
            };

            systemd.user.services.karstend = {
              description = "karsten wireless display daemon";
              after = [ "graphical-session.target" ];
              partOf = [ "graphical-session.target" ];
              wantedBy = [ "graphical-session.target" ];
              serviceConfig = {
                ExecStart = "${cfg.package}/bin/karstend";
                Restart = "on-failure";
                RestartSec = 2;
              };
            };

            networking.firewall = {
              allowedTCPPorts = [
                7236
                7250
                19001
              ];
              allowedUDPPorts = [
                5353
                7236
              ];
              allowedTCPPortRanges = [
                {
                  from = 32768;
                  to = 60999;
                }
              ];
              allowedUDPPortRanges = [
                {
                  from = 32768;
                  to = 60999;
                }
              ];
              trustedInterfaces = [
                "p2p-wl+"
                "p2p-+"
              ];
            };
          };
        };

      homeManagerModules.default =
        {
          config,
          lib,
          pkgs,
          ...
        }:
        let
          cfg = config.services.karsten;
        in
        {
          options.services.karsten = {
            enable = lib.mkEnableOption "karstend user systemd service";

            package = lib.mkOption {
              type = lib.types.package;
              default = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
              description = "The karsten package providing karstend.";
            };

            receiver = {
              enable = lib.mkOption {
                type = lib.types.bool;
                default = true;
                description = "Enable wireless display receiver (Sink) mode by default.";
              };
              deviceName = lib.mkOption {
                type = lib.types.nullOr lib.types.str;
                default = null;
                description = "Device name advertised to casting sources (defaults to system hostname).";
              };
              protocols = lib.mkOption {
                type = lib.types.listOf (lib.types.enum [ "miracast_p2p" "ms_mice" ]);
                default = [ "miracast_p2p" "ms_mice" ];
                description = "Enabled receiver protocols.";
              };
              preferredPairing = lib.mkOption {
                type = lib.types.enum [ "pin_display" "pbc" ];
                default = "pin_display";
                description = "Preferred Miracast P2P pairing method.";
              };
              autoAcceptPbc = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Automatically accept Push-Button / LAN pairing requests without prompting.";
              };
            };
          };

          config = lib.mkIf cfg.enable {
            home.packages = [ cfg.package ];

            xdg.configFile."karsten/config.toml".text = ''
              [receiver]
              enabled = ${lib.boolToString cfg.receiver.enable}
              ${lib.optionalString (cfg.receiver.deviceName != null) "device_name = ${builtins.toJSON cfg.receiver.deviceName}"}
              protocols = ${builtins.toJSON cfg.receiver.protocols}
              preferred_pairing = ${builtins.toJSON cfg.receiver.preferredPairing}
              auto_accept_pbc = ${lib.boolToString cfg.receiver.autoAcceptPbc}
            '';

            systemd.user.services.karstend = {
              Unit = {
                Description = "karsten wireless display daemon";
                After = [ "graphical-session.target" ];
                PartOf = [ "graphical-session.target" ];
              };
              Service = {
                ExecStart = "${cfg.package}/bin/karstend";
                Restart = "on-failure";
                RestartSec = 2;
              };
              Install = {
                WantedBy = [ "graphical-session.target" ];
              };
            };
          };
        };
    };
}
