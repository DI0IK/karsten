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
            ];

            preBuild = ''
              unset AWS_LC_SYS_USE_SYSTEM
            '';

            preCheck = ''
              unset AWS_LC_SYS_USE_SYSTEM
            '';

            postInstall = ''
              for bin in karsten karstend; do
                wrapProgram "$out/bin/$bin" \
                  --prefix PATH : "${pkgs.lib.makeBinPath [ pkgs.slurp pkgs.hyprland ]}"
              done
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

            patchNetworkManager = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = ''
                Apply Wi-Fi P2P fixes (PIN/ProvisionDiscovery + join=TRUE for active GOs)
                to networking.networkmanager.package.
              '';
            };
          };

          config = lib.mkIf cfg.enable {
            users.groups.karsten = { };
            users.groups.karsten-input = { };
            users.users.karsten-input = {
              isSystemUser = true;
              group = "karsten-input";
              description = "Privilege-separated uinput touchscreen injector for karsten";
            };

            boot.kernelModules = [ "uinput" ];

            environment.systemPackages = [ cfg.package ];

            networking.networkmanager.package = lib.mkIf cfg.patchNetworkManager (
              pkgs.networkmanager.overrideAttrs (old: {
                patches = (old.patches or [ ]) ++ [ ./nix/nm-p2p-fix.patch ];
              })
            );

            services.dbus.packages = [
              (pkgs.writeTextDir "share/dbus-1/system.d/wpa-supplicant-to-nm.conf" ''
                <!DOCTYPE busconfig PUBLIC
                 "-//freedesktop//DTD D-BUS Bus Configuration 1.0//EN"
                 "http://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
                <busconfig>
                  <policy user="wpa_supplicant">
                    <allow send_destination="org.freedesktop.NetworkManager"
                           send_type="signal"/>
                  </policy>
                </busconfig>
              '')
              (pkgs.writeTextDir "share/dbus-1/system.d/karsten-wpa-readonly.conf" ''
                <!DOCTYPE busconfig PUBLIC
                 "-//freedesktop//DTD D-BUS Bus Configuration 1.0//EN"
                 "http://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
                <busconfig>
                  <policy group="karsten">
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Properties"/>
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Introspectable"/>
                  </policy>
                  <policy group="wheel">
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Properties"/>
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Introspectable"/>
                  </policy>
                  <policy group="networkmanager">
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Properties"/>
                    <allow send_destination="fi.w1.wpa_supplicant1"
                           send_interface="org.freedesktop.DBus.Introspectable"/>
                  </policy>
                </busconfig>
              '')
            ];

            services.udev.extraRules = lib.mkAfter ''
              ACTION=="add|remove", SUBSYSTEM=="net", KERNEL=="p2p-*", ENV{DEVTYPE}=="wlan", RUN="${lib.getExe' pkgs.coreutils "true"}"
              KERNEL=="uinput", OWNER="karsten-input", MODE="0600"
            '';

            systemd.sockets.karsten-inputd = {
              description = "karsten-inputd uinput touchscreen socket";
              wantedBy = [ "sockets.target" ];
              socketConfig = {
                ListenStream = "/run/karsten-inputd.sock";
                SocketUser = "karsten-input";
                SocketGroup = "karsten";
                SocketMode = "0660";
              };
            };

            systemd.services.karsten-inputd = {
              description = "karsten privilege-separated UIBC touchscreen injector";
              requires = [ "karsten-inputd.socket" ];
              after = [ "karsten-inputd.socket" ];
              serviceConfig = {
                ExecStart = "${cfg.package}/bin/karsten-inputd";
                User = "karsten-input";
                Group = "karsten-input";
                ProtectSystem = "strict";
                ProtectHome = true;
                PrivateTmp = true;
                PrivateNetwork = true;
                NoNewPrivileges = true;
                CapabilityBoundingSet = "";
                RestrictAddressFamilies = [ "AF_UNIX" ];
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
          };

          config = lib.mkIf cfg.enable {
            home.packages = [ cfg.package ];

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
