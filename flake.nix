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
          gstPlugins = with pkgs.gst_all_1; [
            gstreamer
            gst-plugins-base
            gst-plugins-good
            gst-plugins-bad
            gst-plugins-ugly
            pkgs.pipewire
          ];
          gstPluginPath = pkgs.lib.makeSearchPath "lib/gstreamer-1.0" gstPlugins;
        in
        {
          karsten = pkgs.rustPlatform.buildRustPackage {
            pname = "karsten";
            version = "0.1.0";
            src = self;
            cargoLock.lockFile = ./Cargo.lock;

            nativeBuildInputs = with pkgs; [
              pkg-config
              makeWrapper
            ];

            buildInputs = with pkgs; [
              glib
              gst_all_1.gstreamer
              gst_all_1.gst-plugins-base
              pipewire
            ];

            postInstall = ''
              for bin in karsten karstend; do
                wrapProgram "$out/bin/$bin" \
                  --prefix GST_PLUGIN_SYSTEM_PATH_1_0 : "${gstPluginPath}" \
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
          gstPlugins = with pkgs.gst_all_1; [
            gstreamer
            gst-plugins-base
            gst-plugins-good
            gst-plugins-bad
            gst-plugins-ugly
            pkgs.pipewire
          ];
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
            ];
            buildInputs = with pkgs; [
              glib
              gst_all_1.gstreamer
              gst_all_1.gst-plugins-base
              pipewire
              slurp
            ];
            GST_PLUGIN_SYSTEM_PATH_1_0 = pkgs.lib.makeSearchPath "lib/gstreamer-1.0" gstPlugins;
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
            '';

            networking.firewall = {
              allowedTCPPorts = [
                7236
                7250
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
