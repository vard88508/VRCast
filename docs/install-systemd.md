# Install on Linux without Docker

This runs the Rust binary as a systemd service. You need Git, a C compiler/linker (on Debian: `git` and `build-essential`), [stable Rust with Cargo](https://rustup.rs/), and either a TLS certificate or an existing HTTPS reverse proxy. **Build as your normal user**; use `sudo` only for installation and service management.

## Install

```sh
git clone https://github.com/vard88508/VRCast.git
cd VRCast/server
cargo build --release --locked
```

Create the `vrcast` service account once. You never log in as this user. It lets systemd run the server without using root or your personal account. The service grants it just the extra permission needed to listen on ports 443 and 554.

```sh
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin vrcast
sudo install -d -m 0750 -o root -g vrcast /opt/vrcast
sudo install -m 0755 target/release/VRCast /opt/vrcast/VRCast
sudo install -m 0640 -o root -g vrcast .env.example /opt/vrcast/VRCast.conf
sudoedit /opt/vrcast/VRCast.conf
```

Choose **one** HTTPS setup before starting:

- **VRCast handles TLS:** set `TLS_CERT_PATH` to your full certificate chain and `TLS_KEY_PATH` to the matching private key. The `vrcast` user needs read access to both and traversal access to their directories; do not make the key world-readable. Open TCP **443** and **554**.
- **Your proxy handles TLS:** set `BIND_ADDR=127.0.0.1:8080`, `TLS_CERT_PATH=none`, `TLS_KEY_PATH=none` and `TRUST_LOOPBACK_PROXY=true`. Use the [proxy example](install-docker.md#use-an-existing-https-proxy). Keep TCP **554** open for players.

Create `/etc/systemd/system/VRCast.service` with `sudoedit`:

```ini
[Unit]
Description=VRCast streaming server
After=network.target

[Service]
User=vrcast
Group=vrcast
WorkingDirectory=/opt/vrcast
ExecStart=/opt/vrcast/VRCast
Restart=on-failure
RestartSec=2
LimitNOFILE=65535
NoNewPrivileges=true
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
AmbientCapabilities=CAP_NET_BIND_SERVICE

[Install]
WantedBy=multi-user.target
```

Start the service and enable it at boot:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now VRCast.service
sudo systemctl status VRCast.service
```

Open `https://YOUR_HOST/status`; it should say `ok`. On [vrcast.net](https://vrcast.net), choose **Custom Server** and enter `https://YOUR_HOST`. To inspect errors: `sudo journalctl -u VRCast.service -n 50`.

## Change settings

Edit `/opt/vrcast/VRCast.conf` with `sudoedit`, then run `sudo systemctl restart VRCast.service`. See [server configuration](configuration.md) for defaults. Restart after renewing native TLS certificates as well. The one exception is `/opt/vrcast/blacklist.txt`: the server rereads it every minute without restarting.

## Update

From the **source checkout's `server/` directory**, not `/opt/vrcast`:

```sh
git pull --ff-only
cargo build --release --locked
sudo install -m 0755 target/release/VRCast /opt/vrcast/VRCast.new
sudo mv /opt/vrcast/VRCast.new /opt/vrcast/VRCast
sudo systemctl restart VRCast.service
```

Only the binary is replaced. Settings stay in place; active streams disconnect on restart.

## Stop or uninstall

To pause: `sudo systemctl stop VRCast.service`. To uninstall:

```sh
sudo systemctl disable --now VRCast.service
sudo rm /etc/systemd/system/VRCast.service /opt/vrcast/VRCast
sudo systemctl daemon-reload
```

This keeps your configuration, blacklist and certificates. For permanent removal, back up anything you need, then remove the remaining installation directory and the dedicated `vrcast` user if no other service uses them. You can delete the source checkout separately.
