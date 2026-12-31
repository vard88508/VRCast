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

### Option A: Native TLS with an external certificate
 
Save your certificate chain as `/opt/vrcast/fullchain.pem` and your private key as `/opt/vrcast/privkey.pem`.
Then set owner and permissions:
 
```sh
sudo chown root:vrcast /opt/vrcast/fullchain.pem /opt/vrcast/privkey.pem
sudo chmod 0644 /opt/vrcast/fullchain.pem
sudo chmod 0640 /opt/vrcast/privkey.pem
```
 
The private key stays owned by root and is read-only for the service. Then set in `/opt/vrcast/VRCast.conf`:
 
```ini
TLS_CERT_PATH=/opt/vrcast/fullchain.pem
TLS_KEY_PATH=/opt/vrcast/privkey.pem
```
 
After every renewal, replace both files, check their owner and permissions, and restart the service.

### Option B: Let's Encrypt with Certbot

First [install and configure Certbot](https://certbot.eff.org/) and issue a certificate for your domain or IP address. This example uses `example.com`.
 
A deploy hook can then copy the certificate files automatically. Create `/etc/letsencrypt/renewal-hooks/deploy/restart-vrcast.sh` with `sudoedit` and set `LINEAGE` to your certificate directory:
 
```sh
#!/usr/bin/env bash
set -euo pipefail
 
LINEAGE=/etc/letsencrypt/live/example.com
DEST=/opt/vrcast
 
# Deploy hooks run for every renewed certificate; only handle ours.
# The variable is empty when the script is run manually.
if [[ -n "${RENEWED_LINEAGE:-}" && "$RENEWED_LINEAGE" != "$LINEAGE" ]]; then
    exit 0
fi
 
install -m 0644 -o root -g vrcast "$LINEAGE/fullchain.pem" "$DEST/fullchain.pem.new"
install -m 0640 -o root -g vrcast "$LINEAGE/privkey.pem" "$DEST/privkey.pem.new"
mv -f "$DEST/fullchain.pem.new" "$DEST/fullchain.pem"
mv -f "$DEST/privkey.pem.new" "$DEST/privkey.pem"
 
# Skipped during first-time setup, before the service is running.
if systemctl is-active --quiet VRCast.service; then
    systemctl restart VRCast.service
fi
```
 
Make it executable and run it once to copy the current certificate:
 
```sh
sudo chmod 0755 /etc/letsencrypt/renewal-hooks/deploy/restart-vrcast.sh
sudo /etc/letsencrypt/renewal-hooks/deploy/restart-vrcast.sh
```
 
Then set in `/opt/vrcast/VRCast.conf`:
 
```ini
TLS_CERT_PATH=/opt/vrcast/fullchain.pem
TLS_KEY_PATH=/opt/vrcast/privkey.pem
```

## Create and start the service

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

Create `~/update-vrcast.sh` as the **same user that built VRCast**. If your source checkout is not in `~/VRCast`, adjust `SRC`:
 
```sh
#!/usr/bin/env bash
# Update VRCast from source and restart the service.
set -euo pipefail
 
SRC="$HOME/VRCast/server"
BIN=/opt/vrcast/VRCast
SERVICE=VRCast.service
 
cd "$SRC"
old=$(git rev-parse HEAD)
git pull --ff-only
git --no-pager log --oneline "$old..HEAD"
 
# Show changed default settings at the end, even if the update fails.
changes=$(git diff -U0 "$old..HEAD" -- .env.example | grep '^[-+][A-Z]' || true)
show_changes() {
    if [ -n "$changes" ]; then
        printf '\n%s\n' "NOTE: This update changed the example settings (- old, + new):"
        printf '%s\n' "$changes"
        echo "Your settings were not modified. New options use their defaults, but"
        echo "renamed or removed ones may be ignored. Check /opt/vrcast/VRCast.conf."
    fi
}
trap show_changes EXIT
cargo build --release --locked
 
if sudo cmp -s target/release/VRCast "$BIN"; then
    echo "Already up to date, service not restarted."
    exit 0
fi
 
# Keep the previous binary, then swap in the new one.
sudo cp -p "$BIN" "$BIN.old"
sudo install -m 0755 target/release/VRCast "$BIN.new"
sudo mv -f "$BIN.new" "$BIN"
 
# Roll back if the service does not stay up.
if sudo systemctl restart "$SERVICE" && sleep 5 && systemctl is-active --quiet "$SERVICE"; then
    echo "Update done, $SERVICE is running."
else
    echo "ERROR: $SERVICE failed to start, restoring the previous binary." >&2
    sudo mv -f "$BIN.old" "$BIN"
    sudo systemctl restart "$SERVICE" || true
    echo "Check: sudo journalctl -u $SERVICE -n 50" >&2
    exit 1
fi
```
 
Make it executable once:
 
```sh
chmod 0700 ~/update-vrcast.sh
```
 
Then run it for every update, without `sudo`; it asks for `sudo` only when needed:
 
```sh
~/update-vrcast.sh
```
 
Only the binary is replaced; the previous one is kept as `/opt/vrcast/VRCast.old`. Settings stay in place; active streams disconnect on restart. If nothing changed, the service is not restarted. If the example settings changed, the script lists them at the end so you can check your `VRCast.conf`.

## Stop or uninstall

To pause: `sudo systemctl stop VRCast.service`. To uninstall:

```sh
sudo systemctl disable --now VRCast.service
sudo rm -f /etc/systemd/system/VRCast.service /opt/vrcast/VRCast /opt/vrcast/VRCast.old
sudo systemctl daemon-reload
```

This keeps your configuration, blacklist and certificates. For permanent removal, back up anything you need, then remove the remaining installation directory and the dedicated `vrcast` user if no other service uses them. You can delete the source checkout separately.
