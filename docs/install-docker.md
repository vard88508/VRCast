# Install with Docker Compose

Install VRCast on **Linux** using one Compose file. You need Docker Engine, [Compose 2.23.1 or later](https://docs.docker.com/reference/compose-file/configs/) and a public IP or hostname. No Git, source checkout or Rust build is needed. Caddy handles HTTPS automatically.

On a fresh Debian host, start with the [Docker installation guide](https://docs.docker.com/engine/install/debian/).

## Install

Open inbound TCP **80** (certificate issuance and renewal), **443** (browser) and **554** (playback). If another web server already owns port 80 or 443, use [your existing proxy](#use-an-existing-https-proxy) instead.

For a **new install**, replace `stream.example.com` below with your public IP or hostname, without `https://` or a port:

```sh
mkdir -p ~/vrcast/data && cd ~/vrcast
curl -fsSLO https://raw.githubusercontent.com/vard88508/VRCast/main/compose.yaml
printf 'VRCAST_HOST=%s\n' 'stream.example.com' > .env
docker compose up -d
```

Open `https://YOUR_HOST/status`. Once the certificate is ready it should say `ok`. On [vrcast.net](https://vrcast.net), choose **Custom Server** and enter `https://YOUR_HOST`, without `/status`. If it fails, run `docker compose logs --tail=100`. Prefix Docker commands with `sudo` if required on your machine.

## Change settings

| What to change | Where | Apply it |
| --- | --- | --- |
| Public host, ports or image | `.env` next to `compose.yaml` | `docker compose up -d` |
| Server name, publishing password, presets or limits | Create or edit `data/VRCast.conf` | `docker compose restart vrcast` |
| Blocked stream IDs | `data/blacklist.txt` | Reloaded every minute; no restart |

For example, add `SERVER_NAME=My Server` to `data/VRCast.conf`. You only need to set values you want to change. See [server configuration](configuration.md) for all settings. To use port 8443 instead of 443, set `VRCAST_HTTPS_PORT=8443`, open it and include `:8443` in the API URL. Keep port 80 reachable.

## Update

From `~/vrcast`, the usual image update is one command:

```sh
docker compose up -d --pull always
```

Settings and certificates stay in place. Replacing a running server interrupts its streams. If a release also changes the deployment file, download the new `compose.yaml` before updating; keep your existing `.env` and `data/`.

## Stop or uninstall

- **Pause:** `docker compose stop`. Run `docker compose up -d` to start again.
- **Uninstall:** `docker compose down` removes the containers but keeps `.env`, `data/` and the certificate volumes for a reinstall.
- **Permanent removal:** use `docker compose down --volumes` only if you also want to delete Caddy's certificates and account data. Back up any settings and cluster keys in `data/` before deleting the installation directory.

## Use an existing HTTPS proxy

Set `VRCAST_HOST` as above, but start **only** `docker compose up -d vrcast`. For updates use `docker compose up -d --pull always vrcast`. Your proxy handles HTTPS; it must preserve `Host`, support WebSocket upgrades and **overwrite** `X-Real-IP` with the connecting client's IP. Example for Caddy on the same host:

```caddyfile
stream.example.com {
    reverse_proxy 127.0.0.1:8080 {
        header_up X-Real-IP {remote_host}
    }
}
```

Leave the internal API port on loopback. Players still connect directly to the RTSP port.
