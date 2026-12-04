# Server configuration

## Where to edit

| Installation | Server settings | Apply changes |
| --- | --- | --- |
| Docker Compose | `data/VRCast.conf` | `docker compose restart vrcast` |
| Native systemd | `/opt/vrcast/VRCast.conf` | `sudo systemctl restart VRCast.service` |

Use one `KEY=value` per line. For example, this is a complete config for customizing an otherwise default **Docker** server:

```dotenv
SERVER_NAME=Friday Night
SERVER_DESCRIPTION=Music and video for our VRChat world
PASSWORD=change-this-password
```

Only set what you want to change. The server reads files from its **working directory**. Highest priority wins: **process environment > `.env` > `VRCast.conf` > built-in defaults**. An explicitly empty value also overrides lower layers. Full-line `#` comments are allowed; unquoted values are literal. The [server example](../server/.env.example) lists every server setting.

**Docker:** the [top-level `.env`](../.env.example) configures Compose, not the application. `VRCAST_HOST` is required; `VRCAST_HTTPS_PORT` defaults to `443`, `VRCAST_API_PORT` to `8080`, and `VRCAST_RTSP_PORT` to `554`. `VRCAST_IMAGE` optionally overrides the image (default: `ghcr.io/vard88508/vrcast:latest`). Apply those changes with `docker compose up -d`. Compose sets the API and playback bind addresses, the image disables native TLS, and Caddy handles HTTPS.

## Identity and access

| Setting | Meaning and default |
| --- | --- |
| `SERVER_NAME` | Name in the client. Default: `Self-Hosted Instance`. |
| `SERVER_DESCRIPTION` | Optional description in the server picker. Default: empty. |
| `ROOT_REDIRECT_URL` | Redirect target for unknown HTTP paths, including `/`. Default: `https://vrcast.net`. |
| `PASSWORD` | Comma-separated passwords for reading `/info` and publishing. Default: empty (public). **Not** a playback password: anyone with the RTSP link can watch. |
| `ALLOWED_ORIGINS` | Comma-separated browser origins. Include the scheme and nonstandard port, e.g. `http://localhost:5500`. Default: `https://vrcast.net`. Use `*` to allow any origin. This is not a substitute for a password. |
| `RUST_LOG` | Log level: `error`, `warn`, `info`, `debug` or `trace`. Default: `warn`. Trace includes RTSP request headers; use it for troubleshooting. |

## Network and TLS

| Setting | Meaning and default |
| --- | --- |
| `BIND_ADDR` | API and publisher WebSocket listen address. Native default: `0.0.0.0:443`. |
| `TLS_CERT_PATH` | Full certificate chain in PEM format. Native default: `/etc/letsencrypt/live/example.com/fullchain.pem` (replace for your host). |
| `TLS_KEY_PATH` | Matching PEM private key. Native default: `/etc/letsencrypt/live/example.com/privkey.pem`. To disable native TLS, set **both** paths to `none`. |
| `TRUST_LOOPBACK_PROXY` | Trust `X-Real-IP` from a local reverse proxy for bans and per-IP limits. Requires a loopback `BIND_ADDR` and a proxy that overwrites this header. Default: `false`; bundled Compose: `true`. |
| `RTSP_BIND_ADDR` | Player listen address. Default: `0.0.0.0:554`. |
| `RTSP_PUBLIC_BASE` | Leave empty (or `none`) to use the API hostname or IP and the port from `RTSP_BIND_ADDR`. Set e.g. `rtspt://play.example.com:8554` only if players use a different host or an externally mapped port. |

## Video

| Setting | Meaning and default |
| --- | --- |
| `VIDEO` | Allow video publishing. Default: `true`. With `false`, the server accepts only audio and ignores the preset list. |
| `AVAILABLE_VIDEO_QUALITY` | Comma-separated presets, each `widthxheight*fps/bitrate` (video bitrate in kbps). The selected preset sets the sustained video ingest limit. Defaults below. |
| `VIDEO_QP_START` | Optional starting H.264 quantizer, e.g. `26`. Empty: the client starts at `28`. The client clamps the start to its effective range; if both settings are specified, the start must be inside the range. |
| `VIDEO_QP_RANGE` | Optional inclusive `min-max`, e.g. `22-44`, within `0-51`. Empty: the client uses `18-51`. Lower QP means higher quality and usually more traffic. |
| `MAX_H264_FRAME_BYTES` | Maximum size of **one** encoded H.264 frame, including parameter sets but not the transport header. Default: `524288` (512 KiB); maximum: `8388608` (8 MiB). |
| `VIDEO_INGEST_BURST_SECS` | Seconds of video byte/frame allowance available for short bursts. Does not raise the sustained rate or create a playback queue. Default: `2`; valid range: `1` to `60`. |

QP settings apply to all video presets on this server at stream start. They do not change the server's bitrate or frame-size limits. Leave both empty to use client defaults; audio-only servers ignore them.

Default preset list, ready to paste:

```dotenv
AVAILABLE_VIDEO_QUALITY=1280x720*30/2000,1280x720*60/4000,1920x1080*30/3000,1920x1080*60/6000
```

## Limits

For each `MAX_...` setting **in this table**, `0` disables that limit. It does **not** disable frame validation or timeouts.

| Setting | Meaning and default |
| --- | --- |
| `MAX_CONNECTIONS` | Concurrent publisher WebSockets and accepted RTSP sockets, including RTSP handshakes. Default: `320`. Pending HTTP/TLS connections are not counted; protect those at your firewall or proxy. |
| `MAX_STREAMERS` | Concurrent publisher reservations. Default: `0` (unlimited). |
| `MAX_STREAMERS_PER_IP` | Concurrent publishers from one IP. Default: `3`. |
| `MAX_LISTENERS_TOTAL` | Concurrent playback sessions across all streams. Default: `0` (unlimited). |
| `MAX_LISTENERS_PER_STREAM` | Concurrent listeners of one stream ID. Default: `105`. |
| `MAX_LISTENERS_PER_IP` | Accepted RTSP sockets from one IP, including handshakes. Default: `6`. |
| `MAX_HTTP_REQUESTS_PER_IP_PER_MINUTE` | HTTP requests per IP in a 60-second window, including health checks, redirects and upgrade attempts. Default: `60`. |
| `RTSP_HANDSHAKE_TIMEOUT_SECS` | Time to complete RTSP setup and begin playback. Not a limit on viewing duration. Default: `30` seconds. |
| `CHANNEL_BUFFER` | Capacity in messages of each shared per-stream audio/video queue, not per viewer. A larger value can retain more media in RAM; it is not a target latency. Default: `128`. |
| `STREAMER_IDLE_TIMEOUT_SECS` | Disconnect a publisher that stops sending valid media. Pings do not reset the timer. Default: `120` seconds. |

## Cluster Mode

Optional: [connect multiple servers](cluster.md). These are private server-to-server addresses, not public API or RTSP URLs.

| Setting | Meaning and default |
| --- | --- |
| `CLUSTER_MODE` | Enable the cluster. Default: `false`; the remaining cluster settings are ignored when disabled. |
| `CLUSTER_BIND_ADDR` | This node's tunnel IP and TCP port. Default: empty; required when enabled. |
| `CLUSTER_PEERS` | Comma-separated addresses of all other nodes (one to five peers). Default: empty; required when enabled. |
| `CLUSTER_CA_PATH` | Private cluster CA certificate. Default: `cluster/ca.pem`. |
| `CLUSTER_CERT_PATH` | This node's certificate, with its tunnel IP in the subject alternative name. Default: `cluster/node.pem`. |
| `CLUSTER_KEY_PATH` | This node's private key. Default: `cluster/node.key`. |

## Block a publisher

Place `blacklist.txt` beside `VRCast.conf`. Enter the 32-character ID from a playback URL, not the private publishing code. Separate IDs with a newline or semicolon. The server reloads the file **every minute**; no restart is needed.

A matching publisher is disconnected. Its IP is blocked from starting new streams, including when it attempts to publish to an already blocked ID. Existing unrelated streams and viewers are unaffected. Removing an ID releases its IP bans unless another listed ID still applies. An empty or removed file clears the list; an invalid reload keeps the last valid list. IP associations are in RAM and reset on restart. If the 65,536-association table fills, new publishing is denied until the overflowing IDs are removed or the server restarts.
