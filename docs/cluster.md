# Cluster Mode

Cluster Mode lets a streamer publish to one VRCast server and viewers watch through any other connected server. There is no primary server. Each server pulls a stream only when one of its viewers needs it, then serves all its viewers from that single copy.

For example, if you run one server in the EU (`eu.example.com`) and another in the US (`us.example.com`), you can publish on either and watch through the other. Only the hostname changes: the stream ID and optional `/audio` suffix stay the same.

## 1. Connect the servers

First install VRCast on each server using [Docker](install-docker.md) or [systemd](install-systemd.md). This example uses `10.80.0.1` for EU and `10.80.0.2` for US. Replace them with your actual tunnel IPs. Allow TCP port `7443` **only between those IPs on the private interface**. No Caddy or Docker Compose changes are needed.

Add these lines to `data/VRCast.conf` on each server (native install: `/opt/vrcast/VRCast.conf`).

**EU**
```dotenv
CLUSTER_MODE=true
CLUSTER_BIND_ADDR=10.80.0.1:7443
CLUSTER_PEERS=10.80.0.2:7443
```

**US**
```dotenv
CLUSTER_MODE=true
CLUSTER_BIND_ADDR=10.80.0.2:7443
CLUSTER_PEERS=10.80.0.1:7443
```

Use the same [connection, rate and frame-size limits](configuration.md) on both servers and keep their clocks synchronized. To keep cluster stats private, set `PASSWORD` on every node: each node protects its own `/info` and publishing endpoint. Configure allowed origins on each node separately.

## 2. Create the cluster certificates

The tunnel carries both control messages and media. VRCast encrypts them with mutual TLS, even over plain GRE. These certificates are separate from the public website certificates.

**On a trusted admin machine**, in a new private directory, create the cluster CA once. Keep `ca.key` here; never copy it to a server.

```sh
umask 077
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
  -subj '/CN=VRCast cluster CA' -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout ca.key -out ca.pem
```

**On each server**, open `data/` (native: `/opt/vrcast/`). Generate its private key and certificate request. Set `node=eu` on EU and `node=us` on US.

```sh
node=eu  # use us on the US server
umask 077
mkdir -p cluster
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=$node" -keyout cluster/node.key -out "$node.csr"
```

**Back on the admin machine**, place `eu.csr` and `us.csr` beside `ca.pem`. Sign each request for its tunnel IP:

```sh
sign_node() {
  printf '%s\n' "subjectAltName=IP:$2" 'extendedKeyUsage=serverAuth,clientAuth' \
    'keyUsage=critical,digitalSignature' 'basicConstraints=critical,CA:FALSE' > node.ext
  openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key -CAcreateserial \
    -days 365 -extfile node.ext -out "$1.pem"
}
sign_node eu 10.80.0.1
sign_node us 10.80.0.2
```

Copy `ca.pem` to `cluster/ca.pem` on **both** servers. Copy `eu.pem` to `cluster/node.pem` on **EU**, and `us.pem` to the same path on **US**. Each server keeps its own `cluster/node.key`. For systemd, make sure the `vrcast` user can read all three files without making the key public. Renew the node certificates before the year is up and restart VRCast to load them.

## 3. Restart and check playback

Restart **both** servers: run `docker compose restart vrcast` from the Compose project directory, or `sudo systemctl restart VRCast` for a native install. At `RUST_LOG=info`, each server logs `cluster peer synchronized` when connected.

Start a stream on your EU server. In the copied link, replace its hostname with your US server's hostname and open it in a player. It should play the same stream. To disable the cluster, set `CLUSTER_MODE=false` and restart.

## How it behaves

- **Traffic:** If everyone watching a stream on a remote server uses `/audio`, only audio crosses that link. When its last viewer leaves, the relay stops.
- **Limits:** connected nodes share stream and viewer counts, bans and admission limits. Relays don't count as viewers. HTTP slots are reserved in small batches; ingest limits apply at the publishing server, and RTSP command limits apply per player.
- **Tunnel congestion:** when a backlog drains in a burst, the receiving server skips stale frames. Audio can resume immediately; video waits for a fresh keyframe.
- **Tunnel down:** local streaming continues. Once a peer is marked offline, new and pending requests only need approval from the remaining nodes. A request can still time out before the disconnect is detected. Global limits and bans can't be guaranteed while disconnected. Put critical bans in both blacklist files.
- **Reconnection:** the nodes resync. If both published the same ID, the lower private endpoint keeps it. Remote video players must reopen a lost stream; `/audio` can stay connected and wait.
- **More servers:** up to six. List every *other* server in each node's `CLUSTER_PEERS`, separated by commas.
