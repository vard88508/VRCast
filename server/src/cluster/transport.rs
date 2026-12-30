use super::*;
use crate::media::{H264AccessUnit, VideoFrame, validate_aac_access_unit};
use crate::timing::{RelayClock, Track};
use bytes::Bytes;
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    server::WebPkiClientVerifier,
};
use std::time::Instant;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter},
    net::{TcpSocket, TcpStream},
    sync::Semaphore,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

const ALPN: &[u8] = b"vrcast-cluster/1";
const HEARTBEAT: Duration = Duration::from_secs(10);
const MAX_MEDIA_AGE: Duration = Duration::from_secs(1);
const MAX_CONTROL: usize = 8 * 1024 * 1024;
const CONTROL: u8 = 0;
const PULL_AUDIO: u8 = 1;
const PULL_AV: u8 = 2;
const KEEPALIVE: u8 = 3;
type Socket = TlsStream<TcpStream>;

enum Handshake {
    Control,
    Pull {
        video: bool,
        key: [u8; STREAM_ID_HEX_CHARS],
        epoch: u64,
    },
}

impl Handshake {
    async fn read(r: &mut (impl AsyncRead + Unpin)) -> io::Result<Self> {
        match r.read_u8().await? {
            CONTROL => Ok(Self::Control),
            op @ (PULL_AUDIO | PULL_AV) => {
                let mut key = [0; STREAM_ID_HEX_CHARS];
                r.read_exact(&mut key).await?;
                let epoch = r.read_u64().await?;
                Ok(Self::Pull {
                    video: op == PULL_AV,
                    key,
                    epoch,
                })
            }
            _ => Err(invalid("unknown cluster operation")),
        }
    }
}

pub(crate) struct Service(JoinHandle<()>);
impl Drop for Service {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn verify_address(leaf: Option<&CertificateDer<'_>>, ip: IpAddr) -> io::Result<()> {
    let leaf = leaf.ok_or_else(|| invalid("missing cluster certificate"))?;
    webpki::EndEntityCert::try_from(leaf)
        .and_then(|cert| cert.verify_is_valid_for_subject_name(&ServerName::from(ip)))
        .map_err(io::Error::other)
}

pub(super) struct Transport {
    incoming: TlsAcceptor,
    outgoing: TlsConnector,
    serving: StdMutex<HashSet<(usize, String)>>,
}

impl Transport {
    pub fn new(cfg: &Settings) -> io::Result<Self> {
        let certs = |p: &Path| -> io::Result<Vec<_>> {
            CertificateDer::pem_file_iter(p)
                .map_err(io::Error::other)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(io::Error::other)
        };
        let mut roots = RootCertStore::empty();
        for root in certs(&cfg.ca)? {
            roots.add(root).map_err(io::Error::other)?;
        }
        let roots = Arc::new(roots);
        let verify = WebPkiClientVerifier::builder(roots.clone())
            .build()
            .map_err(io::Error::other)?;
        let chain = certs(&cfg.cert)?;
        verify_address(chain.first(), cfg.bind.ip())?;
        let key = PrivateKeyDer::from_pem_file(&cfg.key).map_err(io::Error::other)?;
        let mut server = ServerConfig::builder()
            .with_client_cert_verifier(verify)
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(io::Error::other)?;
        let mut client = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(io::Error::other)?;
        server.alpn_protocols = vec![ALPN.to_vec()];
        client.alpn_protocols.clone_from(&server.alpn_protocols);
        Ok(Self {
            incoming: Arc::new(server).into(),
            outgoing: Arc::new(client).into(),
            serving: StdMutex::default(),
        })
    }
}

impl Cluster {
    pub async fn start(&self, state: &Arc<AppState>) -> io::Result<Service> {
        let listener = TcpListener::bind(self.settings.bind).await?;
        self.update_bans(state);
        let state = state.clone();
        let task = tokio::spawn(async move {
            let c = state.cluster.as_ref().unwrap();
            let mut tasks = tokio::task::JoinSet::new();
            for (i, addr) in c.settings.peers.iter().enumerate() {
                if c.settings.bind < *addr {
                    tasks.spawn(Self::maintain_link(state.clone(), i));
                }
            }
            let handshakes = Arc::new(Semaphore::new(32));
            loop {
                let accepted = tokio::select! {
                    result=listener.accept()=>result,
                    _=tasks.join_next(), if !tasks.is_empty()=>continue,
                };
                let (tcp, remote) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let Some(i) = c.settings.peers.iter().position(|p| p.ip() == remote.ip()) else {
                    continue;
                };
                let Ok(permit) = handshakes.clone().try_acquire_owned() else {
                    continue;
                };
                let state = state.clone();
                tasks.spawn(async move {
                    let c = state.cluster.as_ref().unwrap();
                    let _ = tcp.set_nodelay(true);
                    let accepted = timed(async {
                        let s = c.tls.incoming.accept(tcp).await?;
                        let session = s.get_ref().1;
                        verify_address(
                            session.peer_certificates().and_then(|certs| certs.first()),
                            remote.ip(),
                        )?;
                        if session.alpn_protocol() != Some(ALPN) {
                            return Err(invalid("incompatible cluster protocol"));
                        }
                        let mut s = Socket::Server(s);
                        Ok((Handshake::read(&mut s).await?, s))
                    })
                    .await;
                    drop(permit);
                    if let Ok((op, socket)) = accepted {
                        match op {
                            Handshake::Control if c.settings.peers[i] < c.settings.bind => {
                                let _ = c.control(&state, i, socket).await;
                            }
                            Handshake::Pull { video, key, epoch } => {
                                if let Ok(key) = std::str::from_utf8(&key) {
                                    let _ =
                                        c.serve_media(&state, i, socket, key, epoch, video).await;
                                }
                            }
                            Handshake::Control => {}
                        }
                    }
                });
            }
        });
        Ok(Service(task))
    }

    async fn maintain_link(state: Arc<AppState>, i: usize) {
        let c = state.cluster.as_ref().unwrap();
        let mut backoff = 1;
        loop {
            let since = Instant::now();
            let result = async {
                let mut s = c.connect(i).await?;
                timed(async {
                    s.write_u8(CONTROL).await?;
                    s.flush().await
                })
                .await?;
                c.control(&state, i, s).await
            }
            .await;
            if let Err(e) = result {
                tracing::debug!(member=i, reason=?e.kind(), "cluster control link unavailable");
            }
            if since.elapsed() >= HEARTBEAT {
                backoff = 1;
            }
            tokio::time::sleep(Duration::from_secs(backoff)).await;
            backoff = (backoff * 2).min(10);
        }
    }

    async fn connect(&self, i: usize) -> io::Result<Socket> {
        let addr = self.settings.peers[i];
        timed(async {
            let tcp = if addr.is_ipv4() {
                TcpSocket::new_v4()?
            } else {
                TcpSocket::new_v6()?
            };
            tcp.bind(SocketAddr::new(self.settings.bind.ip(), 0))?;
            let tcp = tcp.connect(addr).await?;
            tcp.set_nodelay(true)?;
            let tls = self
                .tls
                .outgoing
                .connect(ServerName::from(addr.ip()), tcp)
                .await?;
            if tls.get_ref().1.alpn_protocol() != Some(ALPN) {
                return Err(invalid("incompatible cluster protocol"));
            }
            Ok(Socket::Client(tls))
        })
        .await
    }

    async fn control(&self, state: &Arc<AppState>, i: usize, socket: Socket) -> io::Result<()> {
        let (tx, mut rx) = mpsc::channel(CONTROL_QUEUE);
        let stop = Arc::new(Notify::new());
        let initial = {
            let mut core = self.core.lock().unwrap();
            if core.links.contains_key(&i) {
                return Err(invalid("duplicate control link"));
            }
            let snapshot = Message::Sync(
                core.local
                    .claims
                    .iter()
                    .map(|(k, v)| (*k, v.clone()))
                    .collect(),
                core.publications.clone(),
                core.bans.clone(),
                core.http.snapshot(),
            );
            core.links.insert(
                i,
                Link {
                    out: tx,
                    stop: stop.clone(),
                    lifetime: watch::channel(()).0,
                    book: Book::default(),
                    http: Window::default(),
                    streams: HashMap::new(),
                    stream_counts: [0; 2],
                    bans: Arc::default(),
                },
            );
            snapshot
        };
        struct Connected<'a>(&'a Cluster, &'a Arc<AppState>, usize);
        impl Drop for Connected<'_> {
            fn drop(&mut self) {
                self.0.disconnected(self.1, self.2);
            }
        }
        let _connected = Connected(self, state, i);
        let (mut reader, mut writer) = tokio::io::split(socket);
        let send = async {
            let mut buf = Vec::new();
            send_control(&mut writer, &initial, &mut buf).await?;
            drop(initial);
            loop {
                match timeout(HEARTBEAT, rx.recv()).await {
                    Ok(Some(msg)) => send_control(&mut writer, &msg, &mut buf).await?,
                    Ok(None) => return Ok(()),
                    Err(_) => send_control(&mut writer, &Message::Ping, &mut buf).await?,
                }
            }
        };
        let receive = async {
            let mut initial = true;
            let mut buf = Vec::new();
            loop {
                let n = timeout(HEARTBEAT * 3, reader.read_u32()).await?? as usize;
                if n == 0 || n > MAX_CONTROL {
                    return Err(invalid("cluster message too large"));
                }
                buf.resize(n, 0);
                timed(reader.read_exact(&mut buf)).await?;
                let msg = serde_json::from_slice(&buf).map_err(io::Error::other)?;
                self.received(state, i, msg, initial)?;
                if initial {
                    info!(member = i, "cluster peer synchronized");
                }
                initial = false;
                if buf.capacity() > 65536 {
                    buf = Vec::new();
                }
            }
        };
        let result = tokio::select! { r=send=>r, r=receive=>r, _=stop.notified()=>Err(invalid("cluster control queue full")) };
        tracing::debug!(member = i, "cluster peer disconnected");
        result
    }

    async fn serve_media(
        &self,
        state: &AppState,
        i: usize,
        socket: Socket,
        key: &str,
        epoch: u64,
        video: bool,
    ) -> io::Result<()> {
        let (ch, mut lifetime) = {
            let core = self.core.lock().unwrap();
            let Some(link) = core.links.get(&i) else {
                return Ok(());
            };
            let counts = link.book.views(key);
            if !valid_hash(key) || counts == [0, 0] || video && counts[1] == 0 {
                return Ok(());
            }
            let channels = state.channels.read().unwrap();
            let Some(ch) = channels.get(key) else {
                return Ok(());
            };
            if !ch.streamer.load(Ordering::Acquire)
                || ch.generation.load(Ordering::Acquire) as u64 != epoch
            {
                return Ok(());
            }
            (ch.clone(), link.lifetime.subscribe())
        };
        let identity = (i, key.to_owned());
        if !self.tls.serving.lock().unwrap().insert(identity.clone()) {
            return Ok(());
        }
        struct Serving<'a>(&'a Transport, (usize, String));
        impl Drop for Serving<'_> {
            fn drop(&mut self) {
                self.0.serving.lock().unwrap().remove(&self.1);
            }
        }
        let _serving = Serving(&self.tls, identity);
        tokio::select! {r=send_media(socket,&ch,epoch,video)=>r,_=lifetime.changed()=>Ok(())}
    }
}

async fn timed<T>(f: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    timeout(IO_TIMEOUT, f).await?
}

async fn send_control(
    writer: &mut (impl AsyncWrite + Unpin),
    msg: &Message,
    buf: &mut Vec<u8>,
) -> io::Result<()> {
    buf.clear();
    buf.extend_from_slice(&[0; 4]);
    serde_json::to_writer(&mut *buf, msg).map_err(io::Error::other)?;
    let len = buf.len() - 4;
    if len > MAX_CONTROL {
        return Err(invalid("cluster snapshot too large"));
    }
    buf[..4].copy_from_slice(&(len as u32).to_be_bytes());
    timed(async {
        writer.write_all(buf).await?;
        writer.flush().await
    })
    .await?;
    if buf.capacity() > 65536 {
        *buf = Vec::new();
    }
    Ok(())
}

async fn send_media(socket: Socket, ch: &Channel, epoch: u64, video: bool) -> io::Result<()> {
    let (mut r, w) = tokio::io::split(socket);
    let mut w = BufWriter::with_capacity(4096, w);
    let mut audio = ch.audio_tx.subscribe();
    let mut frames = video.then(|| ch.video_tx.subscribe());
    let mut need_idr = true;
    while ch.streamer.load(Ordering::Acquire)
        && ch.generation.load(Ordering::Acquire) as u64 == epoch
    {
        let (kind, ts, bytes) = tokio::select! {
            command = r.read_u8() => {
                match command {
                    Ok(PULL_AUDIO) => frames = None,
                    Ok(PULL_AV) if ch.mode() == Some(StreamMode::Video) => {
                        frames = Some(ch.video_tx.subscribe());
                        need_idr = true;
                    }
                    _ => break,
                }
                continue;
            }
            a = audio.recv() => match a {
                Ok(AudioMessage::Frame { access_unit, media_timestamp, published_at })
                    if published_at.elapsed() <= MAX_MEDIA_AGE => (0, media_timestamp, access_unit),
                Ok(AudioMessage::Wake) => continue,
                _ => {
                    // A lagged receiver otherwise continues at the oldest buffered packet.
                    audio = ch.audio_tx.subscribe();
                    continue;
                }
            },
            v = async { frames.as_mut().unwrap().recv().await }, if frames.is_some() => match v {
                Ok(VideoMessage::Frame(f)) if f.published_at.elapsed() <= MAX_MEDIA_AGE => {
                    if need_idr && !f.keyframe {
                        continue;
                    }
                    need_idr = false;
                    (if f.keyframe { 1 } else { 2 }, f.media_timestamp, f.access_unit.into_bytes())
                }
                Ok(VideoMessage::Wake) => continue,
                _ => {
                    frames = Some(ch.video_tx.subscribe());
                    need_idr = true;
                    continue;
                }
            },
            _ = tokio::time::sleep(HEARTBEAT) => (KEEPALIVE, 0, Bytes::new()),
        };
        if ch.generation.load(Ordering::Acquire) as u64 != epoch {
            break;
        }
        timed(async {
            w.write_u8(kind).await?;
            w.write_u32(bytes.len() as u32).await?;
            w.write_u64(ts).await?;
            w.write_all(&bytes).await?;
            w.flush().await
        })
        .await?;
    }
    Ok(())
}

pub(super) async fn pull(
    state: Arc<AppState>,
    i: usize,
    key: Arc<str>,
    origin_epoch: usize,
    ch: Arc<Channel>,
    epoch: usize,
    mut tracks: watch::Receiver<bool>,
) {
    let c = state.cluster.as_ref().unwrap();
    let mut delay = 100;
    loop {
        let started = Instant::now();
        let run = async {
            let mut s = c.connect(i).await?;
            let mut req = [0u8; 41];
            req[0] = if *tracks.borrow_and_update() {
                PULL_AV
            } else {
                PULL_AUDIO
            };
            req[1..33].copy_from_slice(key.as_bytes());
            req[33..].copy_from_slice(&(origin_epoch as u64).to_be_bytes());
            timed(async {
                s.write_all(&req).await?;
                s.flush().await
            })
            .await?;
            let (mut r, mut w) = tokio::io::split(s);
            let changes = async {
                while tracks.changed().await.is_ok() {
                    let op = if *tracks.borrow_and_update() {
                        PULL_AV
                    } else {
                        PULL_AUDIO
                    };
                    timed(async {
                        w.write_u8(op).await?;
                        w.flush().await
                    })
                    .await?;
                }
                Ok(())
            };
            tokio::select! {
                r = recv_media(&mut r, &ch, epoch, state.config.max_h264_frame_bytes) => r,
                r = changes => r,
            }
        };
        let _ = run.await;
        if started.elapsed() > HEARTBEAT {
            delay = 100;
        }
        tokio::time::sleep(Duration::from_millis(delay)).await;
        delay = (delay * 2).min(3000);
    }
}

async fn recv_media(
    r: &mut (impl AsyncRead + Unpin),
    ch: &Channel,
    epoch: usize,
    max: usize,
) -> io::Result<()> {
    let mut hdr = [0u8; 13];
    let mut clock = RelayClock::default();
    loop {
        timeout(HEARTBEAT * 3, r.read_exact(&mut hdr)).await??;
        let kind = hdr[0];
        let n = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let media_timestamp = u64::from_be_bytes(hdr[5..].try_into().unwrap());
        if kind == KEEPALIVE && n == 0 {
            continue;
        }
        if n == 0
            || !matches!(kind, 0..=2)
            || kind == 0 && n > AAC_MAX_ACCESS_UNIT_BYTES
            || kind != 0 && (ch.mode() != Some(StreamMode::Video) || n > max)
        {
            return Err(invalid("invalid cluster frame size"));
        }
        let mut bytes = bytes::BytesMut::with_capacity(n);
        timed(async {
            let mut body = (&mut *r).take(n as u64);
            while body.limit() != 0 {
                if body.read_buf(&mut bytes).await? == 0 {
                    return Err(io::Error::from(ErrorKind::UnexpectedEof));
                }
            }
            Ok(())
        })
        .await?;
        if ch.streamer.load(Ordering::Acquire) || ch.generation.load(Ordering::Acquire) != epoch {
            return Ok(());
        }
        let published_at = Instant::now();
        let track = if kind == 0 {
            Track::Audio
        } else {
            Track::Video
        };
        let keyframe = kind == 1;
        if !clock.allows(track, media_timestamp, published_at, keyframe) {
            continue;
        }
        let access_unit = bytes.freeze();
        if track == Track::Audio {
            validate_aac_access_unit(&access_unit).map_err(invalid)?;
            let _ = ch.audio_tx.send(AudioMessage::Frame {
                access_unit,
                media_timestamp,
                published_at,
            });
        } else {
            let access_unit = H264AccessUnit::parse(access_unit, keyframe, max).map_err(invalid)?;
            let _ = ch.video_tx.send(VideoMessage::Frame(VideoFrame {
                access_unit,
                keyframe,
                media_timestamp,
                published_at,
            }));
        }
    }
}
