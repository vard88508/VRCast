//! Private, symmetric federation. Control events never travel on a viewer's media path.
mod quota;
mod transport;

use super::*;
use quota::{Book, Pending, Window};
pub(super) use quota::{Claim, Lease, ReservationError};
use std::{collections::BTreeMap, io};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};
use transport::Transport;

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RESERVATIONS: usize = 32768;
const CONTROL_QUEUE: usize = 4096;
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

#[derive(Clone)]
pub(super) struct Settings {
    bind: SocketAddr,
    peers: Vec<SocketAddr>,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
}

impl Settings {
    pub fn parse(
        bind: &str,
        peers: &str,
        ca: PathBuf,
        cert: PathBuf,
        key: PathBuf,
    ) -> io::Result<Self> {
        let address = |s: &str| {
            s.trim()
                .parse::<SocketAddr>()
                .ok()
                .filter(|a| a.port() != 0 && !a.ip().is_unspecified() && !a.ip().is_multicast())
                .ok_or_else(|| invalid("cluster endpoints must be explicit IP:port addresses"))
        };
        let bind = address(bind)?;
        let mut peers = peers
            .split(',')
            .map(address)
            .collect::<io::Result<Vec<_>>>()?;
        peers.sort_unstable();
        if peers.is_empty()
            || peers.len() > 5
            || peers
                .iter()
                .any(|p| p.ip() == bind.ip() || p.is_ipv4() != bind.is_ipv4())
            || peers.windows(2).any(|p| p[0].ip() == p[1].ip())
        {
            return Err(invalid(
                "CLUSTER_PEERS requires 1-5 distinct peer IPs in the bind address family, excluding this node",
            ));
        }
        Ok(Self {
            bind,
            peers,
            ca,
            cert,
            key,
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Publication {
    epoch: usize,
    mode: StreamMode,
    fmtp: Option<Arc<str>>,
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct Bans {
    ids: HashSet<String>,
    ips: HashSet<IpAddr>,
    overflow: bool,
}

#[derive(Serialize, Deserialize)]
enum Message {
    Sync(
        Vec<(u64, Claim)>,
        HashMap<Arc<str>, Publication>,
        Arc<Bans>,
        Window,
    ),
    Claim(u64, Claim),
    Ack(u64, bool),
    Free(u64),
    Budget(u64, u64, IpAddr, usize),
    Publish(Arc<str>, Option<Publication>),
    Bans(Arc<Bans>),
    BanIp(Option<IpAddr>, bool),
    BlockIp(Arc<str>, IpAddr),
    Ping,
}

struct Remote {
    publication: Publication,
    epoch: usize, // local epoch used by RTSP DESCRIBE/PLAY
}

struct Link {
    out: mpsc::Sender<Arc<Message>>,
    stop: Arc<Notify>,
    lifetime: watch::Sender<()>,
    book: Book,
    http: Window,
    streams: HashMap<Arc<str>, Remote>,
    stream_counts: [usize; 2],
    bans: Arc<Bans>,
}

impl Link {
    fn send(&self, event: Arc<Message>) {
        // Never block ingest or accumulate an unbounded queue behind a stuck peer.
        if self.out.try_send(event).is_err() {
            self.stop.notify_one();
        }
    }
}

#[derive(Default)]
struct Core {
    local: Book,
    http: Window,
    next: u64,
    publications: HashMap<Arc<str>, Publication>,
    bans: Arc<Bans>,
    links: BTreeMap<usize, Link>,
    pending: HashMap<u64, Pending>,
    pulls: HashMap<Arc<str>, Pull>,
}

struct Pull {
    epoch: usize,
    video: watch::Sender<bool>,
    task: JoinHandle<()>,
}
impl Drop for Pull {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Core {
    fn broadcast(&self, msg: Message) {
        let event = Arc::new(msg);
        for link in self.links.values() {
            link.send(event.clone());
        }
    }
    fn remote(&self, key: &str) -> Option<(usize, &Remote)> {
        self.links
            .iter()
            .find_map(|(&i, p)| Some((i, p.streams.get(key)?)))
    }
}

pub(super) struct Cluster {
    settings: Settings,
    tls: Transport,
    core: StdMutex<Core>,
    catalog_revision: watch::Sender<()>,
}

impl Cluster {
    #[cfg(test)]
    pub fn connected_peers(&self) -> usize {
        self.core.lock().unwrap().links.len()
    }
    pub fn new(cfg: &Settings) -> io::Result<Self> {
        Ok(Self {
            settings: cfg.clone(),
            tls: Transport::new(cfg)?,
            core: StdMutex::default(),
            catalog_revision: watch::channel(()).0,
        })
    }
    pub fn totals(&self) -> [usize; 4] {
        let core = self.core.lock().unwrap();
        let mut totals = [0; 4];
        for link in core.links.values() {
            totals[0] += link.stream_counts[0];
            totals[1] += link.stream_counts[1];
            totals[2] += link.book.audience[0];
            totals[3] += link.book.audience[1];
        }
        totals
    }
    pub fn remote_listeners(&self, key: &str) -> usize {
        self.core
            .lock()
            .unwrap()
            .links
            .values()
            .map(|p| p.book.views(key).iter().sum::<usize>())
            .sum()
    }
    pub fn remote_block(&self, key: &str, ip: IpAddr) -> bool {
        let core = self.core.lock().unwrap();
        let mut blocked = false;
        for link in core.links.values() {
            if link.bans.ids.contains(key) {
                // Only the owner knows which banned IDs are associated with this IP.
                link.send(Arc::new(Message::BlockIp(Arc::from(key), ip)));
                blocked = true;
            } else if link.bans.overflow || link.bans.ips.contains(&ip) {
                blocked = true;
            }
        }
        blocked
    }
    pub fn update_bans(&self, state: &AppState) {
        let mut core = self.core.lock().unwrap();
        let ids = state.stream_blacklist.read().unwrap();
        let blocked = state.blocked_streamer_ips.read().unwrap();
        let bans = Arc::new(Bans {
            ids: ids.clone(),
            ips: blocked.by_ip.keys().copied().collect(),
            overflow: !blocked.overflowed_ids.is_empty(),
        });
        core.bans = bans.clone();
        core.broadcast(Message::Bans(bans));
    }
    pub fn record_ban_ip(&self, state: &AppState, ip: IpAddr) {
        let mut core = self.core.lock().unwrap();
        let blocked = state.blocked_streamer_ips.read().unwrap();
        let overflow = !blocked.overflowed_ids.is_empty();
        let new_ip =
            (blocked.by_ip.contains_key(&ip) && !core.bans.ips.contains(&ip)).then_some(ip);
        if new_ip.is_none() && overflow == core.bans.overflow {
            return;
        }
        let bans = Arc::make_mut(&mut core.bans);
        bans.ips.extend(new_ip);
        bans.overflow = overflow;
        core.broadcast(Message::BanIp(new_ip, overflow));
    }
    pub fn conflict(&self, key: &str) -> bool {
        let core = self.core.lock().unwrap();
        core.remote(key)
            .is_some_and(|(peer, _)| self.settings.peers[peer] < self.settings.bind)
    }
    pub fn publish(&self, state: &Arc<AppState>, key: &str, channel: &Channel) {
        let mut core = self.core.lock().unwrap();
        let key: Arc<str> = Arc::from(key);
        let publication = channel.mode().map(|mode| Publication {
            mode,
            epoch: channel.generation.load(Ordering::Acquire),
            fmtp: channel.video_fmtp(),
        });
        match &publication {
            Some(p) => {
                core.publications.insert(key.clone(), p.clone());
            }
            None => {
                core.publications.remove(&key);
            }
        }
        core.broadcast(Message::Publish(key.clone(), publication));
        self.reconcile(state, &mut core, &key);
    }
    pub fn refresh(&self, state: &Arc<AppState>, key: &str) {
        self.reconcile(state, &mut self.core.lock().unwrap(), key);
    }
    pub async fn description(
        &self,
        key: &str,
        audio: bool,
    ) -> Result<Option<(Option<Arc<str>>, usize)>, ()> {
        let mut changes = self.catalog_revision.subscribe();
        timeout(IO_TIMEOUT, async {
            loop {
                {
                    let core = self.core.lock().unwrap();
                    if core.publications.contains_key(key) {
                        return Ok(None);
                    }
                    let Some((_, remote)) = core.remote(key) else {
                        return Ok(None);
                    };
                    let p = &remote.publication;
                    if audio || p.mode == StreamMode::Audio {
                        return Ok(Some((None, remote.epoch)));
                    }
                    if let Some(fmtp) = &p.fmtp {
                        return Ok(Some((Some(fmtp.clone()), remote.epoch)));
                    }
                }
                changes.changed().await.map_err(|_| ())?;
            }
        })
        .await
        .map_err(|_| ())?
    }
    // Called only on publication/interest transitions, never on a media frame.
    fn reconcile(&self, state: &Arc<AppState>, core: &mut Core, key: &str) {
        let channel = state.channels.read().unwrap().get(key).cloned();
        if let Some(ch) = &channel
            && ch.streamer.load(Ordering::Acquire)
        {
            core.pulls.remove(key);
            if core
                .remote(key)
                .is_some_and(|(i, _)| self.settings.peers[i] < self.settings.bind)
                || core.links.values().any(|p| p.bans.ids.contains(key))
            {
                ch.blacklist_notify.notify_one();
            }
            return;
        }
        let desired = channel.as_ref().and_then(|ch| {
            let (peer, remote) = core.remote(key)?;
            let [audio, video] = core.local.views(key);
            if audio + video == 0 {
                return None;
            }
            Some((
                ch.clone(),
                peer,
                remote.epoch,
                remote.publication.clone(),
                video != 0 && remote.publication.mode == StreamMode::Video,
            ))
        });
        let Some((ch, peer, epoch, publication, video)) = desired else {
            if core.pulls.remove(key).is_some()
                && let Some(ch) = channel
            {
                ch.mode.store(0, Ordering::Release);
                advance_stream_generation(&ch);
                wake_media_listeners(&ch);
            }
            return;
        };
        if let Some(p) = core.pulls.get(key)
            && p.epoch == epoch
        {
            p.video.send_if_modified(|old| {
                let changed = *old != video;
                *old = video;
                changed
            });
            return;
        }
        core.pulls.remove(key);
        if ch.generation.swap(epoch, Ordering::AcqRel) != epoch {
            ch.mode.store(publication.mode as u8, Ordering::Release);
            wake_media_listeners(&ch);
        }
        let key: Arc<str> = Arc::from(key);
        let (tracks, rx) = watch::channel(video);
        let task = tokio::spawn(transport::pull(
            state.clone(),
            peer,
            key.clone(),
            publication.epoch,
            ch,
            epoch,
            rx,
        ));
        core.pulls.insert(
            key,
            Pull {
                epoch,
                video: tracks,
                task,
            },
        );
    }

    fn received(
        &self,
        state: &Arc<AppState>,
        i: usize,
        msg: Message,
        initial: bool,
    ) -> io::Result<()> {
        if initial != matches!(msg, Message::Sync(..)) {
            return Err(invalid("unexpected cluster snapshot"));
        }
        let denied = matches!(&msg, Message::Claim(_,Claim::Publisher(key,ip))
            if block_streamer_ip_if_blacklisted(state,key,*ip) || streamer_ip_is_blocked(state,*ip));
        let mut core = self.core.lock().unwrap();
        let bans_changed = initial || matches!(msg, Message::Bans(_));
        match msg {
            Message::Sync(claims, streams, bans, http) => {
                if claims.len() > MAX_RESERVATIONS
                    || streams.len() > MAX_RESERVATIONS
                    || !http.valid()
                {
                    return Err(invalid("invalid cluster snapshot"));
                }
                bans.validate()?;
                let link = core.links.get_mut(&i).unwrap();
                for (id, claim) in claims {
                    link.book.insert(id, claim)?;
                }
                link.bans = bans;
                link.http = http;
                let mut changed = Vec::with_capacity(streams.len());
                for (key, publication) in streams {
                    validate_publication(&key, &publication)?;
                    changed.push(key.clone());
                    link.stream_counts[usize::from(publication.mode == StreamMode::Video)] += 1;
                    link.streams.insert(
                        key,
                        Remote {
                            publication,
                            epoch: fresh_generation(),
                        },
                    );
                }
                for key in changed {
                    self.reconcile(state, &mut core, &key);
                }
                self.catalog_revision.send_replace(());
            }
            Message::Claim(id, claim) => {
                let allowed = !denied && core.check_claim(&claim, &state.config).is_ok();
                let link = core.links.get_mut(&i).unwrap();
                let ok = allowed && link.book.insert(id, claim).is_ok();
                link.send(Arc::new(Message::Ack(id, ok)));
            }
            Message::Ack(id, ok) => {
                if let Some(p) = core.pending.get_mut(&id)
                    && p.peers & (1 << i) != 0
                {
                    p.peers &= !(1 << i);
                    if !ok || p.peers == 0 {
                        let _ = core.pending.remove(&id).unwrap().complete.send(ok);
                    }
                }
            }
            Message::Free(id) => {
                core.links.get_mut(&i).unwrap().book.remove(id);
            }
            Message::Budget(id, window, ip, n) => {
                let limit = state.config.max_http_requests_per_ip_per_minute;
                let ok = window == quota::minute()
                    && (1..=4).contains(&n)
                    && (limit == 0 || core.http_used(window, ip).saturating_add(n) <= limit);
                let link = core.links.get_mut(&i).unwrap();
                let ok = ok && link.http.debit(window, ip, n);
                link.send(Arc::new(Message::Ack(id, ok)));
            }
            Message::Publish(key, publication) => {
                let link = core.links.get_mut(&i).unwrap();
                let streams = &mut link.streams;
                if let Some(old) = streams.get(&key) {
                    link.stream_counts[usize::from(old.publication.mode == StreamMode::Video)] -= 1;
                }
                if let Some(p) = publication {
                    validate_publication(&key, &p)?;
                    if streams.len() >= MAX_RESERVATIONS && !streams.contains_key(&key) {
                        return Err(invalid("cluster directory full"));
                    }
                    let epoch = streams
                        .get(&key)
                        .filter(|r| r.publication.epoch == p.epoch)
                        .map_or_else(fresh_generation, |r| r.epoch);
                    link.stream_counts[usize::from(p.mode == StreamMode::Video)] += 1;
                    streams.insert(
                        key.clone(),
                        Remote {
                            publication: p,
                            epoch,
                        },
                    );
                } else {
                    streams.remove(&key);
                }
                self.reconcile(state, &mut core, &key);
                self.catalog_revision.send_replace(());
            }
            Message::Bans(bans) => {
                bans.validate()?;
                core.links.get_mut(&i).unwrap().bans = bans;
            }
            Message::BanIp(ip, overflow) => {
                let bans = Arc::make_mut(&mut core.links.get_mut(&i).unwrap().bans);
                if bans.ips.len() >= MAX_STREAMER_IP_BANS
                    && ip.is_some_and(|ip| !bans.ips.contains(&ip))
                {
                    return Err(invalid("cluster ban table full"));
                }
                bans.ips.extend(ip);
                bans.overflow = overflow;
            }
            Message::BlockIp(key, ip) => {
                drop(core);
                block_streamer_ip_if_blacklisted(state, &key, ip);
                return Ok(());
            }
            Message::Ping => return Ok(()),
        }
        // A blacklist change also applies to an already-running local publisher.
        if bans_changed {
            for key in core.publications.keys() {
                if core
                    .links
                    .values()
                    .any(|p| p.bans.ids.contains(key.as_ref()))
                    && let Some(ch) = state.channels.read().unwrap().get(key.as_ref())
                {
                    ch.blacklist_notify.notify_one();
                }
            }
        }
        Ok(())
    }

    fn disconnected(&self, state: &Arc<AppState>, i: usize) {
        let mut core = self.core.lock().unwrap();
        if let Some(link) = core.links.remove(&i) {
            core.pending.retain(|_, p| p.peers & (1 << i) == 0);
            for key in link.streams.keys() {
                self.reconcile(state, &mut core, key);
            }
            self.catalog_revision.send_replace(());
        }
    }
}

impl Bans {
    fn validate(&self) -> io::Result<()> {
        if self.ips.len() > MAX_STREAMER_IP_BANS || self.ids.iter().any(|key| !valid_hash(key)) {
            return Err(invalid("invalid cluster blacklist"));
        }
        Ok(())
    }
}

fn validate_publication(key: &str, p: &Publication) -> io::Result<()> {
    if !valid_hash(key)
        || p.epoch == 0
        || p.fmtp
            .as_ref()
            .is_some_and(|s| s.len() > 4096 || !s.bytes().all(|b| (0x20..=0x7e).contains(&b)))
    {
        return Err(invalid("invalid cluster publication"));
    }
    Ok(())
}
