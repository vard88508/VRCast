use super::*;
use std::hash::Hash;

const MAX_HTTP_IPS: usize = 8192;

// Each member owns its reservations. Indexes make admission independent of audience size.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) enum Claim {
    Publisher(Arc<str>, IpAddr),
    Socket(IpAddr),
    Viewer(Arc<str>, StreamMode),
}

pub(crate) enum ReservationError {
    DuplicatePublisher,
    Rejected,
}

#[derive(Default)]
pub(super) struct Book {
    pub claims: HashMap<u64, Claim>,
    publishers: usize,
    sockets: usize,
    viewers: usize,
    publisher_ips: HashMap<IpAddr, usize>,
    socket_ips: HashMap<IpAddr, usize>,
    pub_ids: HashMap<Arc<str>, usize>,
    views: HashMap<Arc<str>, [usize; 2]>,
    pub audience: [usize; 2],
}

fn bump<K: Eq + Hash + Clone>(map: &mut HashMap<K, usize>, key: &K, add: bool) {
    if add {
        *map.entry(key.clone()).or_default() += 1;
    } else if let Some(count) = map.get_mut(key) {
        *count -= 1;
        if *count == 0 {
            map.remove(key);
        }
    }
}

impl Book {
    pub fn views(&self, key: &str) -> [usize; 2] {
        self.views.get(key).copied().unwrap_or_default()
    }
    fn account(&mut self, claim: &Claim, add: bool) {
        let total = match claim {
            Claim::Publisher(key, ip) => {
                bump(&mut self.pub_ids, key, add);
                bump(&mut self.publisher_ips, ip, add);
                &mut self.publishers
            }
            Claim::Socket(ip) => {
                bump(&mut self.socket_ips, ip, add);
                &mut self.sockets
            }
            Claim::Viewer(key, mode) => {
                let i = usize::from(*mode == StreamMode::Video);
                if add {
                    self.views.entry(key.clone()).or_default()[i] += 1;
                    self.audience[i] += 1;
                } else {
                    let counts = self.views.get_mut(key).unwrap();
                    counts[i] -= 1;
                    if *counts == [0, 0] {
                        self.views.remove(key);
                    }
                    self.audience[i] -= 1;
                }
                &mut self.viewers
            }
        };
        if add {
            *total += 1;
        } else {
            *total -= 1;
        }
    }
    pub fn insert(&mut self, id: u64, claim: Claim) -> io::Result<()> {
        if self.claims.len() >= MAX_RESERVATIONS
            || self.claims.contains_key(&id)
            || matches!(&claim, Claim::Viewer(key, _) | Claim::Publisher(key, _) if !valid_hash(key))
        {
            return Err(invalid("invalid cluster reservation"));
        }
        self.account(&claim, true);
        self.claims.insert(id, claim);
        Ok(())
    }
    pub fn remove(&mut self, id: u64) -> Option<Claim> {
        let claim = self.claims.remove(&id)?;
        self.account(&claim, false);
        Some(claim)
    }
}

impl Core {
    pub(super) fn check_claim(&self, claim: &Claim, cfg: &Config) -> Result<(), ReservationError> {
        let books = || std::iter::once(&self.local).chain(self.links.values().map(|p| &p.book));
        let count = |n: usize, limit| limit_allows(limit, n);
        let allowed = match claim {
            Claim::Publisher(key, ip) => {
                if books().any(|b| b.pub_ids.contains_key(key)) {
                    return Err(ReservationError::DuplicatePublisher);
                }
                count(
                    books().map(|b| b.publishers + b.sockets).sum(),
                    cfg.max_connections,
                ) && count(books().map(|b| b.publishers).sum(), cfg.max_streamers)
                    && count(
                        books().filter_map(|b| b.publisher_ips.get(ip)).sum(),
                        cfg.max_streamers_per_ip,
                    )
            }
            Claim::Socket(ip) => {
                count(
                    books().map(|b| b.publishers + b.sockets).sum(),
                    cfg.max_connections,
                ) && count(
                    books().filter_map(|b| b.socket_ips.get(ip)).sum(),
                    cfg.max_listeners_per_ip,
                )
            }
            Claim::Viewer(key, _) => {
                count(books().map(|b| b.viewers).sum(), cfg.max_listeners_total)
                    && count(
                        books().map(|b| b.views(key).iter().sum::<usize>()).sum(),
                        cfg.max_listeners_per_stream,
                    )
            }
        };
        allowed.then_some(()).ok_or(ReservationError::Rejected)
    }
}

pub(crate) struct Lease {
    state: Arc<AppState>,
    id: u64,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let cluster = self.state.cluster.as_ref().unwrap();
        let mut core = cluster.core.lock().unwrap();
        core.pending.remove(&self.id);
        if let Some(claim) = core.local.remove(self.id) {
            core.broadcast(Message::Free(self.id));
            if let Claim::Viewer(key, _) = claim {
                cluster.reconcile(&self.state, &mut core, &key);
            }
        }
    }
}

pub(super) struct Pending {
    peers: u8,
    complete: oneshot::Sender<bool>,
}

// Peers reserve at most four HTTP requests per round trip. Only this member's
// debits are sent on reconnect; never forward another node's usage as our own.
#[derive(Default, Serialize, Deserialize)]
pub(super) struct Window {
    minute: u64,
    spent: HashMap<IpAddr, usize>,
    #[serde(skip)]
    credit: HashMap<IpAddr, usize>,
}

impl Window {
    pub fn valid(&self) -> bool {
        self.spent.len() <= MAX_HTTP_IPS
    }
    pub fn snapshot(&self) -> Self {
        Self {
            minute: self.minute,
            spent: self.spent.clone(),
            credit: HashMap::new(),
        }
    }
    pub fn used(&self, minute: u64, ip: IpAddr) -> usize {
        if self.minute == minute {
            self.spent.get(&ip).copied().unwrap_or(0)
        } else {
            0
        }
    }
    pub fn debit(&mut self, minute: u64, ip: IpAddr, n: usize) -> bool {
        if self.minute != minute {
            *self = Self {
                minute,
                ..Self::default()
            };
        }
        if self.spent.len() >= MAX_HTTP_IPS && !self.spent.contains_key(&ip) {
            return false;
        }
        let value = self.spent.entry(ip).or_default();
        let Some(next) = value.checked_add(n) else {
            return false;
        };
        *value = next;
        true
    }
}

pub(super) fn minute() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        / 60
}

impl Core {
    pub(super) fn acknowledge(&mut self, peer: usize, id: u64, ok: bool) {
        if let Some(p) = self.pending.get_mut(&id)
            && p.peers & (1 << peer) != 0
        {
            p.peers &= !(1 << peer);
            if !ok || p.peers == 0 {
                let _ = self.pending.remove(&id).unwrap().complete.send(ok);
            }
        }
    }

    // Apply the same partition policy to in-flight requests as to new ones.
    // Only confirmed disconnects count; a timeout alone never grants admission.
    pub(super) fn forget_peer(&mut self, peer: usize) {
        for (_, pending) in self.pending.extract_if(|_, p| {
            p.peers &= !(1 << peer);
            p.peers == 0
        }) {
            let _ = pending.complete.send(true);
        }
    }

    pub fn http_used(&self, minute: u64, ip: IpAddr) -> usize {
        self.links
            .values()
            .fold(self.http.used(minute, ip), |n, p| {
                n.saturating_add(p.http.used(minute, ip))
            })
    }
    // Shed new admissions first; keep room for acknowledgments and session teardown.
    fn admission_id(&mut self) -> Option<u64> {
        if self.pending.len() >= CONTROL_QUEUE / 2
            || self
                .links
                .values()
                .any(|link| link.out.capacity() < CONTROL_QUEUE / 2)
        {
            return None;
        }
        let id = self.next;
        self.next = id.checked_add(1)?;
        Some(id)
    }
    fn ask(&mut self, id: u64, message: Message) -> Option<oneshot::Receiver<bool>> {
        if self.links.is_empty() {
            return None;
        }
        let peers = self.links.keys().fold(0, |mask, i| mask | (1 << *i));
        let (complete, rx) = oneshot::channel();
        self.pending.insert(id, Pending { peers, complete });
        self.broadcast(message);
        Some(rx)
    }
}

#[test]
fn disconnect_only_releases_votes_from_the_lost_peer() {
    let mut core = Core::default();
    let mut request = |id, peers| {
        let (complete, rx) = oneshot::channel();
        core.pending.insert(id, Pending { peers, complete });
        rx
    };
    let mut last = request(1, 0b01);
    let mut both = request(2, 0b11);
    let mut other = request(3, 0b10);
    let mut denied = request(4, 0b11);
    core.acknowledge(1, 4, false);
    core.forget_peer(0);
    assert_eq!(last.try_recv(), Ok(true));
    assert_eq!(denied.try_recv(), Ok(false));
    assert_eq!(core.pending.len(), 2);
    core.acknowledge(0, 2, true);
    core.acknowledge(1, 2, false);
    core.acknowledge(1, 3, true);
    assert_eq!(both.try_recv(), Ok(false));
    assert_eq!(other.try_recv(), Ok(true));
    assert!(core.pending.is_empty());
}

async fn approved(answer: Option<oneshot::Receiver<bool>>) -> bool {
    match answer {
        Some(rx) => matches!(timeout(IO_TIMEOUT, rx).await, Ok(Ok(true))),
        None => true,
    }
}

impl Cluster {
    pub(crate) async fn allow_http(&self, ip: IpAddr, limit: usize) -> bool {
        if limit == 0 {
            return true;
        }
        let window = minute();
        let (id, extra, answer) = {
            let mut core = self.core.lock().unwrap();
            if core.http.minute == window
                && let Some(n) = core.http.credit.get_mut(&ip)
                && *n > 0
            {
                *n -= 1;
                return true;
            }
            let used = core.http_used(window, ip);
            let n = limit
                .saturating_sub(used)
                .min(if used == 0 { 1 } else { 4 });
            if n == 0 {
                return false;
            }
            let Some(id) = core.admission_id() else {
                return false;
            };
            if !core.http.debit(window, ip, n) {
                return false;
            }
            (id, n - 1, core.ask(id, Message::Budget(id, window, ip, n)))
        };
        // HTTP requests can be cancelled by the client while votes are in flight.
        struct Cleanup<'a>(&'a Cluster, u64);
        impl Drop for Cleanup<'_> {
            fn drop(&mut self) {
                self.0.core.lock().unwrap().pending.remove(&self.1);
            }
        }
        let _cleanup = Cleanup(self, id);
        if !approved(answer).await || minute() != window {
            return false;
        }
        if extra > 0 {
            let mut core = self.core.lock().unwrap();
            if core.http.minute == window {
                *core.http.credit.entry(ip).or_default() += extra;
            }
        }
        true
    }
    pub(crate) async fn reserve(
        &self,
        state: &Arc<AppState>,
        claim: Claim,
    ) -> Result<Lease, ReservationError> {
        let (lease, answer) = {
            let mut core = self.core.lock().unwrap();
            core.check_claim(&claim, &state.config)?;
            let id = core.admission_id().ok_or(ReservationError::Rejected)?;
            core.local
                .insert(id, claim.clone())
                .map_err(|_| ReservationError::Rejected)?;
            let answer = core.ask(id, Message::Claim(id, claim));
            (
                Lease {
                    state: state.clone(),
                    id,
                },
                answer,
            )
        };
        if !approved(answer).await {
            return Err(ReservationError::Rejected);
        }
        Ok(lease)
    }
}
