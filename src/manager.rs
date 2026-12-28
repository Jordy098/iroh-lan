//! Remembers networks on disk and keeps several of them connected at once.
//!
//! A saved network is `enabled` from the moment it is added until it is
//! disconnected explicitly. [`NetworkManager::start_enabled`] brings all enabled
//! networks back, so closing the app or rebooting does not leave a network.

use std::{
    collections::HashMap,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use iroh::{EndpointId, SecretKey};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::{
    ConnState, RouterIp,
    identity::{network_id, network_subnet},
    network::{Network, NetworkOptions},
};

const POLL_INTERVAL: Duration = Duration::from_secs(1);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(12);
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const RETRY_MIN: Duration = Duration::from_secs(2);
const RETRY_MAX: Duration = Duration::from_secs(60);
// Start over with fresh sockets and dht state if nobody was found for this long,
// e.g. because the computer had no internet connection yet when we started.
const JOIN_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const MAX_KNOWN_PEERS: usize = 32;

/// A network as stored on disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedNetwork {
    pub id: String,
    pub name: String,
    pub password: String,
    /// Our identity in this network. Keeping it lets peers recognize us.
    #[serde(with = "secret_key_hex")]
    secret_key: SecretKey,
    /// Whether the network should be connected.
    pub enabled: bool,
    #[serde(default)]
    pub last_ip: Option<Ipv4Addr>,
    #[serde(default)]
    known_peers: Vec<String>,
}

mod secret_key_hex {
    use super::*;
    use serde::{Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(key: &SecretKey, s: S) -> Result<S::Ok, S::Error> {
        let hex: String = key.to_bytes().iter().map(|b| format!("{b:02x}")).collect();
        s.serialize_str(&hex)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SecretKey, D::Error> {
        SecretKey::from_str(&String::deserialize(d)?).map_err(D::Error::custom)
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct StoreFile {
    version: u32,
    networks: Vec<SavedNetwork>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum LinkPhase {
    /// Not connected and not trying to.
    Disconnected,
    /// No other peer found yet.
    Searching,
    /// Found peers, agreeing on an ip.
    AcquiringIp,
    /// Adapter is up.
    Connected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum PeerStatus {
    Active,
    Idle,
    Disconnected,
}

#[derive(Debug, Clone, Serialize)]
pub struct PeerInfo {
    pub node_id: String,
    pub ip: Option<Ipv4Addr>,
    pub status: PeerStatus,
}

/// Snapshot of a saved network for display. Does not contain any secrets.
#[derive(Debug, Clone, Serialize)]
pub struct NetworkStatus {
    pub id: String,
    pub name: String,
    pub has_password: bool,
    pub enabled: bool,
    pub node_id: String,
    pub phase: LinkPhase,
    /// Current ip, or the one from the last session while not connected.
    pub ip: Option<Ipv4Addr>,
    pub error: Option<String>,
    pub peers: Vec<PeerInfo>,
}

#[derive(Debug, Clone)]
struct LinkState {
    phase: LinkPhase,
    ip: Option<Ipv4Addr>,
    error: Option<String>,
    peers: Vec<PeerInfo>,
}

impl LinkState {
    fn searching(error: Option<String>) -> Self {
        Self {
            phase: LinkPhase::Searching,
            ip: None,
            error,
            peers: Vec::new(),
        }
    }
}

#[derive(Debug)]
struct Link {
    state: Arc<Mutex<LinkState>>,
    cancel: watch::Sender<bool>,
    thread: std::thread::JoinHandle<()>,
}

#[derive(Debug)]
struct State {
    networks: Vec<SavedNetwork>,
    links: HashMap<String, Link>,
}

#[derive(Debug)]
struct Inner {
    path: PathBuf,
    state: Mutex<State>,
    // serializes connecting, disconnecting and removing
    ops: tokio::sync::Mutex<()>,
}

#[derive(Debug, Clone)]
pub struct NetworkManager {
    inner: Arc<Inner>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl NetworkManager {
    /// Loads the saved networks without connecting to them.
    ///
    /// A missing file is an empty list. A damaged one is moved aside rather than
    /// overwritten, since it holds the only copy of the network passwords.
    pub fn load(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let networks = match std::fs::read(&path) {
            Ok(bytes) => match serde_json::from_slice::<StoreFile>(&bytes) {
                Ok(file) => file.networks,
                Err(e) => {
                    let backup = path.with_extension("json.damaged");
                    warn!("{path:?} is damaged ({e}), moving it to {backup:?}");
                    std::fs::rename(&path, &backup)
                        .with_context(|| format!("failed to move damaged {path:?}"))?;
                    Vec::new()
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e).with_context(|| format!("failed to read {path:?}")),
        };

        Ok(Self {
            inner: Arc::new(Inner {
                path,
                state: Mutex::new(State {
                    networks,
                    links: HashMap::new(),
                }),
                ops: tokio::sync::Mutex::new(()),
            }),
        })
    }

    /// Connects every network that was not disconnected explicitly.
    pub async fn start_enabled(&self) {
        let _op = self.inner.ops.lock().await;
        let ids: Vec<String> = lock(&self.inner.state)
            .networks
            .iter()
            .filter(|n| n.enabled)
            .map(|n| n.id.clone())
            .collect();
        for id in ids {
            if let Err(e) = self.start_link(&id) {
                warn!("failed to connect network {id}: {e}");
            }
        }
    }

    /// Saves a network and connects to it. Returns its id.
    pub async fn add(&self, name: &str, password: &str) -> Result<String> {
        let name = name.trim();
        if name.is_empty() {
            bail!("network name must not be empty");
        }
        let id = network_id(name, password);
        {
            let mut state = lock(&self.inner.state);
            if !state.networks.iter().any(|n| n.id == id) {
                state.networks.push(SavedNetwork {
                    id: id.clone(),
                    name: name.to_string(),
                    password: password.to_string(),
                    secret_key: SecretKey::generate(&mut rand::rng()),
                    enabled: false,
                    last_ip: None,
                    known_peers: Vec::new(),
                });
                if let Err(e) = self.inner.save(&state) {
                    state.networks.retain(|n| n.id != id);
                    return Err(e);
                }
            }
        }
        self.connect(&id).await?;
        Ok(id)
    }

    /// Connects now and on every following start.
    pub async fn connect(&self, id: &str) -> Result<()> {
        let _op = self.inner.ops.lock().await;
        self.start_link(id)?;
        self.inner.update(id, |n| n.enabled = true)
    }

    /// Leaves the network and stays disconnected until [`Self::connect`].
    pub async fn disconnect(&self, id: &str) -> Result<()> {
        let _op = self.inner.ops.lock().await;
        let saved = self.inner.update(id, |n| n.enabled = false);
        self.stop_link(id).await;
        saved
    }

    /// Disconnects and forgets the network.
    pub async fn remove(&self, id: &str) -> Result<()> {
        let _op = self.inner.ops.lock().await;
        self.stop_link(id).await;
        let mut state = lock(&self.inner.state);
        state.networks.retain(|n| n.id != id);
        self.inner.save(&state)
    }

    pub fn password(&self, id: &str) -> Result<String> {
        lock(&self.inner.state)
            .networks
            .iter()
            .find(|n| n.id == id)
            .map(|n| n.password.clone())
            .context("unknown network")
    }

    pub fn list(&self) -> Vec<NetworkStatus> {
        let state = lock(&self.inner.state);
        state
            .networks
            .iter()
            .map(|n| {
                let link = state.links.get(&n.id).map(|l| lock(&l.state).clone());
                NetworkStatus {
                    id: n.id.clone(),
                    name: n.name.clone(),
                    has_password: !n.password.is_empty(),
                    enabled: n.enabled,
                    node_id: n.secret_key.public().to_string(),
                    phase: link.as_ref().map_or(LinkPhase::Disconnected, |l| l.phase),
                    ip: link.as_ref().and_then(|l| l.ip).or(n.last_ip),
                    error: link.as_ref().and_then(|l| l.error.clone()),
                    peers: link.map(|l| l.peers).unwrap_or_default(),
                }
            })
            .collect()
    }

    /// Leaves all networks but keeps them enabled for the next start.
    pub async fn shutdown(&self) {
        let _op = self.inner.ops.lock().await;
        let links: Vec<Link> = lock(&self.inner.state)
            .links
            .drain()
            .map(|(_, l)| l)
            .collect();
        for link in &links {
            let _ = link.cancel.send(true);
        }
        for link in links {
            link.join().await;
        }
    }

    fn start_link(&self, id: &str) -> Result<()> {
        let mut state = lock(&self.inner.state);
        if state.links.contains_key(id) {
            return Ok(());
        }
        let network = state
            .networks
            .iter()
            .find(|n| n.id == id)
            .context("unknown network")?;

        // Practically impossible, but would silently break both networks
        let subnet = network_subnet(&network.name, &network.password);
        if let Some(other) = state.networks.iter().find(|n| {
            n.id != id
                && state.links.contains_key(&n.id)
                && network_subnet(&n.name, &n.password) == subnet
        }) {
            bail!(
                "uses the same subnet as \"{}\", disconnect that one first",
                other.name
            );
        }

        let (cancel, cancel_rx) = watch::channel(false);
        let link_state = Arc::new(Mutex::new(LinkState::searching(None)));
        let thread = std::thread::Builder::new()
            .name(format!("network-{id}"))
            .spawn({
                let inner = self.inner.clone();
                let link_state = link_state.clone();
                let id = id.to_string();
                move || run_link(&inner, &id, &link_state, cancel_rx)
            })
            .context("failed to start network thread")?;
        state.links.insert(
            id.to_string(),
            Link {
                state: link_state,
                cancel,
                thread,
            },
        );
        Ok(())
    }

    async fn stop_link(&self, id: &str) {
        let link = lock(&self.inner.state).links.remove(id);
        if let Some(link) = link {
            let _ = link.cancel.send(true);
            link.join().await;
        }
    }
}

impl Link {
    async fn join(self) {
        let _ = tokio::task::spawn_blocking(move || self.thread.join()).await;
    }
}

impl Inner {
    fn update(&self, id: &str, f: impl FnOnce(&mut SavedNetwork)) -> Result<()> {
        let mut state = lock(&self.state);
        let network = state
            .networks
            .iter_mut()
            .find(|n| n.id == id)
            .context("unknown network")?;
        f(network);
        self.save(&state)
    }

    fn save(&self, state: &State) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(&StoreFile {
            version: 1,
            networks: state.networks.clone(),
        })?;
        write_private(&self.path, &bytes)
            .with_context(|| format!("failed to save networks to {:?}", self.path))
    }
}

// Replaces the file in one step so that a crash or power loss can't leave half
// of it behind.
fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("json.tmp");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)
}

async fn cancelled(cancel: &mut watch::Receiver<bool>) {
    // an error means the manager is gone, which is a reason to stop as well
    let _ = cancel.wait_for(|c| *c).await;
}

/// Keeps one network connected until cancelled.
///
/// Each attempt gets a runtime of its own. Some tasks of the underlying
/// libraries never finish by themselves and would keep announcing us after a
/// disconnect. Shutting down the runtime reliably ends all of them.
fn run_link(
    inner: &Inner,
    id: &str,
    state: &Mutex<LinkState>,
    mut cancel: watch::Receiver<bool>,
) {
    let mut retry = RETRY_MIN;
    while !*cancel.borrow() {
        let result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(anyhow::Error::from)
            .and_then(|runtime| {
                let result = runtime.block_on(connect_once(inner, id, state, &mut cancel));
                runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
                result
            });
        if *cancel.borrow() || cancel.has_changed().is_err() {
            break;
        }

        let error = result.err().map(|e| format!("{e:#}"));
        if let Some(error) = &error {
            warn!("network {id}: {error}, retrying in {retry:?}");
        }
        *lock(state) = LinkState::searching(error);

        let until = std::time::Instant::now() + retry;
        while std::time::Instant::now() < until && !*cancel.borrow() {
            std::thread::sleep(Duration::from_millis(100));
        }
        retry = (retry * 2).min(RETRY_MAX);
    }
    info!("network {id}: disconnected");
}

async fn connect_once(
    inner: &Inner,
    id: &str,
    state: &Mutex<LinkState>,
    cancel: &mut watch::Receiver<bool>,
) -> Result<()> {
    let options = {
        let state = lock(&inner.state);
        let n = state
            .networks
            .iter()
            .find(|n| n.id == id)
            .context("unknown network")?;
        NetworkOptions {
            name: n.name.clone(),
            password: n.password.clone(),
            secret_key: n.secret_key.clone(),
            preferred_ip: n.last_ip,
            known_peers: n
                .known_peers
                .iter()
                .filter_map(|p| EndpointId::from_str(p).ok())
                .collect(),
        }
    };

    let network = tokio::select! {
        _ = cancelled(cancel) => return Ok(()),
        network = tokio::time::timeout(JOIN_ATTEMPT_TIMEOUT, Network::with_options(options)) => {
            match network {
                Ok(network) => network?,
                Err(_) => return Ok(()), // nobody around, start over
            }
        }
    };

    let mut poll = tokio::time::interval(POLL_INTERVAL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let result = loop {
        tokio::select! {
            _ = cancelled(cancel) => break Ok(()),
            _ = poll.tick() => match read_state(&network).await {
                Ok(new) => {
                    remember(inner, id, &new);
                    *lock(state) = new;
                }
                Err(e) => break Err(e),
            }
        }
    };
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, network.close()).await;
    result
}

async fn read_state(network: &Network) -> Result<LinkState> {
    let tun = network.get_tun_status().await?;
    let ip = match network.get_router_state().await? {
        RouterIp::AssignedIp(ip) => Some(ip),
        _ => None,
    };
    let direct = network.get_direct_handle().await?;
    let neighbors = network.get_neighbors().await?;

    let mut peers = Vec::new();
    for (peer, ip) in network.get_peers().await? {
        let status = match direct.get_conn_state(peer).await {
            Ok(ConnState::Open) => PeerStatus::Active,
            _ if neighbors.contains(&peer) => PeerStatus::Active,
            // never exchanged traffic, so we can't tell
            Err(_) | Ok(ConnState::Idle) => PeerStatus::Idle,
            Ok(_) => PeerStatus::Disconnected,
        };
        peers.push(PeerInfo {
            node_id: peer.to_string(),
            ip,
            status,
        });
    }
    peers.sort_by_key(|p| (p.ip.is_none(), p.ip));

    Ok(LinkState {
        phase: if tun.ip.is_some() {
            LinkPhase::Connected
        } else {
            LinkPhase::AcquiringIp
        },
        ip,
        error: tun.error,
        peers,
    })
}

/// Stores what helps us to get back in after a restart.
fn remember(inner: &Inner, id: &str, state: &LinkState) {
    let mut guard = lock(&inner.state);
    let Some(network) = guard.networks.iter_mut().find(|n| n.id == id) else {
        return;
    };
    let mut changed = false;
    if state.ip.is_some() && state.ip != network.last_ip {
        network.last_ip = state.ip;
        changed = true;
    }
    for peer in state
        .peers
        .iter()
        .filter(|p| p.status == PeerStatus::Active)
    {
        if !network.known_peers.contains(&peer.node_id) {
            network.known_peers.push(peer.node_id.clone());
            changed = true;
        }
    }
    let excess = network.known_peers.len().saturating_sub(MAX_KNOWN_PEERS);
    network.known_peers.drain(..excess);

    if changed && let Err(e) = inner.save(&guard) {
        warn!("{e:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_store(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("iroh-lan-{name}-{}", rand::random::<u64>()));
        dir.join("networks.json")
    }

    fn cleanup(path: &Path) {
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn remembers_networks_and_whether_they_are_enabled() {
        let path = temp_store("persist");
        let manager = NetworkManager::load(&path).unwrap();
        let a = manager.add(" one ", "pw").await.unwrap();
        let b = manager.add("two", "").await.unwrap();
        assert_eq!(manager.add("one", "pw").await.unwrap(), a);
        assert_eq!(manager.list().len(), 2);
        assert!(manager.list().iter().all(|n| n.phase == LinkPhase::Searching));

        manager.disconnect(&b).await.unwrap();
        let before = manager.list();
        manager.shutdown().await;

        let manager = NetworkManager::load(&path).unwrap();
        let after = manager.list();
        assert_eq!(after[0].node_id, before[0].node_id);
        assert_eq!((after[0].name.as_str(), after[0].enabled), ("one", true));
        assert_eq!((after[1].name.as_str(), after[1].enabled), ("two", false));
        assert_eq!(manager.password(&a).unwrap(), "pw");

        manager.start_enabled().await;
        let phases: Vec<_> = manager.list().iter().map(|n| n.phase).collect();
        assert_eq!(phases, [LinkPhase::Searching, LinkPhase::Disconnected]);

        manager.remove(&a).await.unwrap();
        assert_eq!(NetworkManager::load(&path).unwrap().list().len(), 1);
        manager.shutdown().await;
        cleanup(&path);
    }

    #[tokio::test]
    async fn rejects_empty_names_and_unknown_ids() {
        let path = temp_store("invalid");
        let manager = NetworkManager::load(&path).unwrap();
        assert!(manager.add("  ", "pw").await.is_err());
        assert!(manager.connect("nope").await.is_err());
        assert!(!path.exists());
    }

    #[test]
    fn damaged_file_is_kept_aside() {
        let path = temp_store("damaged");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"{ not json").unwrap();
        assert!(NetworkManager::load(&path).unwrap().list().is_empty());
        let backup = path.with_extension("json.damaged");
        assert_eq!(std::fs::read(backup).unwrap(), b"{ not json");
        cleanup(&path);
    }

    /// Two computers, both in the same two networks. One restarts.
    /// Needs internet access: `cargo test -- --ignored`
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn several_networks_survive_a_restart() {
        async fn wait_for_ips(manager: &NetworkManager) -> Vec<Ipv4Addr> {
            for _ in 0..240 {
                let list = manager.list();
                // the adapter itself needs admin rights, the assigned ip does not
                if list.iter().all(|n| {
                    n.phase != LinkPhase::Searching && n.ip.is_some() && !n.peers.is_empty()
                }) {
                    return list.iter().map(|n| n.ip.unwrap()).collect();
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            panic!("not connected in time: {:#?}", manager.list());
        }

        let suffix = rand::random::<u64>();
        let (path_a, path_b) = (temp_store("a"), temp_store("b"));
        let a = NetworkManager::load(&path_a).unwrap();
        let b = NetworkManager::load(&path_b).unwrap();
        for m in [&a, &b] {
            m.add(&format!("test-1-{suffix}"), "pw").await.unwrap();
            m.add(&format!("test-2-{suffix}"), "pw").await.unwrap();
        }
        let start = std::time::Instant::now();
        let (ips_a, ips_b) = tokio::join!(wait_for_ips(&a), wait_for_ips(&b));
        println!("connected after {:?}: {ips_a:?} {ips_b:?}", start.elapsed());
        assert!(ips_a.iter().zip(&ips_b).all(|(a, b)| a != b));
        assert_ne!(ips_a[0].octets()[..3], ips_a[1].octets()[..3]);

        let start = std::time::Instant::now();
        b.shutdown().await;
        println!("shutdown took {:?}", start.elapsed());
        let b = NetworkManager::load(&path_b).unwrap();
        let start = std::time::Instant::now();
        b.start_enabled().await;
        assert_eq!(wait_for_ips(&b).await, ips_b, "ip changed after restart");
        println!("reconnected after {:?}", start.elapsed());

        tokio::join!(a.shutdown(), b.shutdown());
        cleanup(&path_a);
        cleanup(&path_b);
    }
}
