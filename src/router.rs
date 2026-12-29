use std::{
    collections::{BTreeMap, HashSet},
    net::Ipv4Addr,
    time::Duration,
};

use distributed_topic_tracker::{
    AutoDiscoveryGossip, GossipReceiver, GossipRecordContent, GossipSender, RecordPublisher, Topic,
    TopicId, unix_minute,
};
use ed25519_dalek::{SigningKey, VerifyingKey};
use futures::StreamExt;
use iroh_blobs::store::mem::MemStore;
use iroh_docs::{
    AuthorId, NamespaceSecret,
    api::Doc,
    protocol::Docs,
    store::{Query, QueryBuilder, SingleLatestPerKeyQuery},
};

use anyhow::{Context, Result, bail};
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey};
use iroh_gossip::net::Gossip;
use serde::{Deserialize, Serialize};
use sha2::Digest;
use tracing::{debug, info};

use actor_helper::{Action, Actor, Handle, act, act_ok};

use crate::identity::{network_secret, network_subnet, same_subnet, topic_hash};

const IP_TICK: Duration = Duration::from_millis(500);
const IP_CONFLICT_CHECK: Duration = Duration::from_secs(5);
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(15);
const REJOIN_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Builder {
    entry_name: String,
    secret_key: SecretKey,
    creator_mode: bool,
    password: String,
    endpoint: Option<Endpoint>,
    gossip: Option<Gossip>,
    docs: Option<Docs>,
    blobs: MemStore,
    preferred_ip: Option<Ipv4Addr>,
    known_peers: Vec<EndpointId>,
}

impl Builder {
    pub fn new() -> Builder {
        Builder::default()
    }

    pub fn entry_name(mut self, entry_name: &str) -> Self {
        self.entry_name = entry_name.to_string();
        self
    }

    pub fn secret_key(mut self, secret_key: SecretKey) -> Self {
        self.secret_key = secret_key;
        self
    }

    pub fn creator_mode(mut self) -> Self {
        self.creator_mode = true;
        self
    }

    pub fn password(mut self, password: &str) -> Self {
        self.password = password.to_string();
        self
    }

    pub fn endpoint(mut self, endpoint: Endpoint) -> Self {
        self.endpoint = Some(endpoint);
        self
    }

    pub fn gossip(mut self, gossip: Gossip) -> Self {
        self.gossip = Some(gossip);
        self
    }

    pub fn docs(mut self, docs: Docs) -> Self {
        self.docs = Some(docs);
        self
    }

    pub fn blobs(mut self, blobs: MemStore) -> Self {
        self.blobs = blobs;
        self
    }

    /// IP to ask for if it is still free, usually the one from the last session.
    pub fn preferred_ip(mut self, ip: Option<Ipv4Addr>) -> Self {
        self.preferred_ip = ip;
        self
    }

    /// Peers from earlier sessions. Dialed directly in addition to discovery.
    pub fn known_peers(mut self, peers: Vec<EndpointId>) -> Self {
        self.known_peers = peers;
        self
    }

    pub async fn build(&self) -> Result<Router> {
        let endpoint = if let Some(ep) = &self.endpoint {
            ep.clone()
        } else {
            bail!("endpoint must be set");
        };
        let gossip = if let Some(g) = &self.gossip {
            g.clone()
        } else {
            bail!("gossip must be set");
        };
        let docs = if let Some(d) = &self.docs {
            d.clone()
        } else {
            bail!("docs must be set");
        };
        let blobs = self.blobs.clone();

        let secret_initials = network_secret(&self.entry_name, &self.password);
        let topic_hash = topic_hash(&self.entry_name, &self.password);
        let subnet = network_subnet(&self.entry_name, &self.password);

        let signing_key = SigningKey::from_bytes(&self.secret_key.to_bytes());
        let record_publisher = RecordPublisher::new(
            TopicId::new(z32::encode(&topic_hash)),
            VerifyingKey::from_bytes(endpoint.id().as_bytes())?,
            signing_key,
            None,
            secret_initials,
        );
        let topic = gossip
            .subscribe_and_join_with_auto_discovery_no_wait(record_publisher.clone())
            .await?;
        let (gossip_sender, gossip_receiver) = topic.split().await?;

        // Discovery keeps running in the background. Dialing the peers we
        // already know on top of it is faster and works without the dht.
        if !self.creator_mode {
            let mut rejoin = tokio::time::interval(REJOIN_INTERVAL);
            while !gossip_receiver.is_joined().await {
                tokio::select! {
                    _ = rejoin.tick() => {
                        if !self.known_peers.is_empty() {
                            let _ = gossip_sender.join_peers(self.known_peers.clone(), None).await;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
            }
        }

        let doc_peers = gossip_receiver
            .neighbors()
            .await
            .iter()
            .map(|pub_key| EndpointAddr::new(*pub_key))
            .collect::<Vec<_>>();

        debug!("[Doc peers]: {:?}", doc_peers);

        let author_id = docs.author_create().await?;
        let doc = docs
            .import(iroh_docs::DocTicket {
                capability: iroh_docs::Capability::Write(NamespaceSecret::from_bytes(&topic_hash)),
                nodes: doc_peers.clone(),
            })
            .await?;

        let mut last_sync = tokio::time::Instant::now();
        while match doc.get_sync_peers().await {
            Ok(Some(peers)) => peers.is_empty(),
            Ok(None) => true,
            Err(_) => true,
        } {
            debug!("Waiting for doc to be ready...");
            tokio::time::sleep(Duration::from_millis(100)).await;

            // the peer we started with may be gone already, try the current ones
            if last_sync.elapsed() > REJOIN_INTERVAL {
                last_sync = tokio::time::Instant::now();
                let _ = doc.start_sync(neighbor_addrs(&gossip_receiver).await).await;
            }
        }

        let maintenance = tokio::spawn(maintain(
            record_publisher,
            gossip_sender.clone(),
            gossip_receiver.clone(),
            doc.clone(),
            self.known_peers.clone(),
        ));

        let preferred_ip = self.preferred_ip.filter(|ip| same_subnet(*ip, subnet));
        let (api, rx) = Handle::channel();
        tokio::spawn(async move {
            let mut router_actor = RouterActor {
                _gossip_sender: gossip_sender,
                _gossip_receiver: gossip_receiver,
                author_id,
                _docs: docs,
                doc,
                endpoint_id: endpoint.id(),
                _topic: Some(topic),
                rx,
                _blobs: blobs,
                my_ip: RouterIp::NoIp,
                subnet,
                preferred_ip,
                last_conflict_check: tokio::time::Instant::now(),
                closing: false,
                _maintenance: AbortOnDrop(maintenance),
            };
            router_actor.run().await
        });

        Ok(Router { api })
    }
}

impl Default for Builder {
    fn default() -> Self {
        Self {
            creator_mode: false,
            entry_name: String::default(),
            secret_key: SecretKey::generate(&mut rand::rng()),
            password: String::default(),
            endpoint: None,
            gossip: None,
            docs: None,
            blobs: MemStore::new(),
            preferred_ip: None,
            known_peers: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Router {
    api: Handle<RouterActor, anyhow::Error>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouterIp {
    NoIp,
    AquiringIp(IpCandidate, tokio::time::Instant),
    AssignedIp(Ipv4Addr),
}

#[derive(Debug)]
struct RouterActor {
    pub(crate) rx: actor_helper::Receiver<Action<RouterActor>>,

    pub _gossip_sender: GossipSender,
    pub _gossip_receiver: GossipReceiver,

    _blobs: MemStore,
    pub(crate) _docs: Docs,
    pub(crate) doc: Doc,
    pub(crate) author_id: AuthorId,

    pub endpoint_id: EndpointId,
    pub(crate) _topic: Option<Topic>,

    pub my_ip: RouterIp,
    subnet: Ipv4Addr,
    preferred_ip: Option<Ipv4Addr>,
    last_conflict_check: tokio::time::Instant,
    closing: bool,
    _maintenance: AbortOnDrop,
}

#[derive(Debug)]
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn neighbor_addrs(gossip_receiver: &GossipReceiver) -> Vec<EndpointAddr> {
    gossip_receiver
        .neighbors()
        .await
        .into_iter()
        .map(EndpointAddr::new)
        .collect()
}

// Zero padded, cut to the size of a dht record.
fn record_peers(neighbors: impl IntoIterator<Item = EndpointId>) -> [[u8; 32]; 5] {
    let mut out = [[0u8; 32]; 5];
    for (slot, peer) in out.iter_mut().zip(neighbors) {
        *slot = *peer.as_bytes();
    }
    out
}

/// Keeps a long running node reachable.
///
/// - Announces us on the dht. The tracker's own publisher only succeeds with
///   exactly five neighbors, so without this a peer that comes back later finds
///   nobody unless we happen to look for it.
/// - Re-syncs the ip assignments with the current neighbors, they don't recover
///   by themselves after an outage.
/// - Dials known peers again if we lost all neighbors.
async fn maintain(
    record_publisher: RecordPublisher,
    gossip_sender: GossipSender,
    gossip_receiver: GossipReceiver,
    doc: Doc,
    known_peers: Vec<EndpointId>,
) {
    let mut known: HashSet<EndpointId> = known_peers.into_iter().collect();
    let mut announced_minute = 0;
    let mut tick = tokio::time::interval(MAINTENANCE_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tick.tick().await;

        let neighbors = gossip_receiver.neighbors().await;
        if neighbors.is_empty() {
            if !known.is_empty() {
                let _ = gossip_sender
                    .join_peers(known.iter().copied().collect(), None)
                    .await;
            }
        } else {
            known.extend(neighbors.iter().copied());
            let _ = doc
                .start_sync(neighbors.iter().copied().map(EndpointAddr::new).collect())
                .await;
        }

        let minute = unix_minute(0);
        if minute != announced_minute {
            let content = GossipRecordContent {
                active_peers: record_peers(neighbors),
                last_message_hashes: [[0; 32]; 5],
            };
            if let Ok(record) = record_publisher.new_record(minute, content) {
                match record_publisher.publish_record(record).await {
                    Ok(()) => announced_minute = minute,
                    Err(e) => debug!("failed to announce on dht: {e}"),
                }
            }
        }
    }
}

impl Router {
    pub fn builder() -> Builder {
        Builder::new()
    }

    pub async fn get_ip_state(&self) -> Result<RouterIp> {
        self.api
            .call(act_ok!(actor => async move {
                    actor.my_ip.clone()
            }))
            .await
    }

    pub async fn get_node_id(&self) -> Result<EndpointId> {
        self.api
            .call(act_ok!(actor => async move {
                    actor.endpoint_id
            }))
            .await
    }

    /// Peers we currently hold a gossip connection to.
    pub async fn get_neighbors(&self) -> Result<HashSet<EndpointId>> {
        self.api
            .call(act_ok!(actor => async move { actor._gossip_receiver.neighbors().await }))
            .await
    }

    pub async fn get_ip_from_endpoint_id(&self, endpoint_id: EndpointId) -> Result<Ipv4Addr> {
        self.api
            .call(act!(actor => actor.get_ip_from_endpoint_id(endpoint_id)))
            .await
    }

    pub async fn get_endpoint_id_from_ip(&self, ip: Ipv4Addr) -> Result<EndpointId> {
        self.api
            .call(act!(actor => actor.get_endpoint_id_from_ip(ip)))
            .await
    }

    pub async fn get_peers(&self) -> Result<Vec<(EndpointId, Option<Ipv4Addr>)>> {
        self.api
            .call(act!(actor => async move {
                let mut map: BTreeMap<EndpointId, Option<Ipv4Addr>> = BTreeMap::new();

                if let Ok(assignments) = actor.read_all_ip_assignments().await {
                    for a in assignments {
                        map.insert(a.endpoint_id, Some(a.ip));
                    }
                }

                if let Ok(cands) = actor.read_all_ip_candidates().await {
                    for c in cands {
                        map.entry(c.endpoint_id).or_insert(None);
                    }
                }

                // online, but nothing known about its ip yet
                for peer in actor._gossip_receiver.neighbors().await {
                    map.entry(peer).or_insert(None);
                }

                map.remove(&actor.endpoint_id);

                Ok(map.into_iter().collect())
            }))
            .await
    }

    pub async fn close(&self) -> Result<()> {
        self.api
            .call(act!(actor => async move {
                actor.closing = true;
                actor.doc.leave().await?;
                actor.doc.close().await
            }))
            .await
    }
}

impl Actor<anyhow::Error> for RouterActor {
    async fn run(&mut self) -> Result<()> {
        let mut ip_tick = tokio::time::interval(IP_TICK);
        ip_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                action = self.rx.recv_async() => {
                    let Ok(action) = action else { break };
                    action(self).await;
                    if self.closing {
                        break;
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    break
                }

                _ = ip_tick.tick() => {
                    if matches!(self.my_ip, RouterIp::AssignedIp(_)) {
                        // Two groups that were separated may both have handed out our ip
                        if self.last_conflict_check.elapsed() > IP_CONFLICT_CHECK {
                            self.last_conflict_check = tokio::time::Instant::now();
                            self.resolve_ip_conflict().await;
                        }
                    } else if let Ok(true) = self.advance_ip_state().await {
                        info!("Acquired IP: {:?}", self.my_ip);
                    }
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IpAssignment {
    pub ip: Ipv4Addr,
    pub endpoint_id: EndpointId,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IpCandidate {
    pub ip: Ipv4Addr,
    pub endpoint_id: EndpointId,
}

fn query_prefix(q: impl Into<String>) -> impl Into<Query> {
    QueryBuilder::<SingleLatestPerKeyQuery>::default()
        .key_prefix(q.into())
        .build()
}

// The keys carry all information. Entry contents are transferred separately and
// may never arrive, so nothing must depend on them.
fn key_ip_assigned(ip: Ipv4Addr, endpoint_id: EndpointId) -> String {
    format!("/assigned/ip/{ip}/{endpoint_id}")
}

fn key_prefix_ip_assigned(ip: Ipv4Addr) -> String {
    format!("/assigned/ip/{ip}/")
}

fn key_ip_assigned_prefix() -> String {
    "/assigned/ip/".to_string()
}

fn key_ip_candidate(ip: Ipv4Addr, endpoint_id: EndpointId) -> String {
    format!("/candidates/ip/{ip}/{endpoint_id}")
}

fn key_ip_candidate_prefix() -> String {
    "/candidates/ip/".to_string()
}

// "/assigned/ip/{ip}/{endpoint_id}" and "/candidates/ip/{ip}/{endpoint_id}"
fn parse_key(key: &[u8]) -> Option<(Ipv4Addr, EndpointId)> {
    let mut parts = std::str::from_utf8(key).ok()?.split('/').skip(3);
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

/// If several peers claimed an ip the latest claim wins, on every node alike.
/// Sorted from oldest to newest.
fn current_assignments(claims: Vec<(u64, IpAssignment)>) -> Vec<IpAssignment> {
    let mut latest: BTreeMap<Ipv4Addr, (u64, EndpointId)> = BTreeMap::new();
    for (timestamp, a) in claims {
        let claim = (timestamp, a.endpoint_id);
        let current = latest.entry(a.ip).or_insert(claim);
        *current = (*current).max(claim);
    }
    let mut current: Vec<_> = latest.into_iter().collect();
    current.sort_by_key(|(_, claim)| *claim);
    current
        .into_iter()
        .map(|(ip, (_, endpoint_id))| IpAssignment { ip, endpoint_id })
        .collect()
}

/// Picks the address to request: the preferred one, else the one after the
/// highest in use, else the lowest gap.
fn pick_ip(subnet: Ipv4Addr, used: &HashSet<Ipv4Addr>, preferred: Option<Ipv4Addr>) -> Option<Ipv4Addr> {
    let [a, b, c, _] = subnet.octets();
    let host = |h: u8| Ipv4Addr::new(a, b, c, h);
    let free = |ip: &Ipv4Addr| (2..=254).contains(&ip.octets()[3]) && !used.contains(ip);

    if let Some(ip) = preferred.filter(|ip| same_subnet(*ip, subnet) && free(ip)) {
        return Some(ip);
    }
    let highest = used
        .iter()
        .filter(|ip| same_subnet(**ip, subnet))
        .map(|ip| ip.octets()[3])
        .max()
        .unwrap_or(1);
    let next = host(highest.saturating_add(1));
    if free(&next) {
        return Some(next);
    }
    (2..=254).map(host).find(free)
}

fn key_prefix_ip_candidates(ip: Ipv4Addr) -> String {
    format!("/candidates/ip/{ip}/")
}

impl RouterActor {
    async fn read_entries(&mut self, prefix: String) -> Result<Vec<(u64, Ipv4Addr, EndpointId)>> {
        Ok(self
            .doc
            .get_many(query_prefix(prefix))
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flatten()
            .filter_map(|e| parse_key(e.key()).map(|(ip, id)| (e.timestamp(), ip, id)))
            .collect())
    }

    async fn read_assignments(&mut self, prefix: String) -> Result<Vec<IpAssignment>> {
        let claims = self
            .read_entries(prefix)
            .await?
            .into_iter()
            .map(|(t, ip, endpoint_id)| (t, IpAssignment { ip, endpoint_id }))
            .collect();
        Ok(current_assignments(claims))
    }

    async fn read_candidates(&mut self, prefix: String) -> Result<Vec<IpCandidate>> {
        Ok(self
            .read_entries(prefix)
            .await?
            .into_iter()
            .map(|(_, ip, endpoint_id)| IpCandidate { ip, endpoint_id })
            .collect())
    }

    async fn read_all_ip_assignments(&mut self) -> Result<Vec<IpAssignment>> {
        self.read_assignments(key_ip_assigned_prefix()).await
    }

    async fn read_all_ip_candidates(&mut self) -> Result<Vec<IpCandidate>> {
        self.read_candidates(key_ip_candidate_prefix()).await
    }

    // Assigned IPs, `None` means free
    async fn read_ip_assignment(&mut self, ip: Ipv4Addr) -> Result<Option<IpAssignment>> {
        Ok(self
            .read_assignments(key_prefix_ip_assigned(ip))
            .await?
            .pop())
    }

    // Every ip another peer has or is asking for
    async fn read_used_ips(&mut self) -> Result<HashSet<Ipv4Addr>> {
        let me = self.endpoint_id;
        let mut used: HashSet<Ipv4Addr> = self
            .read_all_ip_assignments()
            .await?
            .into_iter()
            .filter(|a| a.endpoint_id != me)
            .map(|a| a.ip)
            .collect();
        used.extend(
            self.read_all_ip_candidates()
                .await?
                .into_iter()
                .filter(|c| c.endpoint_id != me)
                .map(|c| c.ip),
        );
        Ok(used)
    }

    // Candidate IPs
    async fn read_ip_candidates(&mut self, ip: Ipv4Addr) -> Result<Vec<IpCandidate>> {
        self.read_candidates(key_prefix_ip_candidates(ip)).await
    }

    // write ip assigned
    async fn write_ip_assignment(&mut self, ip: Ipv4Addr, endpoint_id: EndpointId) -> Result<()> {
        match self.read_ip_assignment(ip).await? {
            Some(a) if a.endpoint_id == endpoint_id => return Ok(()),
            Some(_) => bail!("ip already assigned"),
            None => {}
        }

        // check for multiple candidates
        let mut candidates = self.read_ip_candidates(ip).await?;
        if candidates.is_empty() {
            bail!("no candidates for this ip");
        }

        candidates.sort_by_key(|c| {
            let mut hasher = sha2::Sha256::new();
            hasher.update(c.endpoint_id.as_bytes());
            hasher.update(ip.to_string().as_bytes());
            hasher.finalize()
        });

        if candidates[0].endpoint_id != endpoint_id {
            // Withdraw, otherwise our candidacy would outlive this attempt
            let _ = self
                .doc
                .del(self.author_id, key_ip_candidate(ip, endpoint_id))
                .await;
            bail!("not the chosen candidate");
        }

        // We are the chosen one!
        // 1. write our ip assignment
        // 2. delete all candidates for this ip
        let data = postcard::to_stdvec(&IpAssignment { ip, endpoint_id })?;
        self.doc
            .set_bytes(self.author_id, key_ip_assigned(ip, endpoint_id), data)
            .await?;

        let _ = self
            .doc
            .del(self.author_id, key_prefix_ip_candidates(ip))
            .await;

        Ok(())
    }

    // write ip candidate
    async fn write_ip_candidate(
        &mut self,
        ip: Ipv4Addr,
        endpoint_id: EndpointId,
    ) -> Result<IpCandidate> {
        // already assigned? don't write
        if self
            .read_ip_assignment(ip)
            .await?
            .is_some_and(|a| a.endpoint_id != endpoint_id)
        {
            bail!("ip already assigned");
        }

        // read existing candidates; Ok(vec![]) when none exist
        let candidates = self.read_ip_candidates(ip).await.unwrap_or_default();

        // if someone else is already a candidate, treat as contested and skip writing
        if candidates.iter().any(|c| c.endpoint_id != endpoint_id) {
            anyhow::bail!("ip candidate already exists");
        }

        // idempotent for our own node_id
        let candidate = IpCandidate { ip, endpoint_id };
        let data = postcard::to_stdvec(&candidate)?;
        self.doc
            .set_bytes(self.author_id, key_ip_candidate(ip, endpoint_id), data)
            .await?;
        Ok(candidate)
    }

    async fn get_endpoint_id_from_ip(&mut self, ip: Ipv4Addr) -> Result<EndpointId> {
        self.read_all_ip_assignments()
            .await?
            .iter()
            .find(|assignment| assignment.ip == ip)
            .map(|a| a.endpoint_id)
            .ok_or_else(|| anyhow::anyhow!("no endpoint_id found for ip"))
    }

    async fn get_ip_from_endpoint_id(&mut self, endpoint_id: EndpointId) -> Result<Ipv4Addr> {
        self.read_all_ip_assignments()
            .await?
            .iter()
            .rev()
            .find(|assignment| assignment.endpoint_id == endpoint_id)
            .map(|a| a.ip)
            .ok_or_else(|| anyhow::anyhow!("no ip found for endpoint_id"))
    }
}

impl RouterActor {
    async fn advance_ip_state(&mut self) -> Result<bool> {
        match self.my_ip.clone() {
            RouterIp::NoIp => {
                // Peers still remember us from an earlier session
                if let Some(ip) = self.own_assignment().await? {
                    self.my_ip = RouterIp::AssignedIp(ip);
                    return Ok(true);
                }

                let next_ip = self.get_next_ip().await?;

                self.my_ip = RouterIp::AquiringIp(
                    self.write_ip_candidate(next_ip, self.endpoint_id).await?,
                    tokio::time::Instant::now(),
                );
                Ok(false)
            }
            RouterIp::AquiringIp(ip_candidate, start_time) => {
                if start_time.elapsed() > Duration::from_secs(5) {
                    if self
                        .write_ip_assignment(ip_candidate.ip, ip_candidate.endpoint_id)
                        .await
                        .is_ok()
                    {
                        self.my_ip = RouterIp::AssignedIp(ip_candidate.ip);
                        return Ok(true);
                    } else {
                        self.my_ip = RouterIp::NoIp;
                    }
                }
                Ok(false)
            }
            _ => Ok(true),
        }
    }

    async fn own_assignment(&mut self) -> Result<Option<Ipv4Addr>> {
        let mine = self
            .read_all_ip_assignments()
            .await?
            .into_iter()
            .filter(|a| a.endpoint_id == self.endpoint_id && same_subnet(a.ip, self.subnet))
            .map(|a| a.ip)
            .collect::<Vec<_>>();
        Ok(self
            .preferred_ip
            .filter(|ip| mine.contains(ip))
            .or_else(|| mine.last().copied()))
    }

    async fn resolve_ip_conflict(&mut self) {
        let RouterIp::AssignedIp(ip) = self.my_ip else {
            return;
        };
        if let Ok(Some(assignment)) = self.read_ip_assignment(ip).await
            && assignment.endpoint_id != self.endpoint_id
        {
            // The latest assignment wins on every node, so exactly one side yields.
            info!("{ip} now belongs to another peer, requesting a new ip");
            self.preferred_ip = None;
            self.my_ip = RouterIp::NoIp;
        }
    }

    async fn get_next_ip(&mut self) -> Result<Ipv4Addr> {
        let used = self.read_used_ips().await?;
        pick_ip(self.subnet, &used, self.preferred_ip).context("no more ips available")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SUBNET: Ipv4Addr = Ipv4Addr::new(10, 80, 7, 0);

    fn ip(host: u8) -> Ipv4Addr {
        Ipv4Addr::new(10, 80, 7, host)
    }

    #[test]
    fn picks_first_next_and_gap() {
        assert_eq!(pick_ip(SUBNET, &HashSet::new(), None), Some(ip(2)));
        assert_eq!(pick_ip(SUBNET, &[ip(2), ip(9)].into(), None), Some(ip(10)));
        assert_eq!(pick_ip(SUBNET, &[ip(2), ip(254)].into(), None), Some(ip(3)));
        let full = (2..=254).map(ip).collect();
        assert_eq!(pick_ip(SUBNET, &full, None), None);
    }

    #[test]
    fn preferred_ip_only_if_free_and_in_subnet() {
        let used = [ip(2)].into();
        assert_eq!(pick_ip(SUBNET, &used, Some(ip(40))), Some(ip(40)));
        assert_eq!(pick_ip(SUBNET, &used, Some(ip(2))), Some(ip(3)));
        let foreign = Ipv4Addr::new(172, 22, 0, 5);
        assert_eq!(pick_ip(SUBNET, &used, Some(foreign)), Some(ip(3)));
    }

    #[test]
    fn keys_carry_ip_and_peer() {
        let id = SecretKey::generate(&mut rand::rng()).public();
        assert_eq!(parse_key(key_ip_assigned(ip(5), id).as_bytes()), Some((ip(5), id)));
        assert_eq!(parse_key(key_ip_candidate(ip(6), id).as_bytes()), Some((ip(6), id)));
        assert_eq!(parse_key(b"/assigned/ip/10.80.7.5"), None);
        assert_eq!(parse_key(b"/other"), None);
    }

    #[test]
    fn latest_claim_of_an_ip_wins_in_any_order() {
        let [a, b] = [(); 2].map(|_| SecretKey::generate(&mut rand::rng()).public());
        let claim = |t, host, endpoint_id| (t, IpAssignment { ip: ip(host), endpoint_id });
        let mut claims = vec![claim(1, 2, a), claim(5, 2, b), claim(3, 3, a)];
        for _ in 0..2 {
            let current: Vec<_> = current_assignments(claims.clone())
                .into_iter()
                .map(|c| (c.ip, c.endpoint_id))
                .collect();
            assert_eq!(current, [(ip(3), a), (ip(2), b)]);
            claims.reverse();
        }
    }

    #[test]
    fn record_peers_accepts_any_count() {
        let ids: Vec<EndpointId> = (0..7)
            .map(|_| SecretKey::generate(&mut rand::rng()).public())
            .collect();
        assert_eq!(record_peers([]), [[0; 32]; 5]);
        assert_eq!(record_peers(ids[..1].to_vec())[0], *ids[0].as_bytes());
        assert_eq!(record_peers(ids.clone())[4], *ids[4].as_bytes());
    }

    /// Peers have to see each other even if the separate transfer of entry
    /// contents fails. Here it always does, nobody serves the blobs protocol.
    #[tokio::test(flavor = "multi_thread")]
    async fn peers_are_listed_without_entry_contents() {
        use iroh::discovery::static_provider::StaticProvider;

        let addresses = StaticProvider::new();
        let name = format!("list-{}", rand::random::<u64>());
        let keys = [
            SecretKey::generate(&mut rand::rng()),
            SecretKey::generate(&mut rand::rng()),
        ];
        let mut tasks = Vec::new();
        for i in 0..2 {
            let endpoint = Endpoint::empty_builder(iroh::RelayMode::Disabled)
                .secret_key(keys[i].clone())
                .discovery(addresses.clone())
                .bind()
                .await
                .unwrap();
            addresses.set_endpoint_info(endpoint.addr());
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let blobs = MemStore::default();
            let docs = Docs::memory()
                .spawn(endpoint.clone(), (*blobs).clone(), gossip.clone())
                .await
                .unwrap();
            let protocols = iroh::protocol::Router::builder(endpoint.clone())
                .accept(iroh_gossip::ALPN, gossip.clone())
                .accept(iroh_docs::ALPN, docs.clone())
                .spawn();
            let builder = Router::builder()
                .entry_name(&name)
                .password("pw")
                .secret_key(keys[i].clone())
                .endpoint(endpoint)
                .gossip(gossip)
                .docs(docs)
                .blobs(blobs)
                .known_peers(vec![keys[1 - i].public()]);
            tasks.push(tokio::spawn(async move {
                (builder.build().await.unwrap(), protocols)
            }));
        }
        let mut nodes = Vec::new();
        for task in tasks {
            nodes.push(task.await.unwrap());
        }

        let mut seen = Vec::new();
        for _ in 0..80 {
            seen.clear();
            for (router, _) in &nodes {
                seen.push((router.get_ip_state().await.unwrap(), router.get_peers().await.unwrap()));
            }
            let sees = |i: usize| {
                let RouterIp::AssignedIp(other) = seen[1 - i].0 else {
                    return false;
                };
                seen[i].1 == [(keys[1 - i].public(), Some(other))]
            };
            if sees(0) && sees(1) && seen[0].0 != seen[1].0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("peers don't see each other: {seen:#?}");
    }
}
