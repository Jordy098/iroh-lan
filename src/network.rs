use std::{collections::HashSet, net::Ipv4Addr, time::Duration};

use actor_helper::{Action, Actor, Handle, act, act_ok};
use anyhow::Result;
use iroh::{Endpoint, EndpointId, SecretKey};
use iroh_blobs::store::mem::MemStore;
use iroh_docs::protocol::Docs;
use iroh_gossip::{net::Gossip, proto::HyparviewConfig};
use tracing::{info, warn};

use crate::{
    Direct, DirectMessage, Router, Tun, identity::network_id, local_networking::Ipv4Pkg,
    router::RouterIp,
};

const TUN_TICK: Duration = Duration::from_millis(500);
const TUN_RETRY: Duration = Duration::from_secs(5);
const CLOSE_STEP_TIMEOUT: Duration = Duration::from_secs(3);

/// How to join a network. Everything but name and password is optional and
/// makes us come back as the same peer with the same ip.
#[derive(Debug, Clone)]
pub struct NetworkOptions {
    pub name: String,
    pub password: String,
    pub secret_key: SecretKey,
    pub preferred_ip: Option<Ipv4Addr>,
    pub known_peers: Vec<EndpointId>,
}

impl NetworkOptions {
    /// Joins as a new peer with a random identity.
    pub fn new(name: &str, password: &str) -> Self {
        Self {
            name: name.to_string(),
            password: password.to_string(),
            secret_key: SecretKey::generate(&mut rand::rng()),
            preferred_ip: None,
            known_peers: Vec::new(),
        }
    }
}

/// State of the virtual network adapter.
#[derive(Debug, Clone, Default)]
pub struct TunStatus {
    pub ip: Option<Ipv4Addr>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Network {
    api: Handle<NetworkActor, anyhow::Error>,
}

#[derive(Debug)]
struct NetworkActor {
    rx: actor_helper::Receiver<Action<NetworkActor>>,

    router: Router,
    direct: Direct,

    _router: iroh::protocol::Router,
    _endpoint: iroh::endpoint::Endpoint,

    network_id: String,
    tun: Option<Tun>,
    tun_status: TunStatus,
    last_tun_attempt: Option<tokio::time::Instant>,
    closing: bool,

    _local_to_direct_tx: tokio::sync::broadcast::Sender<Ipv4Pkg>,
    local_to_direct_rx: tokio::sync::broadcast::Receiver<Ipv4Pkg>,

    _direct_to_local_tx: tokio::sync::broadcast::Sender<DirectMessage>,
    direct_to_local_rx: tokio::sync::broadcast::Receiver<DirectMessage>,
}

impl Network {
    pub async fn new(name: &str, password: &str) -> Result<Self> {
        Self::with_options(NetworkOptions::new(name, password)).await
    }

    /// Resolves once at least one other peer of the network was found.
    pub async fn with_options(options: NetworkOptions) -> Result<Self> {
        let NetworkOptions {
            name,
            password,
            secret_key,
            preferred_ip,
            known_peers,
        } = options;
        let network_id = network_id(&name, &password);

        let endpoint = Endpoint::builder()
            .secret_key(secret_key.clone())
            .bind()
            .await?;

        let gossip_config = HyparviewConfig {
            neighbor_request_timeout: Duration::from_millis(2000),
            ..Default::default()
        };

        let gossip = Gossip::builder()
            .membership_config(gossip_config)
            .spawn(endpoint.clone());

        let blobs = MemStore::default();
        let docs = Docs::memory()
            .spawn(endpoint.clone(), (*blobs).clone(), gossip.clone())
            .await?;

        let (direct_connect_tx, direct_connect_rx) = tokio::sync::broadcast::channel(1024 * 16);
        let direct = Direct::new(endpoint.clone(), direct_connect_tx.clone());

        let _router = iroh::protocol::Router::builder(endpoint.clone())
            .accept(iroh_gossip::ALPN, gossip.clone())
            .accept(crate::Direct::ALPN, direct.clone())
            .accept(iroh_docs::ALPN, docs.clone())
            .accept(
                iroh_blobs::ALPN,
                iroh_blobs::BlobsProtocol::new(&blobs, None),
            )
            .spawn();

        let router = crate::Router::builder()
            .entry_name(&name)
            .password(&password)
            .preferred_ip(preferred_ip)
            .known_peers(known_peers)
            .secret_key(secret_key)
            .endpoint(endpoint.clone())
            .gossip(gossip)
            .docs(docs)
            .blobs(blobs)
            .build()
            .await?;

        let (api, rx) = Handle::channel();
        tokio::spawn(async move {
            let (to_remote_writer, to_remote_reader) = tokio::sync::broadcast::channel(1024 * 16);
            let mut actor = NetworkActor {
                rx,
                router,
                direct,

                _router,
                _endpoint: endpoint,

                network_id,
                tun: None,
                tun_status: TunStatus::default(),
                last_tun_attempt: None,
                closing: false,
                _local_to_direct_tx: to_remote_writer,
                local_to_direct_rx: to_remote_reader,
                _direct_to_local_tx: direct_connect_tx,
                direct_to_local_rx: direct_connect_rx,
            };
            let _ = actor.run().await;
        });

        Ok(Self { api })
    }

    pub async fn get_router_state(&self) -> Result<RouterIp> {
        self.api
            .call(act!(actor => actor.router.get_ip_state()))
            .await
    }

    pub async fn get_router_handle(&self) -> Result<Router> {
        self.api
            .call(act_ok!(actor => async move { actor.router.clone() }))
            .await
    }

    pub async fn get_node_id(&self) -> Result<EndpointId> {
        self.api
            .call(act!(actor => actor.router.get_node_id()))
            .await
    }

    pub async fn get_peers(&self) -> Result<Vec<(EndpointId, Option<std::net::Ipv4Addr>)>> {
        self.api.call(act!(actor => actor.router.get_peers())).await
    }

    /// Peers we currently hold a gossip connection to, i.e. that are online.
    pub async fn get_neighbors(&self) -> Result<HashSet<EndpointId>> {
        self.api
            .call(act!(actor => actor.router.get_neighbors()))
            .await
    }

    pub async fn get_tun_status(&self) -> Result<TunStatus> {
        self.api
            .call(act_ok!(actor => async move { actor.tun_status.clone() }))
            .await
    }

    pub async fn get_direct_handle(&self) -> Result<Direct> {
        self.api
            .call(act_ok!(actor => async move { actor.direct.clone() }))
            .await
    }

    /// Leaves the network and removes the network adapter.
    pub async fn close(&self) -> Result<()> {
        self.api
            .call(act_ok!(actor => async move {
                actor.closing = true;
                actor.close_tun().await;
                // The remote may be unreachable, don't let that block leaving
                let _ = tokio::time::timeout(CLOSE_STEP_TIMEOUT, actor.direct.close()).await;
                let _ = tokio::time::timeout(CLOSE_STEP_TIMEOUT, actor.router.close()).await;
                if tokio::time::timeout(CLOSE_STEP_TIMEOUT, actor._router.shutdown())
                    .await
                    .is_err()
                {
                    warn!("timed out closing the endpoint");
                }
            }))
            .await
    }
}

impl Actor<anyhow::Error> for NetworkActor {
    async fn run(&mut self) -> Result<()> {
        let mut ip_tick = tokio::time::interval(TUN_TICK);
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

                // the adapter follows the ip we are assigned
                _ = ip_tick.tick() => {
                    self.update_tun().await;
                }

                Ok(tun_recv) = self.local_to_direct_rx.recv(), if self.tun.is_some() => {
                    // Tun initialized, route packets
                    if let Ok(ip_pkg) = tun_recv.to_ipv4_packet() {
                        let dest = ip_pkg.get_destination();
                        if let Ok(to) = self.router.get_endpoint_id_from_ip(dest).await {
                            let _ = self.direct.route_packet(to, DirectMessage::IpPacket(tun_recv)).await;
                        }
                    }
                }

                Ok(direct_msg) = self.direct_to_local_rx.recv(), if self.tun.is_some() => {
                    // Route remote packet to tun if our ip
                    if let Some(tun) = &self.tun {
                        if let DirectMessage::IpPacket(ip_pkg) = direct_msg {
                            let _ = tun.write(ip_pkg).await;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

impl NetworkActor {
    async fn close_tun(&mut self) {
        if let Some(tun) = self.tun.take() {
            let _ = tun.close().await;
        }
        self.tun_status.ip = None;
    }

    async fn update_tun(&mut self) {
        let ip = match self.router.get_ip_state().await {
            Ok(RouterIp::AssignedIp(ip)) => Some(ip),
            _ => None,
        };
        if ip == self.tun_status.ip {
            return;
        }
        self.close_tun().await;

        let Some(ip) = ip else { return };
        if self
            .last_tun_attempt
            .is_some_and(|t| t.elapsed() < TUN_RETRY)
        {
            return;
        }
        self.last_tun_attempt = Some(tokio::time::Instant::now());

        match Tun::new(ip, &self.network_id, self._local_to_direct_tx.clone()).await {
            Ok(tun) => {
                info!("network adapter up with ip {ip}");
                self.tun = Some(tun);
                self.tun_status = TunStatus {
                    ip: Some(ip),
                    error: None,
                };
            }
            Err(e) => {
                warn!("failed to create network adapter: {e}");
                self.tun_status.error = Some(format!("failed to create network adapter: {e}"));
            }
        }
    }
}
