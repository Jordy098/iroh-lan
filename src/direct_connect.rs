use actor_helper::{Action, Handle, act};
use anyhow::Result;
use iroh::{
    EndpointId,
    endpoint::{Connection, RecvStream, SendStream},
    protocol::ProtocolHandler,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, hash_map::Entry};
use tracing::{debug, info};

use crate::{connection::Conn, local_networking::Ipv4Pkg};

#[derive(Debug, Clone)]
pub struct Direct {
    api: Handle<DirectActor, anyhow::Error>,
}

#[derive(Debug)]
struct DirectActor {
    peers: HashMap<EndpointId, Conn>,
    endpoint: iroh::endpoint::Endpoint,
    rx: actor_helper::Receiver<Action<DirectActor>>,
    direct_connect_tx: tokio::sync::broadcast::Sender<DirectMessage>,
    closing: bool,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum DirectMessage {
    IpPacket(Ipv4Pkg),
    IDontLikeWarnings,
}

impl Direct {
    pub const ALPN: &[u8] = b"/iroh/lan-direct/1";
    pub fn new(
        endpoint: iroh::endpoint::Endpoint,
        direct_connect_tx: tokio::sync::broadcast::Sender<DirectMessage>,
    ) -> Self {
        let (api, rx) = Handle::channel();
        let mut actor = DirectActor {
            peers: HashMap::new(),
            endpoint,
            rx,
            direct_connect_tx,
            closing: false,
        };
        tokio::spawn(async move { actor.run().await });
        Self { api }
    }

    pub async fn handle_connection(&self, conn: Connection) -> Result<()> {
        // Wait for the stream outside of the actor: a remote that connects but
        // never opens a stream must not block traffic to all other peers.
        let (send_stream, recv_stream) = conn.accept_bi().await?;
        self.api
            .call(act!(actor => actor.handle_connection(conn, send_stream, recv_stream)))
            .await
    }

    pub async fn route_packet(&self, to: EndpointId, pkg: DirectMessage) -> Result<()> {
        self.api
            .call(act!(actor => actor.route_packet(to, pkg)))
            .await
    }

    pub async fn get_endpoint(&self) -> iroh::endpoint::Endpoint {
        self.api
            .call(act!(actor => actor.get_endpoint()))
            .await
            .unwrap()
    }

    pub async fn get_conn_state(
        &self,
        endpoint_id: EndpointId,
    ) -> Result<crate::connection::ConnState> {
        self.api
            .call(act!(actor => actor.get_conn_state(endpoint_id)))
            .await
    }

    pub async fn close(&self) -> Result<()> {
        self.api.call(act!(actor => actor.close())).await
    }
}

impl DirectActor {
    async fn run(&mut self) {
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
            }
        }
    }

    async fn handle_connection(
        &mut self,
        conn: Connection,
        send_stream: SendStream,
        recv_stream: RecvStream,
    ) -> Result<()> {
        info!("New direct connection from {:?}", conn.remote_id());
        let remote_id = conn.remote_id();

        // Endpoint ids are stable across restarts, so a returning peer may still
        // have an entry whose actor already gave up reconnecting.
        if let Some(existing) = self.peers.get(&remote_id)
            && existing.get_state().await == crate::connection::ConnState::Closed
        {
            self.peers.remove(&remote_id);
        }

        match self.peers.entry(remote_id) {
            Entry::Occupied(entry) => {
                entry
                    .get()
                    .incoming_connection(conn, send_stream, recv_stream)
                    .await?;
            }
            Entry::Vacant(entry) => {
                entry.insert(
                    Conn::new(
                        self.endpoint.clone(),
                        conn,
                        send_stream,
                        recv_stream,
                        self.direct_connect_tx.clone(),
                    )
                    .await?,
                );
            }
        }

        Ok(())
    }

    async fn route_packet(&mut self, to: EndpointId, pkg: DirectMessage) -> Result<()> {
        match self.peers.entry(to) {
            Entry::Occupied(entry) => {
                if entry.get().get_state().await == crate::connection::ConnState::Closed {
                    debug!("Connection to peer {} closed, removing", to);
                    entry.remove();
                    return Err(anyhow::anyhow!("connection to peer is not running"));
                }

                entry.get().write(pkg).await?;
            }
            Entry::Vacant(entry) => {
                let conn =
                    Conn::connect(self.endpoint.clone(), to, self.direct_connect_tx.clone()).await;

                conn.write(pkg).await?;
                entry.insert(conn);
            }
        }

        Ok(())
    }

    pub async fn get_conn_state(
        &self,
        endpoint_id: EndpointId,
    ) -> Result<crate::connection::ConnState> {
        Ok(self
            .peers
            .get(&endpoint_id)
            .cloned()
            .ok_or(anyhow::anyhow!("no connection to peer"))?
            .get_state()
            .await)
    }

    pub async fn get_endpoint(&self) -> Result<iroh::endpoint::Endpoint> {
        Ok(self.endpoint.clone())
    }

    pub async fn close(&mut self) -> Result<()> {
        for (_, conn) in self.peers.drain() {
            let _ = conn.close().await;
        }
        self.closing = true;
        Ok(())
    }
}

impl ProtocolHandler for Direct {
    async fn accept(
        &self,
        connection: iroh::endpoint::Connection,
    ) -> Result<(), iroh::protocol::AcceptError> {
        let _ = self.handle_connection(connection).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use iroh::{
        Endpoint, RelayMode, SecretKey, discovery::static_provider::StaticProvider,
        protocol::Router,
    };
    use tokio::sync::broadcast::Receiver;

    use super::*;

    struct Node {
        direct: Direct,
        router: Router,
        received: Receiver<DirectMessage>,
    }

    // Local only, `addresses` stands in for the discovery service.
    async fn node(key: &SecretKey, addresses: &StaticProvider) -> Node {
        let endpoint = Endpoint::empty_builder(RelayMode::Disabled)
            .secret_key(key.clone())
            .discovery(addresses.clone())
            .bind()
            .await
            .unwrap();
        addresses.set_endpoint_info(endpoint.addr());
        let (tx, received) = tokio::sync::broadcast::channel(1024);
        let direct = Direct::new(endpoint.clone(), tx);
        let router = Router::builder(endpoint)
            .accept(Direct::ALPN, direct.clone())
            .spawn();
        Node {
            direct,
            router,
            received,
        }
    }

    // An empty ipv4 packet, told apart by its identification field
    fn packet(id: u8) -> DirectMessage {
        let mut bytes = [0u8; 20];
        bytes[0] = 0x45;
        bytes[3] = 20;
        bytes[5] = id;
        DirectMessage::IpPacket(Ipv4Pkg::new(bytes).unwrap())
    }

    async fn expect_packet(node: &mut Node, id: u8) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let DirectMessage::IpPacket(p) = node.received.recv().await.unwrap()
                    && p.as_slice()[5] == id
                {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("packet {id} did not arrive"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn peer_reconnects_with_the_same_identity() {
        let addresses = StaticProvider::new();
        let (key_a, key_b) = (
            SecretKey::generate(&mut rand::rng()),
            SecretKey::generate(&mut rand::rng()),
        );
        let mut a = node(&key_a, &addresses).await;
        let mut b = node(&key_b, &addresses).await;

        a.direct.route_packet(key_b.public(), packet(1)).await.unwrap();
        expect_packet(&mut b, 1).await;
        b.direct.route_packet(key_a.public(), packet(2)).await.unwrap();
        expect_packet(&mut a, 2).await;

        b.direct.close().await.unwrap();
        b.router.shutdown().await.unwrap();
        // long enough for a to notice and to start reconnecting
        tokio::time::sleep(Duration::from_secs(2)).await;

        // a stays silent, the returning peer has to get through by itself
        let mut b = node(&key_b, &addresses).await;
        b.direct.route_packet(key_a.public(), packet(3)).await.unwrap();
        expect_packet(&mut a, 3).await;
        a.direct.route_packet(key_b.public(), packet(4)).await.unwrap();
        expect_packet(&mut b, 4).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn peers_dialing_each_other_at_once_settle_on_one_connection() {
        for _ in 0..5 {
            let addresses = StaticProvider::new();
            let (key_a, key_b) = (
                SecretKey::generate(&mut rand::rng()),
                SecretKey::generate(&mut rand::rng()),
            );
            let mut a = node(&key_a, &addresses).await;
            let mut b = node(&key_b, &addresses).await;

            let (ra, rb) = tokio::join!(
                a.direct.route_packet(key_b.public(), packet(1)),
                b.direct.route_packet(key_a.public(), packet(1)),
            );
            ra.unwrap();
            rb.unwrap();
            // packets in flight may get lost while settling, later ones must not
            tokio::time::sleep(Duration::from_secs(1)).await;
            for id in 10..20 {
                a.direct.route_packet(key_b.public(), packet(id)).await.unwrap();
                expect_packet(&mut b, id).await;
                b.direct.route_packet(key_a.public(), packet(id)).await.unwrap();
                expect_packet(&mut a, id).await;
            }
        }
    }
}
