use std::{
    collections::VecDeque,
    sync::atomic::AtomicUsize,
    time::{Duration, SystemTime},
};

use crate::DirectMessage;
use actor_helper::{Action, Actor, Handle, Receiver, act, act_ok};
use anyhow::Result;
use iroh::endpoint::{Connection, VarInt};
use iroh::{
    Endpoint, EndpointId,
    endpoint::{RecvStream, SendStream},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, warn};

const QUEUE_SIZE: usize = 1024 * 16;
const MAX_RECONNECTS: usize = 5;
const RECONNECT_BACKOFF_BASE: Duration = Duration::from_millis(100);
// Both sides dialing each other within this window is treated as a
// simultaneous dial and resolved deterministically (see `attach_incoming`).
const SIMULTANEOUS_DIAL_WINDOW: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Conn {
    api: Handle<ConnActor, anyhow::Error>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnState {
    Connecting, // ConnActor::connect() called, waiting for connection to be established (in background)
    Idle,       // no active connection, can be connected
    Open,       // open bi directional streams
    Closed,     // connection closed by user or error
    Disconnected, // connection closed by remote peer, can be recovered within 5 retries after Closed
}

#[derive(Debug)]
struct ConnActor {
    rx: Receiver<Action<ConnActor>>,
    self_handle: Handle<ConnActor, anyhow::Error>,
    state: ConnState,

    // all of these need to be optionals so that we can create an empty
    // shell of the actor and then fill in the values later so we don't wait
    // forever in the main standalone loop for router events hanging on
    // route_packet failed
    conn: Option<Connection>,
    conn_endpoint_id: EndpointId,
    send_stream: Option<SendStream>,
    recv_stream: Option<RecvStream>,
    endpoint: Endpoint,

    last_reconnect: tokio::time::Instant,
    reconnect_backoff: Duration,
    reconnect_count: AtomicUsize,
    // when the current connection was established, if it was dialed by us
    dialed_at: Option<tokio::time::Instant>,

    external_sender: tokio::sync::broadcast::Sender<DirectMessage>,

    receiver_queue: VecDeque<DirectMessage>,
    receiver_notify: tokio::sync::Notify,

    sender_queue: VecDeque<DirectMessage>,
    sender_notify: tokio::sync::Notify,
}

impl Conn {
    pub async fn new(
        endpoint: Endpoint,
        conn: iroh::endpoint::Connection,
        send_stream: SendStream,
        recv_stream: RecvStream,
        external_sender: tokio::sync::broadcast::Sender<DirectMessage>,
    ) -> Result<Self> {
        let (api, rx) = Handle::channel();
        let mut actor = ConnActor::new(
            rx,
            api.clone(),
            external_sender,
            endpoint,
            conn.remote_id(),
            Some(conn),
            Some(send_stream),
            Some(recv_stream),
        )
        .await;
        tokio::spawn(async move { actor.run().await });
        Ok(Self { api })
    }

    pub async fn connect(
        endpoint: Endpoint,
        endpoint_id: EndpointId,
        external_sender: tokio::sync::broadcast::Sender<DirectMessage>,
    ) -> Self {
        let (api, rx) = Handle::channel();
        let mut actor = ConnActor::new(
            rx,
            api.clone(),
            external_sender,
            endpoint.clone(),
            endpoint_id,
            None,
            None,
            None,
        )
        .await;

        tokio::spawn(async move {
            actor.set_state(ConnState::Connecting);
            actor.run().await
        });
        let s = Self { api };

        tokio::spawn({
            let s = s.clone();
            async move {
                if let Ok((conn, send, recv)) = dial(&endpoint, endpoint_id).await {
                    let _ = s
                        .api
                        .call(act!(actor => actor.attach_dialed(conn, send, recv)))
                        .await;
                }
            }
        });

        s
    }

    pub async fn get_state(&self) -> ConnState {
        if let Ok(state) = self
            .api
            .call(act_ok!(actor => async move {
                actor.state
            }))
            .await
        {
            state
        } else {
            ConnState::Closed
        }
    }

    pub async fn close(&self) -> Result<()> {
        self.api.call(act_ok!(actor => actor.close())).await
    }

    pub async fn write(&self, pkg: DirectMessage) -> Result<()> {
        self.api.call(act_ok!(actor => actor.write(pkg))).await
    }

    pub async fn incoming_connection(
        &self,
        conn: Connection,
        send_stream: SendStream,
        recv_stream: RecvStream,
    ) -> Result<()> {
        self.api
            .call(act!(actor => actor.attach_incoming(conn, send_stream, recv_stream)))
            .await
    }
}

async fn dial(
    endpoint: &Endpoint,
    endpoint_id: EndpointId,
) -> Result<(Connection, SendStream, RecvStream)> {
    let conn = endpoint.connect(endpoint_id, crate::Direct::ALPN).await?;
    let (send_stream, recv_stream) = conn.open_bi().await?;
    Ok((conn, send_stream, recv_stream))
}

impl Actor<anyhow::Error> for ConnActor {
    async fn run(&mut self) -> Result<()> {
        let mut reconnect_ticker = tokio::time::interval(Duration::from_millis(500));
        let mut notification_ticker = tokio::time::interval(Duration::from_millis(500));

        reconnect_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        notification_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                Ok(action) = self.rx.recv_async() => {
                    action(self).await;
                    if self.state == ConnState::Closed {
                        break;
                    }
                }
                _ = reconnect_ticker.tick(), if self.state != ConnState::Closed => {

                    let need_reconnect = self.send_stream.is_none()
                        || self.conn.as_ref().and_then(|c| c.close_reason()).is_some();

                    if need_reconnect && self.last_reconnect.elapsed() > self.reconnect_backoff {
                        if self.reconnect_count.load(std::sync::atomic::Ordering::SeqCst) < MAX_RECONNECTS {
                            warn!("Send stream stopped");
                            let _ = self.try_reconnect().await;
                        } else {
                            warn!("Max reconnects reached, closing connection to {}", self.conn_endpoint_id);
                            break;
                        }
                    }
                }
                _ = notification_ticker.tick(), if self.state != ConnState::Closed
                        && (!self.sender_queue.is_empty()
                            || self.receiver_queue.is_empty()) => {

                    if !self.sender_queue.is_empty() {
                        self.sender_notify.notify_one();
                    }
                    if !self.receiver_queue.is_empty() {
                        self.receiver_notify.notify_one();
                    }
                }
                stream_recv = async {
                    let recv = self.recv_stream.as_mut().expect("checked in if via self.recv_stream.is_some()");
                    recv.read_u32_le().await
                }, if self.state != ConnState::Closed && self.recv_stream.is_some() => {
                    if let Ok(frame_size) = stream_recv {
                        let _res = self.remote_read_next(frame_size).await;
                    } else {
                        // stream is gone: drop it so we reconnect instead of
                        // polling a dead stream in a hot loop
                        self.send_stream = None;
                        self.recv_stream = None;
                        self.set_state(ConnState::Disconnected);
                    }
                }
                _ = self.sender_notify.notified(), if self.conn.is_some() && self.state == ConnState::Open => {
                    while !self.sender_queue.is_empty() {
                        if self.remote_write_next().await.is_err() {
                            warn!("Failed to write to remote, will attempt to reconnect");
                            self.set_state(ConnState::Disconnected);
                            break;
                        }
                    }
                }
                _ = self.receiver_notify.notified(), if self.conn.is_some() && self.state != ConnState::Closed => {

                    while let Some(msg) = self.receiver_queue.pop_back() {
                        if self.external_sender.send(msg.clone()).is_err() {
                            warn!("No active receivers for incoming messages");
                            self.set_state(ConnState::Disconnected);
                            break;
                        }
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    break
                }
            }
        }
        self.close().await;
        Ok(())
    }
}

impl ConnActor {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        rx: Receiver<Action<ConnActor>>,
        self_handle: Handle<ConnActor, anyhow::Error>,
        external_sender: tokio::sync::broadcast::Sender<DirectMessage>,
        endpoint: Endpoint,
        conn_endpoint_id: EndpointId,
        conn: Option<iroh::endpoint::Connection>,
        send_stream: Option<SendStream>,
        recv_stream: Option<RecvStream>,
    ) -> Self {
        Self {
            rx,
            state: if conn.is_some() && send_stream.is_some() && recv_stream.is_some() {
                ConnState::Open
            } else {
                ConnState::Disconnected
            },
            external_sender,
            receiver_queue: VecDeque::with_capacity(QUEUE_SIZE),
            sender_queue: VecDeque::with_capacity(QUEUE_SIZE),
            conn,
            send_stream,
            recv_stream,
            endpoint,
            receiver_notify: tokio::sync::Notify::new(),
            sender_notify: tokio::sync::Notify::new(),
            last_reconnect: tokio::time::Instant::now(),
            reconnect_backoff: Duration::from_millis(100),
            conn_endpoint_id,
            self_handle,
            reconnect_count: AtomicUsize::new(0),
            dialed_at: None,
        }
    }

    pub fn set_state(&mut self, state: ConnState) {
        self.state = state;
    }

    pub async fn close(&mut self) {
        self.state = ConnState::Closed;
        if let Some(conn) = self.conn.as_mut() {
            conn.close(VarInt::from_u32(400), b"Connection closed by user");
        }
        self.conn = None;
        self.send_stream = None;
        self.recv_stream = None;
    }

    pub async fn write(&mut self, pkg: DirectMessage) {
        self.sender_queue.push_front(pkg);
        self.sender_notify.notify_one();
    }

    fn has_live_connection(&self) -> bool {
        self.state == ConnState::Open
            && self.send_stream.is_some()
            && self
                .conn
                .as_ref()
                .is_some_and(|c| c.close_reason().is_none())
    }

    // Connection accepted from the remote peer.
    async fn attach_incoming(
        &mut self,
        conn: Connection,
        send_stream: SendStream,
        recv_stream: RecvStream,
    ) -> Result<()> {
        // If both sides dialed at the same time each would replace its own
        // connection with the other's and close both. The connection dialed by
        // the smaller endpoint id wins. An older connection is always replaced:
        // the remote most likely restarted.
        let just_dialed = self
            .dialed_at
            .is_some_and(|t| t.elapsed() < SIMULTANEOUS_DIAL_WINDOW);
        if just_dialed && self.has_live_connection() && self.endpoint.id() < self.conn_endpoint_id {
            conn.close(VarInt::from_u32(409), b"simultaneous dial");
            return Ok(());
        }
        self.dialed_at = None;
        self.attach(conn, send_stream, recv_stream)
    }

    // Connection we dialed ourselves.
    async fn attach_dialed(
        &mut self,
        conn: Connection,
        mut send_stream: SendStream,
        recv_stream: RecvStream,
    ) -> Result<()> {
        if self.has_live_connection() {
            // the remote reached us first
            conn.close(VarInt::from_u32(409), b"simultaneous dial");
            return Ok(());
        }
        // QUIC only announces a stream to the remote once data is sent on it.
        // Without this the remote would not notice the connection until our
        // first packet.
        let hello = postcard::to_stdvec(&DirectMessage::IDontLikeWarnings)?;
        send_stream.write_u32_le(hello.len() as u32).await?;
        send_stream.write_all(&hello).await?;

        self.dialed_at = Some(tokio::time::Instant::now());
        self.attach(conn, send_stream, recv_stream)
    }

    fn attach(
        &mut self,
        conn: Connection,
        send_stream: SendStream,
        recv_stream: RecvStream,
    ) -> Result<()> {
        if conn.close_reason().is_some() {
            // keep the actor alive, the reconnect ticker takes over
            self.state = ConnState::Disconnected;
            return Err(anyhow::anyhow!("connection closed"));
        }

        self.conn = Some(conn);
        self.send_stream = Some(send_stream);
        self.recv_stream = Some(recv_stream);
        self.state = ConnState::Open;
        self.sender_notify.notify_one();
        self.receiver_notify.notify_one();
        self.reconnect_backoff = RECONNECT_BACKOFF_BASE;
        self.reconnect_count
            .store(0, std::sync::atomic::Ordering::SeqCst);

        Ok(())
    }

    async fn try_reconnect(&mut self) -> Result<()> {
        if self.state == ConnState::Closed {
            return Err(anyhow::anyhow!("actor closed for good"));
        }

        self.state = ConnState::Connecting;
        self.reconnect_backoff *= 3;
        self.last_reconnect = tokio::time::Instant::now();

        self.send_stream = None;
        self.recv_stream = None;
        self.conn = None;

        tokio::spawn({
            let api = self.self_handle.clone();
            let endpoint = self.endpoint.clone();
            let conn_node_id = self.conn_endpoint_id;
            async move {
                if let Ok((conn, send, recv)) = dial(&endpoint, conn_node_id).await {
                    let _ = api
                        .call(act!(actor => actor.attach_dialed(conn, send, recv)))
                        .await;
                } else {
                    let _ = api.call(act_ok!(actor => async move { actor.reconnect_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) })).await;
                }
            }
        });
        Ok(())
    }

    async fn remote_write_next(&mut self) -> Result<()> {
        let start = SystemTime::now();
        let mut wrote = 0;
        if let Some(send_stream) = &mut self.send_stream {
            while let Some(msg) = self.sender_queue.back() {
                let bytes = postcard::to_stdvec(msg)?;
                send_stream.write_u32_le(bytes.len() as u32).await?;
                send_stream.write_all(bytes.as_slice()).await?;
                let _ = self.sender_queue.pop_back();
                wrote += 1;
                if wrote >= 256 {
                    break;
                }
            }
        } else {
            return Err(anyhow::anyhow!("no send stream"));
        }

        if !self.sender_queue.is_empty() {
            self.sender_notify.notify_one();
        }

        let end = SystemTime::now();
        let duration = end.duration_since(start).unwrap();
        debug!("write_remote: {wrote}; elapsed: {}", duration.as_millis());
        Ok(())
    }

    async fn remote_read_next(&mut self, frame_len: u32) -> Result<DirectMessage> {
        if let Some(recv_stream) = &mut self.recv_stream {
            let mut buf = vec![0; frame_len as usize];

            let start = SystemTime::now();
            recv_stream.read_exact(&mut buf).await?;

            if let Ok(pkg) = postcard::from_bytes(&buf) {
                match pkg {
                    DirectMessage::IpPacket(ip_pkg) => {
                        if let Ok(ip_pkg) = ip_pkg.to_ipv4_packet() {
                            let msg = DirectMessage::IpPacket(ip_pkg.into());
                            self.receiver_queue.push_front(msg.clone());
                            self.receiver_notify.notify_one();
                            let end = SystemTime::now();
                            let duration = end.duration_since(start).unwrap();
                            debug!("read_remote: elapsed: {}", duration.as_millis());
                            Ok(msg)
                        } else {
                            Err(anyhow::anyhow!("failed to convert to IPv4 packet"))
                        }
                    }
                    #[allow(unreachable_patterns)]
                    _ => Err(anyhow::anyhow!("unsupported message type")),
                }
            } else {
                Err(anyhow::anyhow!("failed to deserialize message"))
            }
        } else {
            Err(anyhow::anyhow!("no recv stream"))
        }
    }
}
