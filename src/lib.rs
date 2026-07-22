//! A high-performance MQTT v5 packet-transport TCP server.
//!
//! This is **not** a spec-compliant broker: it never makes topic-based
//! routing decisions, enforces ACLs, or stores retained messages. What it
//! does own is everything a protocol-correct MQTT v5 endpoint must do
//! regardless of business logic — acknowledging client-initiated packets
//! (`CONNACK`, `PINGRESP`, `PUBACK`, `SUBACK`, `UNSUBACK`) and tagging
//! outbound publishes with the matching MQTT v5 Subscription Identifier(s).
//! Everything else (who receives what, retained-message emulation, auth) is
//! left to whatever consumes the "tx pipe" / produces the "rx pipe".
//!
//! QoS 2 is not supported: `CONNACK` advertises `Maximum QoS = 1`, so
//! compliant clients never attempt it; a client that does anyway is
//! disconnected with reason `QoSNotSupported`.

mod connection;
mod dispatch;
mod error;
mod registry;
mod subscriptions;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;

pub use error::MqttServerError;
pub use rumqttc::mqttbytes::v5::*;
pub use rumqttc::mqttbytes::QoS;

use registry::Registry;

/// Identifies one accepted TCP connection for as long as it's alive.
/// Allocated sequentially starting at 1; never reused.
pub type ConnectionId = u64;

/// An event surfaced on the tx pipe. See the crate-level docs for exactly
/// which received packets produce which event (some, like `PINGREQ` and a
/// rejected QoS 2 publish, are handled entirely by this crate and never
/// reach the tx pipe as a `Packet`).
#[derive(Debug)]
pub enum InboundEvent {
    /// A client completed the `CONNECT`/`CONNACK` handshake.
    Connected {
        id: ConnectionId,
        peer_addr: SocketAddr,
        client_id: String,
    },
    /// Any packet other than `PINGREQ` (answered automatically) or a
    /// rejected QoS 2 `PUBLISH` (see `Disconnected`). Boxed because `Packet`
    /// is much larger than this enum's other variants need to be.
    Packet {
        id: ConnectionId,
        packet: Box<Packet>,
    },
    /// The connection ended, whether by the client's own `DISCONNECT`, a
    /// protocol violation this crate rejected, a decode error, or the idle
    /// timeout.
    Disconnected { id: ConnectionId },
}

/// A message to send to one specific connection via the rx pipe. If `id`
/// doesn't name a currently-connected client, it's silently dropped (the
/// connection likely just closed, which is a normal race, not an error).
#[derive(Debug, Clone)]
pub struct OutboundMessage {
    pub id: ConnectionId,
    pub packet: Packet,
}

const DEFAULT_CHANNEL_CAPACITY: usize = 1024;
const DEFAULT_PER_CONNECTION_CAPACITY: usize = 32;
const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

pub struct MqttServerBuilder {
    addr: String,
    inbound_capacity: usize,
    outbound_capacity: usize,
    dispatch_workers: usize,
    idle_timeout: Option<Duration>,
    max_packet_size: Option<u32>,
}

impl MqttServerBuilder {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            inbound_capacity: DEFAULT_CHANNEL_CAPACITY,
            outbound_capacity: DEFAULT_CHANNEL_CAPACITY,
            dispatch_workers: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4),
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            max_packet_size: None,
        }
    }

    /// Capacity of the tx pipe (`InboundEvent`s the app receives).
    pub fn inbound_capacity(mut self, n: usize) -> Self {
        self.inbound_capacity = n;
        self
    }

    /// Capacity of the rx pipe (`OutboundMessage`s the app sends).
    pub fn outbound_capacity(mut self, n: usize) -> Self {
        self.outbound_capacity = n;
        self
    }

    /// Number of concurrent workers routing rx-pipe messages to connections.
    /// Defaults to the number of available CPUs.
    pub fn dispatch_workers(mut self, n: usize) -> Self {
        self.dispatch_workers = n.max(1);
        self
    }

    /// A connection that sends nothing at all for this long is closed and
    /// deregistered. `None` disables idle reaping entirely.
    pub fn idle_timeout(mut self, d: Option<Duration>) -> Self {
        self.idle_timeout = d;
        self
    }

    /// Caps incoming packet size so one misbehaving client can't grow its
    /// read buffer unboundedly. `None` leaves it unbounded.
    pub fn max_packet_size(mut self, n: Option<u32>) -> Self {
        self.max_packet_size = n;
        self
    }

    /// Binds the listening socket and starts the server's background tasks.
    pub async fn bind(
        self,
    ) -> Result<(MqttServer, flume::Receiver<InboundEvent>, flume::Sender<OutboundMessage>), MqttServerError>
    {
        let listener = TcpListener::bind(&self.addr).await?;
        let local_addr = listener.local_addr()?;

        let (inbound_tx, inbound_rx) = flume::bounded(self.inbound_capacity);
        let (outbound_tx, outbound_rx) = flume::bounded(self.outbound_capacity);

        let registry = Registry::new();
        let dispatch_handles =
            dispatch::spawn_workers(self.dispatch_workers, outbound_rx, registry.clone());

        let idle_timeout = self.idle_timeout;
        let max_packet_size = self.max_packet_size;

        let accept_handle = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, peer_addr)) => {
                        let id = registry.alloc_id();
                        connection::spawn(connection::ConnectionConfig {
                            id,
                            stream,
                            peer_addr,
                            registry: registry.clone(),
                            inbound_tx: inbound_tx.clone(),
                            idle_timeout,
                            max_packet_size,
                            per_connection_capacity: DEFAULT_PER_CONNECTION_CAPACITY,
                        });
                    }
                    Err(err) => {
                        tracing::warn!(%err, "accept error");
                    }
                }
            }
        });

        let server = MqttServer {
            local_addr,
            accept_handle,
            dispatch_handles,
        };

        Ok((server, inbound_rx, outbound_tx))
    }
}

/// A running server. Dropping this does not stop it — call [`MqttServer::shutdown`].
pub struct MqttServer {
    local_addr: SocketAddr,
    accept_handle: JoinHandle<()>,
    dispatch_handles: Vec<JoinHandle<()>>,
}

impl MqttServer {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stops accepting new connections and stops the dispatch workers.
    /// Connections already established keep running independently until
    /// their client disconnects or their idle timeout elapses; this does
    /// not forcibly close them.
    pub async fn shutdown(self) {
        self.accept_handle.abort();
        for handle in self.dispatch_handles {
            handle.abort();
        }
    }
}
