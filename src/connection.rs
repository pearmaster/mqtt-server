//! One task per accepted TCP connection: frames raw bytes into MQTT v5
//! packets, completes the protocol acknowledgement flows this crate owns
//! (see the crate-level docs), and applies the QoS-aware tx-pipe
//! backpressure policy.

use std::net::SocketAddr;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rumqttc::mqttbytes::v5::Codec;
use rumqttc::{
    ConnAck, ConnAckProperties, ConnectReturnCode, Disconnect, DisconnectProperties,
    DisconnectReasonCode, Packet, PingResp, PubAck, QoS, SubAck, SubscribeReasonCode, UnsubAck,
    UnsubAckReason,
};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::codec::Framed;

use crate::error::MqttServerError;
use crate::registry::Registry;
use crate::{ConnectionId, InboundEvent};

pub(crate) struct ConnectionConfig {
    pub(crate) id: ConnectionId,
    pub(crate) stream: TcpStream,
    pub(crate) peer_addr: SocketAddr,
    pub(crate) registry: Registry,
    pub(crate) inbound_tx: flume::Sender<InboundEvent>,
    pub(crate) idle_timeout: Option<Duration>,
    pub(crate) max_packet_size: Option<u32>,
    pub(crate) per_connection_capacity: usize,
}

pub(crate) fn spawn(config: ConnectionConfig) {
    tokio::spawn(run(config));
}

async fn run(config: ConnectionConfig) {
    let ConnectionConfig {
        id,
        stream,
        peer_addr,
        registry,
        inbound_tx,
        idle_timeout,
        max_packet_size,
        per_connection_capacity,
    } = config;

    let codec = Codec {
        max_incoming_size: max_packet_size,
        max_outgoing_size: None,
    };
    let mut framed = Framed::new(stream, codec);

    let (outbound_tx, outbound_rx) = flume::bounded::<Packet>(per_connection_capacity);
    registry.register(id, outbound_tx);

    if let Err(err) = drive(
        id,
        peer_addr,
        &mut framed,
        &registry,
        &inbound_tx,
        &outbound_rx,
        idle_timeout,
    )
    .await
    {
        tracing::debug!(id, peer_addr = %peer_addr, %err, "connection ended");
    }

    registry.deregister(id);
    let _ = inbound_tx.send_async(InboundEvent::Disconnected { id }).await;
}

async fn drive(
    id: ConnectionId,
    peer_addr: SocketAddr,
    framed: &mut Framed<TcpStream, Codec>,
    registry: &Registry,
    inbound_tx: &flume::Sender<InboundEvent>,
    outbound_rx: &flume::Receiver<Packet>,
    idle_timeout: Option<Duration>,
) -> Result<(), MqttServerError> {
    loop {
        tokio::select! {
            frame = read_next(framed, idle_timeout) => {
                let Some(frame) = frame else {
                    // Idle timeout elapsed with nothing received.
                    return Ok(());
                };
                let packet = frame?;
                let keep_going = handle_packet(id, peer_addr, packet, framed, registry, inbound_tx).await?;
                if !keep_going {
                    return Ok(());
                }
            }
            outgoing = outbound_rx.recv_async() => {
                match outgoing {
                    Ok(packet) => framed.send(packet).await?,
                    Err(_) => return Ok(()), // our own sender was dropped; connection is being torn down
                }
            }
        }
    }
}

/// `None` covers both "the idle timeout elapsed" and "the client closed the
/// connection" — `drive` treats both identically (clean close, not an
/// error), so they don't need to be distinguished here.
async fn read_next(
    framed: &mut Framed<TcpStream, Codec>,
    idle_timeout: Option<Duration>,
) -> Option<Result<Packet, MqttServerError>> {
    let frame = match idle_timeout {
        None => framed.next().await,
        Some(d) => match timeout(d, framed.next()).await {
            Ok(frame) => frame,
            Err(_elapsed) => return None,
        },
    };
    frame.map(|result| result.map_err(MqttServerError::from))
}

/// Caps a requested subscription QoS at 1, since this server never supports
/// QoS 2 in either direction.
fn cap_qos(qos: QoS) -> QoS {
    if qos == QoS::ExactlyOnce {
        QoS::AtLeastOnce
    } else {
        qos
    }
}

fn connack_max_qos_one() -> Packet {
    Packet::ConnAck(ConnAck {
        session_present: false,
        code: ConnectReturnCode::Success,
        properties: Some(ConnAckProperties {
            session_expiry_interval: None,
            receive_max: None,
            max_qos: Some(1),
            retain_available: None,
            max_packet_size: None,
            assigned_client_identifier: None,
            topic_alias_max: None,
            reason_string: None,
            user_properties: Vec::new(),
            wildcard_subscription_available: None,
            subscription_identifiers_available: None,
            shared_subscription_available: None,
            server_keep_alive: None,
            response_information: None,
            server_reference: None,
            authentication_method: None,
            authentication_data: None,
        }),
    })
}

/// `rumqttc-v5-next` (through at least 0.34.0-alpha) has a bug in
/// `Disconnect::len`/`write`: with `properties: None` and a non-`Normal`
/// reason code, the computed length under-counts the always-written
/// "property length = 0" byte by one, producing a malformed packet (and if
/// the computed length happens to be exactly 2, a *different* bug drops the
/// reason code entirely). Supplying a non-empty `reason_string` gives the
/// properties a nonzero length, which routes around both bugs while also
/// being a genuinely useful diagnostic for the disconnected client.
fn qos_not_supported_disconnect() -> Packet {
    Packet::Disconnect(Disconnect {
        reason_code: DisconnectReasonCode::QoSNotSupported,
        properties: Some(DisconnectProperties {
            session_expiry_interval: None,
            reason_string: Some("QoS 2 is not supported by this server".to_string()),
            user_properties: Vec::new(),
            server_reference: None,
        }),
    })
}

/// Sends `event` respecting the QoS-aware tx-pipe backpressure policy: QoS 0
/// publishes are dropped (with a log) rather than allowed to block; every
/// other event blocks until the app can accept it, since either it's a
/// reliable-delivery publish or a low-volume control event that must not be
/// silently lost.
async fn emit(
    inbound_tx: &flume::Sender<InboundEvent>,
    event: InboundEvent,
    qos: Option<QoS>,
) -> Result<(), MqttServerError> {
    if qos == Some(QoS::AtMostOnce) {
        if let Err(flume::TrySendError::Full(_)) = inbound_tx.try_send(event) {
            tracing::warn!("tx pipe full, dropping QoS 0 publish");
        }
        return Ok(());
    }

    if inbound_tx.send_async(event).await.is_err() {
        return Err(MqttServerError::Io(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "tx pipe consumer is gone",
        )));
    }
    Ok(())
}

/// Returns `Ok(true)` to keep the connection open, `Ok(false)` to close it
/// cleanly (client disconnected or committed a protocol violation we reject).
async fn handle_packet(
    id: ConnectionId,
    peer_addr: SocketAddr,
    packet: Packet,
    framed: &mut Framed<TcpStream, Codec>,
    registry: &Registry,
    inbound_tx: &flume::Sender<InboundEvent>,
) -> Result<bool, MqttServerError> {
    match packet {
        Packet::Connect(connect, _will, _auth) => {
            framed.send(connack_max_qos_one()).await?;
            let client_id = connect.client_id.clone();
            emit(
                inbound_tx,
                InboundEvent::Connected {
                    id,
                    peer_addr,
                    client_id,
                },
                None,
            )
            .await?;
            Ok(true)
        }

        Packet::PingReq(_) => {
            framed.send(Packet::PingResp(PingResp)).await?;
            Ok(true)
        }

        Packet::Publish(publish) => {
            match publish.qos {
                QoS::ExactlyOnce => {
                    framed.send(qos_not_supported_disconnect()).await?;
                    Ok(false)
                }
                QoS::AtLeastOnce => {
                    let pkid = publish.pkid;
                    let qos = publish.qos;
                    emit(inbound_tx, InboundEvent::Packet { id, packet: Box::new(Packet::Publish(publish)) }, Some(qos)).await?;
                    framed.send(Packet::PubAck(PubAck::new(pkid, None))).await?;
                    Ok(true)
                }
                QoS::AtMostOnce => {
                    let qos = publish.qos;
                    emit(inbound_tx, InboundEvent::Packet { id, packet: Box::new(Packet::Publish(publish)) }, Some(qos)).await?;
                    Ok(true)
                }
            }
        }

        Packet::Subscribe(subscribe) => {
            let subscription_id = subscribe.properties.as_ref().and_then(|p| p.id);
            for filter in &subscribe.filters {
                registry.record_subscribe(id, &filter.path, subscription_id);
            }
            let suback = SubAck {
                pkid: subscribe.pkid,
                return_codes: subscribe
                    .filters
                    .iter()
                    .map(|f| SubscribeReasonCode::Success(cap_qos(f.qos)))
                    .collect(),
                properties: None,
            };
            framed.send(Packet::SubAck(suback)).await?;
            emit(inbound_tx, InboundEvent::Packet { id, packet: Box::new(Packet::Subscribe(subscribe)) }, None).await?;
            Ok(true)
        }

        Packet::Unsubscribe(unsubscribe) => {
            for filter in &unsubscribe.filters {
                registry.record_unsubscribe(id, filter);
            }
            let unsuback = UnsubAck {
                pkid: unsubscribe.pkid,
                reasons: vec![UnsubAckReason::Success; unsubscribe.filters.len()],
                properties: None,
            };
            framed.send(Packet::UnsubAck(unsuback)).await?;
            emit(inbound_tx, InboundEvent::Packet { id, packet: Box::new(Packet::Unsubscribe(unsubscribe)) }, None).await?;
            Ok(true)
        }

        Packet::Disconnect(disconnect) => {
            emit(inbound_tx, InboundEvent::Packet { id, packet: Box::new(Packet::Disconnect(disconnect)) }, None).await?;
            Ok(false)
        }

        other => {
            emit(inbound_tx, InboundEvent::Packet { id, packet: Box::new(other) }, None).await?;
            Ok(true)
        }
    }
}
