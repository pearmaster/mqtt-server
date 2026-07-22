use std::net::SocketAddr;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mqtt_server::{
    Codec, Connect, ConnectAuth, Filter, InboundEvent, MqttServerBuilder, OutboundMessage, Packet,
    Publish, QoS, Subscribe, SubscribeProperties, Unsubscribe,
};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

type TestClient = Framed<TcpStream, Codec>;

async fn connect_client(addr: SocketAddr, client_id: &str) -> TestClient {
    let stream = TcpStream::connect(addr).await.expect("tcp connect failed");
    let mut framed = Framed::new(
        stream,
        Codec {
            max_incoming_size: None,
            max_outgoing_size: None,
        },
    );
    let connect = Connect {
        keep_alive: 30,
        client_id: client_id.to_string(),
        clean_start: true,
        properties: None,
    };
    framed
        .send(Packet::Connect(connect, None, ConnectAuth::None))
        .await
        .expect("send CONNECT failed");
    framed
}

async fn expect_packet(client: &mut TestClient) -> Packet {
    tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .expect("timed out waiting for a packet")
        .expect("stream ended unexpectedly")
        .expect("packet decode error")
}

async fn expect_no_packet(client: &mut TestClient, within: Duration) {
    if tokio::time::timeout(within, client.next()).await.is_ok() {
        panic!("expected no packet, but one arrived");
    }
}

async fn recv_event(rx: &flume::Receiver<InboundEvent>) -> InboundEvent {
    tokio::time::timeout(Duration::from_secs(2), rx.recv_async())
        .await
        .expect("timed out waiting for an inbound event")
        .expect("tx pipe closed unexpectedly")
}

async fn expect_no_event(rx: &flume::Receiver<InboundEvent>, within: Duration) {
    if tokio::time::timeout(within, rx.recv_async()).await.is_ok() {
        panic!("expected no inbound event, but one arrived");
    }
}

/// Completes the CONNECT/CONNACK handshake and drains the resulting
/// `Connected` event, returning the connection id.
async fn handshake(
    addr: SocketAddr,
    client_id: &str,
    inbound_rx: &flume::Receiver<InboundEvent>,
) -> (TestClient, mqtt_server::ConnectionId) {
    let mut client = connect_client(addr, client_id).await;
    let connack = expect_packet(&mut client).await;
    let Packet::ConnAck(connack) = connack else {
        panic!("expected CONNACK, got {connack:?}");
    };
    assert_eq!(connack.properties.and_then(|p| p.max_qos), Some(1));

    let event = recv_event(inbound_rx).await;
    let InboundEvent::Connected { id, .. } = event else {
        panic!("expected Connected event, got {event:?}");
    };
    (client, id)
}

#[tokio::test]
async fn connect_and_ping() {
    let (server, inbound_rx, _outbound_tx) =
        MqttServerBuilder::new("127.0.0.1:0").bind().await.unwrap();
    let (mut client, _id) = handshake(server.local_addr(), "ping-client", &inbound_rx).await;

    client
        .send(Packet::PingReq(mqtt_server::PingReq))
        .await
        .unwrap();
    let response = expect_packet(&mut client).await;
    assert!(matches!(response, Packet::PingResp(_)));

    // PINGREQ/PINGRESP is pure keep-alive: nothing should reach the tx pipe.
    expect_no_event(&inbound_rx, Duration::from_millis(200)).await;
}

#[tokio::test]
async fn qos1_publish_gets_acked_and_forwarded() {
    let (server, inbound_rx, _outbound_tx) =
        MqttServerBuilder::new("127.0.0.1:0").bind().await.unwrap();
    let (mut client, id) = handshake(server.local_addr(), "qos1-client", &inbound_rx).await;

    let mut publish = Publish::new("some/topic", QoS::AtLeastOnce, b"hello".to_vec(), None);
    publish.pkid = 7;
    client.send(Packet::Publish(publish)).await.unwrap();

    let ack = expect_packet(&mut client).await;
    let Packet::PubAck(ack) = ack else {
        panic!("expected PUBACK, got {ack:?}");
    };
    assert_eq!(ack.pkid, 7);

    let event = recv_event(&inbound_rx).await;
    match event {
        InboundEvent::Packet { id: got_id, packet } => {
            assert_eq!(got_id, id);
            match *packet {
                Packet::Publish(p) => assert_eq!(&p.topic[..], b"some/topic"),
                other => panic!("expected Publish, got {other:?}"),
            }
        }
        other => panic!("expected Packet event, got {other:?}"),
    }
}

#[tokio::test]
async fn qos1_puback_waits_for_tx_pipe_to_have_room() {
    // Capacity 1: the Connected event from the handshake fills it, so the
    // next (QoS 1) send must block until the test drains a slot.
    let (server, inbound_rx, _outbound_tx) = MqttServerBuilder::new("127.0.0.1:0")
        .inbound_capacity(1)
        .bind()
        .await
        .unwrap();

    let mut client = connect_client(server.local_addr(), "backpressure-client").await;
    let _connack = expect_packet(&mut client).await;
    // Deliberately do NOT drain the Connected event yet — the tx pipe (capacity 1) is now full.

    let mut publish = Publish::new("some/topic", QoS::AtLeastOnce, b"hello".to_vec(), None);
    publish.pkid = 42;
    client.send(Packet::Publish(publish)).await.unwrap();

    // The tx pipe is full, so the connection task should be blocked before
    // it ever gets to send PUBACK.
    expect_no_packet(&mut client, Duration::from_millis(200)).await;

    // Draining the Connected event frees a slot, unblocking the publish's
    // send into the tx pipe.
    let connected = recv_event(&inbound_rx).await;
    assert!(matches!(connected, InboundEvent::Connected { .. }));

    // Now the publish event should be in the tx pipe, and only now does
    // PUBACK get sent.
    let event = recv_event(&inbound_rx).await;
    assert!(matches!(event, InboundEvent::Packet { .. }));

    let ack = expect_packet(&mut client).await;
    let Packet::PubAck(ack) = ack else {
        panic!("expected PUBACK, got {ack:?}");
    };
    assert_eq!(ack.pkid, 42);
}

#[tokio::test]
async fn qos0_publish_is_dropped_not_blocked_when_tx_pipe_is_full() {
    let (server, _inbound_rx, _outbound_tx) = MqttServerBuilder::new("127.0.0.1:0")
        .inbound_capacity(1)
        .bind()
        .await
        .unwrap();

    let mut client = connect_client(server.local_addr(), "qos0-drop-client").await;
    let _connack = expect_packet(&mut client).await;
    // Not draining the tx pipe: the Connected event fills its capacity-1 buffer.

    let publish = Publish::new("some/topic", QoS::AtMostOnce, b"hello".to_vec(), None);
    client.send(Packet::Publish(publish)).await.unwrap();

    // QoS 0 never acks, and dropping under backpressure must not stall the
    // connection task — prove it's still alive by getting a prompt PINGRESP.
    client
        .send(Packet::PingReq(mqtt_server::PingReq))
        .await
        .unwrap();
    let response = expect_packet(&mut client).await;
    assert!(matches!(response, Packet::PingResp(_)));
}

#[tokio::test]
async fn qos2_publish_is_rejected_with_disconnect() {
    let (server, inbound_rx, _outbound_tx) =
        MqttServerBuilder::new("127.0.0.1:0").bind().await.unwrap();
    let (mut client, id) = handshake(server.local_addr(), "qos2-client", &inbound_rx).await;

    let mut publish = Publish::new("some/topic", QoS::ExactlyOnce, b"hello".to_vec(), None);
    publish.pkid = 1;
    client.send(Packet::Publish(publish)).await.unwrap();

    let response = expect_packet(&mut client).await;
    let Packet::Disconnect(disconnect) = response else {
        panic!("expected DISCONNECT, got {response:?}");
    };
    assert_eq!(
        disconnect.reason_code,
        mqtt_server::DisconnectReasonCode::QoSNotSupported
    );

    let event = recv_event(&inbound_rx).await;
    match event {
        InboundEvent::Disconnected { id: got_id } => assert_eq!(got_id, id),
        other => panic!("expected Disconnected (no Packet event for a rejected QoS 2 publish), got {other:?}"),
    }
}

#[tokio::test]
async fn retain_flag_passes_through_untouched() {
    let (server, inbound_rx, _outbound_tx) =
        MqttServerBuilder::new("127.0.0.1:0").bind().await.unwrap();
    let (mut client, _id) = handshake(server.local_addr(), "retain-client", &inbound_rx).await;

    let mut publish = Publish::new("some/topic", QoS::AtMostOnce, b"hello".to_vec(), None);
    publish.retain = true;
    client.send(Packet::Publish(publish)).await.unwrap();

    let event = recv_event(&inbound_rx).await;
    match event {
        InboundEvent::Packet { packet, .. } => match *packet {
            Packet::Publish(p) => assert!(p.retain),
            other => panic!("expected Publish, got {other:?}"),
        },
        other => panic!("expected Packet event, got {other:?}"),
    }
}

// NOTE: this exercises exactly two overlapping subscriptions, not three or
// more. `rumqttc-v5-next` (confirmed through 0.34.0-alpha) has a decode bug
// in `PublishProperties::read` that mis-tracks its cursor specifically for
// the `SubscriptionIdentifier` property, causing it to stop parsing
// properties one entry early once three or more are present on one
// `PUBLISH` (verified in isolation: our own encoder produces spec-correct
// bytes — a manually-decoded byte dump matched the MQTT v5 wire format
// exactly — but this crate's own decoder then misreads them, leaking the
// trailing property bytes into the payload). That bug lives entirely in the
// third-party decoder our *test client* also depends on, not in this
// crate's logic: `SubscriptionTrie`'s own unit tests (`subscriptions.rs`)
// independently prove correct matching for four overlapping filters without
// going through any wire encoding at all. Two subscriptions here stays under
// the bug's threshold while still exercising real multi-id enrichment
// end-to-end.
#[tokio::test]
async fn subscribe_and_unsubscribe_enrich_matching_outbound_publishes() {
    let (server, inbound_rx, outbound_tx) =
        MqttServerBuilder::new("127.0.0.1:0").bind().await.unwrap();
    let (mut client, id) = handshake(server.local_addr(), "sub-client", &inbound_rx).await;

    // Two overlapping subscriptions, each its own SUBSCRIBE packet (a
    // Subscription Identifier applies to the whole packet per MQTT v5).
    for (pkid, filter, sub_id) in [
        (1u16, "home/kitchen/temp", 10usize),
        (2u16, "home/+/temp", 20usize),
    ] {
        let subscribe = Subscribe {
            pkid,
            filters: vec![Filter::new(filter, QoS::AtMostOnce)],
            properties: Some(SubscribeProperties {
                id: Some(sub_id),
                user_properties: Vec::new(),
            }),
        };
        client.send(Packet::Subscribe(subscribe)).await.unwrap();
        let suback = expect_packet(&mut client).await;
        assert!(matches!(suback, Packet::SubAck(_)));
        let event = recv_event(&inbound_rx).await;
        assert!(matches!(event, InboundEvent::Packet { .. }));
    }

    // A matching publish should be tagged with both subscription ids.
    let publish = Publish::new("home/kitchen/temp", QoS::AtMostOnce, b"21C".to_vec(), None);
    outbound_tx
        .send_async(OutboundMessage {
            id,
            packet: Packet::Publish(publish),
        })
        .await
        .unwrap();

    let received = expect_packet(&mut client).await;
    let Packet::Publish(received) = received else {
        panic!("expected Publish, got {received:?}");
    };
    let mut ids = received
        .properties
        .expect("expected properties with subscription identifiers")
        .subscription_identifiers;
    ids.sort_unstable();
    assert_eq!(ids, vec![10, 20]);

    // A non-matching topic gets no subscription ids at all.
    let publish = Publish::new("office/temp", QoS::AtMostOnce, b"21C".to_vec(), None);
    outbound_tx
        .send_async(OutboundMessage {
            id,
            packet: Packet::Publish(publish),
        })
        .await
        .unwrap();
    let received = expect_packet(&mut client).await;
    let Packet::Publish(received) = received else {
        panic!("expected Publish, got {received:?}");
    };
    assert!(
        received
            .properties
            .map(|p| p.subscription_identifiers.is_empty())
            .unwrap_or(true)
    );

    // Unsubscribing the exact-match filter removes just its id.
    let unsubscribe = Unsubscribe {
        pkid: 3,
        filters: vec!["home/kitchen/temp".to_string()],
        properties: None,
    };
    client.send(Packet::Unsubscribe(unsubscribe)).await.unwrap();
    let unsuback = expect_packet(&mut client).await;
    assert!(matches!(unsuback, Packet::UnsubAck(_)));
    let event = recv_event(&inbound_rx).await;
    assert!(matches!(event, InboundEvent::Packet { .. }));

    let publish = Publish::new("home/kitchen/temp", QoS::AtMostOnce, b"21C".to_vec(), None);
    outbound_tx
        .send_async(OutboundMessage {
            id,
            packet: Packet::Publish(publish),
        })
        .await
        .unwrap();
    let received = expect_packet(&mut client).await;
    let Packet::Publish(received) = received else {
        panic!("expected Publish, got {received:?}");
    };
    let ids = received
        .properties
        .expect("expected properties with subscription identifiers")
        .subscription_identifiers;
    assert_eq!(ids, vec![20]);
}

#[tokio::test]
async fn outbound_message_is_routed_only_to_the_addressed_connection() {
    let (server, inbound_rx, outbound_tx) = MqttServerBuilder::new("127.0.0.1:0")
        .dispatch_workers(4)
        .bind()
        .await
        .unwrap();

    let (mut client_a, id_a) = handshake(server.local_addr(), "client-a", &inbound_rx).await;
    let (mut client_b, _id_b) = handshake(server.local_addr(), "client-b", &inbound_rx).await;

    let publish = Publish::new("only/for/a", QoS::AtMostOnce, b"secret".to_vec(), None);
    outbound_tx
        .send_async(OutboundMessage {
            id: id_a,
            packet: Packet::Publish(publish),
        })
        .await
        .unwrap();

    let received = expect_packet(&mut client_a).await;
    match received {
        Packet::Publish(p) => assert_eq!(&p.topic[..], b"only/for/a"),
        other => panic!("expected Publish, got {other:?}"),
    }

    expect_no_packet(&mut client_b, Duration::from_millis(200)).await;
}

#[tokio::test]
async fn disconnecting_client_surfaces_disconnected_event() {
    let (server, inbound_rx, _outbound_tx) =
        MqttServerBuilder::new("127.0.0.1:0").bind().await.unwrap();
    let (client, id) = handshake(server.local_addr(), "bye-client", &inbound_rx).await;

    drop(client);

    let event = recv_event(&inbound_rx).await;
    match event {
        InboundEvent::Disconnected { id: got_id } => assert_eq!(got_id, id),
        other => panic!("expected Disconnected, got {other:?}"),
    }
}

#[tokio::test]
async fn idle_connection_is_closed_after_timeout() {
    let (server, inbound_rx, _outbound_tx) = MqttServerBuilder::new("127.0.0.1:0")
        .idle_timeout(Some(Duration::from_millis(150)))
        .bind()
        .await
        .unwrap();

    let (mut client, id) = handshake(server.local_addr(), "idle-client", &inbound_rx).await;

    // Send nothing at all and wait past the idle timeout.
    let event = recv_event(&inbound_rx).await;
    match event {
        InboundEvent::Disconnected { id: got_id } => assert_eq!(got_id, id),
        other => panic!("expected Disconnected from idle timeout, got {other:?}"),
    }

    // The server should have closed its side of the socket by now: the
    // client's stream should end (`None`), not yield a packet.
    match tokio::time::timeout(Duration::from_millis(200), client.next()).await {
        Ok(None) => {}
        Ok(Some(Ok(packet))) => panic!("expected the socket to be closed, got {packet:?}"),
        Ok(Some(Err(_))) => {} // a read error after close is also acceptable
        Err(_) => panic!("expected the server to have closed the socket by now"),
    }
}
