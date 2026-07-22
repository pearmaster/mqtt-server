//! Minimal usage demo.
//!
//! Binds a server, logs every `InboundEvent`, and echoes every `PUBLISH` a
//! client sends straight back to that same client via the rx pipe. This
//! crate never does this itself — it's the simplest possible stand-in for
//! whatever real routing decision an embedding application would make. If
//! the client happens to be subscribed to the topic it just published,
//! watch the echoed `PUBLISH`'s `subscription_identifiers` get filled in
//! automatically.
//!
//! Run with `cargo run --example basic_relay`, then connect with any MQTT
//! v5 client (e.g. `mosquitto_pub`/`mosquitto_sub -V5`) against
//! `127.0.0.1:1883`.

use std::collections::HashSet;

use mqtt_server::{ConnectionId, InboundEvent, MqttServerBuilder, OutboundMessage, Packet, Publish};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_env_filter("info").init();

    let (server, inbound_rx, outbound_tx) = MqttServerBuilder::new("127.0.0.1:1883")
        .bind()
        .await
        .expect("failed to bind");

    tracing::info!(addr = %server.local_addr(), "listening");

    let mut connected: HashSet<ConnectionId> = HashSet::new();

    while let Ok(event) = inbound_rx.recv_async().await {
        match event {
            InboundEvent::Connected {
                id,
                peer_addr,
                client_id,
            } => {
                tracing::info!(id, %peer_addr, client_id, "client connected");
                connected.insert(id);
            }

            InboundEvent::Disconnected { id } => {
                tracing::info!(id, "client disconnected");
                connected.remove(&id);
            }

            InboundEvent::Packet { id, packet } => {
                if let Packet::Publish(publish) = *packet {
                    let topic = String::from_utf8_lossy(&publish.topic).into_owned();
                    tracing::info!(id, topic, "relaying publish back to its sender");

                    let echoed = Publish::new(topic, publish.qos, publish.payload, None);
                    if outbound_tx
                        .send_async(OutboundMessage {
                            id,
                            packet: Packet::Publish(echoed),
                        })
                        .await
                        .is_err()
                    {
                        tracing::warn!("server shut down while relaying");
                        break;
                    }
                }
            }
        }
    }
}
