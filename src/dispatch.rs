//! Outbound dispatch: a pool of workers concurrently draining the rx pipe
//! (an MPMC `flume` channel, so this can actually parallelize across cores
//! instead of serializing all routing through one task), enriching
//! `PUBLISH` packets with matching subscription identifiers, and forwarding
//! to the addressed connection.

use rumqttc::Packet;

use crate::registry::Registry;
use crate::{ConnectionId, OutboundMessage};

pub(crate) fn spawn_workers(
    count: usize,
    outbound_rx: flume::Receiver<OutboundMessage>,
    registry: Registry,
) -> Vec<tokio::task::JoinHandle<()>> {
    (0..count.max(1))
        .map(|_| {
            let outbound_rx = outbound_rx.clone();
            let registry = registry.clone();
            tokio::spawn(worker(outbound_rx, registry))
        })
        .collect()
}

async fn worker(outbound_rx: flume::Receiver<OutboundMessage>, registry: Registry) {
    while let Ok(OutboundMessage { id, mut packet }) = outbound_rx.recv_async().await {
        let Some(sender) = registry.sender(id) else {
            tracing::debug!(id, "outbound message addressed to an unknown/closed connection, dropping");
            continue;
        };

        enrich_with_subscription_ids(&registry, id, &mut packet);

        // Non-blocking: a full per-connection queue or a connection that
        // just closed must not stall routing to every other connection.
        match sender.try_send(packet) {
            Ok(()) => {}
            Err(flume::TrySendError::Full(_)) => {
                tracing::warn!(id, "connection outbound queue full, dropping outbound message");
            }
            Err(flume::TrySendError::Disconnected(_)) => {
                tracing::debug!(id, "connection gone, dropping outbound message");
            }
        }
    }
}

/// If `packet` is a `Publish`, tags it with the subscription id(s) of every
/// one of `id`'s own subscriptions that match its topic. A no-op for every
/// other packet type, and a no-op (not an error) if nothing matches.
///
/// The bytes this produces are spec-correct regardless of how many ids are
/// present (verified independently: `SubscriptionTrie`'s unit tests cover
/// four overlapping filters, and the raw encoded bytes for a three-id case
/// were manually checked against the MQTT v5 wire format). Be aware,
/// though: `rumqttc-v5-next` (confirmed through 0.34.0-alpha) has a decoder
/// bug in `PublishProperties::read` that mis-tracks its cursor for the
/// `SubscriptionIdentifier` property specifically, causing it to stop
/// parsing one property early once three or more are present on a single
/// `PUBLISH` — any consumer decoding with that crate will silently lose an
/// id and misinterpret the trailing property bytes as leading payload
/// bytes. That bug lives in the decoder, not here; there's nothing this
/// crate can do to change what a downstream client's own parser does with
/// correctly-formed bytes.
fn enrich_with_subscription_ids(registry: &Registry, id: ConnectionId, packet: &mut Packet) {
    let Packet::Publish(publish) = packet else {
        return;
    };
    let Ok(topic) = std::str::from_utf8(&publish.topic) else {
        return; // not valid UTF-8; nothing sane to match against
    };

    let ids = registry.match_topic(id, topic);
    if ids.is_empty() {
        return;
    }

    publish
        .properties
        .get_or_insert_with(Default::default)
        .subscription_identifiers = ids;
}
