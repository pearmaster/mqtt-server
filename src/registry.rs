//! Connection id allocation and the routing table that maps a `ConnectionId`
//! to the means of sending it packets and enriching outbound publishes
//! against its subscriptions.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use dashmap::DashMap;
use rumqttc::Packet;

use crate::subscriptions::SubscriptionTrie;
use crate::ConnectionId;

struct ConnectionHandle {
    outbound: flume::Sender<Packet>,
    subs: RwLock<SubscriptionTrie>,
}

/// Sharded (via `DashMap`) so that connect/disconnect churn and outbound
/// routing across many different connections don't serialize against each
/// other behind one global lock.
#[derive(Clone)]
pub(crate) struct Registry {
    next_id: Arc<AtomicU64>,
    connections: Arc<DashMap<ConnectionId, ConnectionHandle>>,
}

impl Registry {
    pub(crate) fn new() -> Self {
        Self {
            next_id: Arc::new(AtomicU64::new(1)),
            connections: Arc::new(DashMap::new()),
        }
    }

    pub(crate) fn alloc_id(&self) -> ConnectionId {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn register(&self, id: ConnectionId, outbound: flume::Sender<Packet>) {
        self.connections.insert(
            id,
            ConnectionHandle {
                outbound,
                subs: RwLock::new(SubscriptionTrie::new()),
            },
        );
    }

    pub(crate) fn deregister(&self, id: ConnectionId) {
        self.connections.remove(&id);
    }

    /// Records `filter -> subscription_id` from a `SUBSCRIBE` packet for
    /// later use when enriching outbound publishes. A no-op if the
    /// connection is already gone.
    pub(crate) fn record_subscribe(&self, id: ConnectionId, filter: &str, subscription_id: Option<usize>) {
        if let Some(handle) = self.connections.get(&id) {
            handle
                .subs
                .write()
                .expect("subscription trie lock poisoned")
                .insert(filter, subscription_id);
        }
    }

    /// Removes a previously recorded filter mapping from an `UNSUBSCRIBE`
    /// packet. A no-op if the connection is already gone.
    pub(crate) fn record_unsubscribe(&self, id: ConnectionId, filter: &str) {
        if let Some(handle) = self.connections.get(&id) {
            handle
                .subs
                .write()
                .expect("subscription trie lock poisoned")
                .remove(filter);
        }
    }

    /// Subscription ids belonging to `id` whose filter matches `topic`.
    /// Empty (not an error) if the connection is gone or nothing matches.
    pub(crate) fn match_topic(&self, id: ConnectionId, topic: &str) -> Vec<usize> {
        self.connections
            .get(&id)
            .map(|handle| {
                handle
                    .subs
                    .read()
                    .expect("subscription trie lock poisoned")
                    .match_topic(topic)
            })
            .unwrap_or_default()
    }

    /// A clone of the connection's outbound sender, for forwarding a routed
    /// packet to it. `None` if the connection is gone.
    pub(crate) fn sender(&self, id: ConnectionId) -> Option<flume::Sender<Packet>> {
        self.connections.get(&id).map(|handle| handle.outbound.clone())
    }
}
