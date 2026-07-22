# mqtt-server

A high-performance MQTT v5 packet-transport TCP server library for Rust.
Unless you're sure that this is what you need and a regular MQTT broker
just doens't cut it for you, then you probably don't need this.

**This is not a broker.** It never makes topic-based routing decisions,
enforces ACLs, or stores retained messages. It owns exactly what a
protocol-correct MQTT v5 endpoint must do regardless of business logic —
accepting TCP connections, framing raw bytes into MQTT v5 packets,
completing the acknowledgement flows clients require, and tagging outbound
publishes with the right MQTT v5 Subscription Identifiers — and hands
everything else to whatever application logic is embedded in the same
process, via two channels.

## What this is (and isn't)

- **Is**: a TCP accept loop + MQTT v5 framing (via `rumqttc-v5-next`'s
  packet codec), multiplexed across many concurrent connections, exposed
  to an embedding application as a "tx pipe" (received events) and an "rx
  pipe" (packets to send).
- **Is**: automatic protocol acknowledgements — `CONNACK`, `PINGRESP`,
  `PUBACK` (QoS 1), `SUBACK`, `UNSUBACK` — since real MQTT v5 clients
  expect these and won't function without them.
- **Is**: automatic MQTT v5 Subscription Identifier enrichment — every
  connection's own `SUBSCRIBE` history is tracked, and outbound `PUBLISH`
  packets addressed to it are tagged with the matching subscription id(s).
- **Is not**: a broker. It never decides *who* receives a message — the
  embedding application always names an explicit connection when sending
  on the rx pipe. Fan-out/routing decisions are entirely the app's job.
- **Is not**: QoS 2 capable. `CONNACK` advertises `Maximum QoS = 1`; a
  client that sends a QoS 2 `PUBLISH` anyway is disconnected with reason
  `QoSNotSupported`, per spec.
- **Is not**: aware of retained messages. The `retain` flag on a `PUBLISH`
  simply passes through untouched — emulating retain-like behavior, if
  wanted, is entirely up to the tx-pipe consumer.

## Usage

```rust
use mqtt_server::{InboundEvent, MqttServerBuilder, OutboundMessage, Packet};

#[tokio::main]
async fn main() {
    let (server, inbound_rx, outbound_tx) = MqttServerBuilder::new("0.0.0.0:1883")
        .bind()
        .await
        .expect("failed to bind");

    println!("listening on {}", server.local_addr());

    while let Ok(event) = inbound_rx.recv_async().await {
        match event {
            InboundEvent::Connected { id, peer_addr, client_id } => {
                println!("{client_id} connected from {peer_addr} as {id}");
            }
            InboundEvent::Packet { id, packet } => {
                if let Packet::Publish(publish) = *packet {
                    // Business logic lives here: decide who (if anyone)
                    // should receive this, then address them explicitly.
                    let _ = outbound_tx
                        .send_async(OutboundMessage { id, packet: Packet::Publish(publish) })
                        .await;
                }
            }
            InboundEvent::Disconnected { id } => {
                println!("{id} disconnected");
            }
        }
    }
}
```

See `examples/basic_relay.rs` for a complete, runnable example (a simple
echo relay). Run it with:

```bash
cargo run --example basic_relay
```

`Packet` and every MQTT v5 packet/property type are re-exported from
`rumqttc-v5-next`, so callers don't need it as a direct dependency for
basic use.

## API

### `MqttServerBuilder`

- `new(addr)` — the address to bind, e.g. `"0.0.0.0:1883"`.
- `inbound_capacity(n)` / `outbound_capacity(n)` — bounded channel
  capacities for the tx/rx pipes (default 1024 each).
- `dispatch_workers(n)` — number of concurrent workers routing rx-pipe
  messages (default: number of available CPUs).
- `idle_timeout(Option<Duration>)` — close a connection that sends nothing
  at all for this long (default 90s; `None` disables idle reaping).
- `max_packet_size(Option<u32>)` — cap incoming packet size so one
  misbehaving client can't grow its read buffer unboundedly (default
  unbounded).
- `bind()` — binds the socket and returns
  `(MqttServer, flume::Receiver<InboundEvent>, flume::Sender<OutboundMessage>)`.

### `MqttServer`

- `local_addr()` — the bound socket address (useful when binding to port 0
  in tests).
- `shutdown()` — stops accepting new connections and stops the dispatch
  workers. Connections already established keep running independently
  until their client disconnects or their idle timeout elapses; this does
  not forcibly close them.

### `InboundEvent` (the tx pipe)

- `Connected { id, peer_addr, client_id }` — a client completed the
  `CONNECT`/`CONNACK` handshake.
- `Packet { id, packet }` — any packet other than `PINGREQ` (answered
  automatically) or a rejected QoS 2 `PUBLISH` (see `Disconnected`).
- `Disconnected { id }` — the connection ended: the client's own
  `DISCONNECT`, a rejected protocol violation, a decode error, or the idle
  timeout.

### `OutboundMessage` (the rx pipe)

`{ id: ConnectionId, packet: Packet }` — send a packet to one specific,
currently-connected client. If `id` doesn't name one (it just disconnected,
a normal race), the message is silently dropped.

## Protocol acknowledgement table

| Received packet | Automatic response | Surfaced on the tx pipe as |
|---|---|---|
| `Connect` | `ConnAck` (`max_qos: Some(1)`) | `Connected` |
| `PingReq` | `PingResp` | *(nothing)* |
| `Publish` (QoS 0) | *(none)* | `Packet` |
| `Publish` (QoS 1) | `PubAck`, sent only after the event is durably handed to the tx pipe | `Packet` |
| `Publish` (QoS 2) | `Disconnect` (`QoSNotSupported`), connection closed | `Disconnected` (no `Packet`) |
| `Subscribe` | Records `filter -> subscription id`, then `SubAck` | `Packet` |
| `Unsubscribe` | Removes the filter mapping, then `UnsubAck` | `Packet` |
| everything else (`Disconnect`, `Auth`, `PubAck`/`PubRec`/`PubComp` acking an app-initiated publish) | *(none)* | `Packet` |

None of this is topic-based routing: the server never inspects a topic
string, a payload, or the `retain` flag to decide anything.

## Subscription-identifier enrichment

Per MQTT v5, a `SUBSCRIBE` packet may carry a single numeric Subscription
Identifier that applies to every filter in that packet. When a matching
`PUBLISH` is later sent to that client, it should be tagged with the
identifier(s) of every one of that client's own subscriptions that match.

Each connection keeps its own topic-filter trie (`+`/`#` wildcards
supported), updated on `SUBSCRIBE`/`UNSUBSCRIBE`. Immediately before
routing an `OutboundMessage` carrying a `Publish` to its target connection,
a dispatch worker matches the publish's topic against that connection's
trie — an O(topic depth) walk, independent of how many subscriptions the
client has — and sets `PublishProperties.subscription_identifiers`
accordingly. A publish with no match is still delivered exactly as
addressed; enrichment only ever adds metadata, never gates delivery.

> **Known upstream limitation**: `rumqttc-v5-next` (confirmed through
> 0.34.0-alpha) — and independently, `rumqttd` 0.20.0 — has a decoder bug
> that mis-tracks its cursor for the `SubscriptionIdentifier` property,
> causing it to stop parsing properties one entry early whenever a
> `PUBLISH` carries **three or more** subscription identifiers (verified in
> isolation; this crate's own encoding was manually checked and is
> spec-correct). Any consumer decoding with that crate silently loses an
> id and misreads the trailing property bytes as leading payload bytes.
> This crate's own `SubscriptionTrie` is unit-tested independently of any
> wire encoding and handles arbitrarily many overlapping filters correctly
> — the limitation is in downstream decoders, not here. See
> `src/dispatch.rs` for details.

## Scaling to many connections

- **One task per connection**, not two: each connection's `Framed` is both
  a `Stream` and a `Sink`, so a single task can `select!` between reading
  and writing rather than needing a separate read/write task pair.
- **Sharded, lock-free connection registry** (`dashmap`): connect/disconnect
  churn and outbound routing across different connections don't serialize
  against each other behind one global lock.
- **Multi-worker outbound dispatch** via an MPMC channel (`flume`): routing
  rx-pipe messages to connections is spread across `dispatch_workers`
  concurrent workers instead of funneling through one task, so it scales
  with available CPU cores.
- **QoS-aware tx-pipe backpressure**: a full tx pipe blocks (applying real
  backpressure to that one client, via `PUBACK` being withheld) for QoS 1
  publishes and low-volume control events, but drops QoS 0 publishes
  rather than let a slow consumer stall the firehose — matching the
  delivery guarantee each QoS level actually promises.

For tens of thousands of concurrent connections, raise the process's
`ulimit -n` — tokio's reactor is epoll-based and scales natively to that fd
count once the limit allows it.

## License

MIT
