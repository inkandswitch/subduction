# Managed outbound dialers

A **dial** represents the node's intent to connect to an endpoint. It exists before a socket opens and survives loss of the socket when retries are enabled. A **link** is one authenticated registration to a peer. A new attempt opens a new transport; it does not reconnect a link in place. Dials use the same handshake and wire protocol as one-shot connections.

## Requirements

- **The node owns the connection.** A transport-specific dialer opens one wire per attempt. The node authenticates it, registers it, and owns retries and cancellation. Dropping the caller's handle does not stop this work.
- **Pending work is visible even without a link.** For example, after a laptop wakes, the old socket may be gone and the next attempt may be waiting for Wi-Fi. Counting only live links or in-flight opens misses the time spent in backoff.
- **The wait is bounded independently of retries.** A caller can give a dial time to connect at startup or recover after loss without waiting indefinitely for an offline peer. Expiring that budget does not cancel the dial.

## Starting a dial

[`Subduction::dial`](../subduction_core/src/subduction.rs) takes a dialer, an audience (a known peer or a service to discover), and options for that logical connection:

```rust
let retry = BackoffPolicy::new(
    Duration::from_millis(250), // initial delay
    Duration::from_secs(30),    // maximum delay
    Duration::from_secs(5),     // healthy after
)?;
let handle = node.dial(dialer, audience, DialOptions {
    retry: Some(retry),
    attempt_timeout: Duration::from_secs(5),
    settle_after: Some(Duration::from_secs(15)),
})?;
```

`BackoffPolicy::new` rejects a zero initial delay and a maximum below the initial delay, naming the field in `InvalidBackoff`. `dial` rejects a zero `attempt_timeout` with `DialError::ZeroAttemptTimeout`.

[`Dialer::connect`](../subduction_core/src/subduction/dial.rs) returns a future for one fresh byte transport or an open error. The wire type matches the node's `MessageTransport`. Two wires must be equal only if they are the same connection: the link registry deduplicates by equality, and a dial whose dialer returns an already registered wire stops before the handshake. A dialer that detects reuse itself, as the Wasm binding does, reports it through `Dialer::is_retryable`, which also lets any dialer mark an open error that another attempt cannot fix. Callers with an already-authenticated connection use `add_connection` instead. Unlike [Tokio's `Connector`](../subduction_tokio/src/connector.rs), the core dialer does not perform the handshake.

`dial` validates the options, admits the dial, and records any startup window **before returning**. Its return value means the node has scheduled the supervisor, not that the peer is connected. Invalid options or a closed node leave no pending work. `Local` and `Sendable` nodes use the same lifecycle with their own spawners and [clocks](../subduction_core/src/clock.rs).

## Attempts and links

The supervisor runs one attempt at a time. `attempt_timeout` covers opening the wire, authenticating the peer, and handing the registered link to the connection manager. Onboarding (`Handler::on_connection_ready`) runs after the dial is confirmed `Connected` and outside that timeout, so a slow peer cannot roll back a healthy link; losing or closing the link cancels it. Discovery pins the first successfully registered identity for all later attempts, so a different key behind the same service is an identity mismatch.

Each registration gets a fresh `LinkId`, reader, and request multiplexer in the [link registry](../subduction_core/src/subduction/links.rs). Registration order determines route preference. Responses and loss notifications carry the link ID, so a late reader cannot deliver a response to a replacement link or tear it down. Inbound and one-shot links use the same registry but have no dial to retry them.

With no `retry` policy the node makes one attempt. With a policy, these lead to exponential backoff with jitter and a cap:

- open errors, unless `Dialer::is_retryable` says otherwise;
- transport loss and attempt timeouts;
- a responder that rejects the challenge for clock drift or a replayed nonce, since a later attempt carries a new timestamp and nonce;
- the node's connection policy refusing the peer, since the policy may admit it later (for example once membership syncs).

An identity mismatch, an invalid audience or signature, and a protocol violation are terminal (`AuthenticateError::is_transient`). `handle.retry_now()` ends a current backoff early; it neither interrupts an active attempt nor renews the window.

## Startup and recovery windows

`settle_after` bounds how long **this dial** counts as pending in a startup or recovery window. `None` means it never counts, regardless of its retry policy. The [window](../subduction_core/src/subduction/startup.rs) holds a guard against a monotonic deadline:

- **Startup:** Admission acquires the guard synchronously, before the supervisor's first poll. It stays held across retryable failures and backoff while the window is open.
- **Connection:** After reader handoff, the node confirms that the same link is still registered, marks the dial `Connected`, and releases the guard under the registry lock.
- **Loss:** On unexpected loss of a confirmed link with retries enabled, the node arms recovery under that same lock. An observer cannot see the removal before the recovery window is accounted for. An explicit disconnect does not start recovery.
- **Flapping:** A replacement that drops before `BackoffPolicy::healthy_after` reuses the original recovery deadline. A link that lasts at least that long resets backoff and gives the next loss a fresh budget. The window is therefore bounded only against links shorter than `healthy_after`: a peer whose links each outlast it can renew the window indefinitely, and a zero `healthy_after` counts every link.
- **Expiry:** The supervisor polls the deadline independently of attempts and cleanup. On expiry it releases the guard without changing the retry schedule. Cancellation and terminal failure also release the guard.

`pending_dial_windows()` counts held guards, not connected peers or documents. `handle.status()` reports the dial's state, current or last peer, last failure, and `blocks_lookup_settlement`; `changed(revision)` waits for an update. A dial can be in `Backoff` with that flag **false**. An opted-in document lookup reports `Searching` while work remains. It can report `Settled` only after the local scan, the current link rounds, and all pending windows finish. Changes to either link membership or pending windows invalidate queued lookup markers before delivery; settlement is not proof of absence. Ordinary watches follow registered links; neither an inbound listener nor waiting to discover an endpoint creates a dial window.

## After a redial

A replacement link starts a new session. Nothing from the old link carries over, so state that depends on the link is rebuilt or must be renewed:

- **Subscriptions:** when a peer's last link goes, the node clears that peer's subscriptions in both directions, and does so again before committing the first link of a new session. Nothing replays them on the replacement.
- **Watches:** each open `load_and_watch` stream runs one sync round per registered link, with `subscribe` set. A replacement link gets a fresh round that re-subscribes the watched sedimentree, so a watch recovers without help from the caller.
- **Explicit subscriptions:** a subscription made with `sync_with_peer(…, subscribe: true)` is gone once its link is replaced. Call it again when the dial is `Connected` again.
- **Relayed subscriptions:** a relay subscribes upstream on behalf of its clients. If the relay's upstream link is replaced, those subscriptions return only when a client subscribes again; a client's watch does not, because its own link to the relay did not change.
- **Handler state:** handlers onboard every registration through `Handler::on_connection_ready`. In Wasm this subscribes the node's ephemeral topics and registers the peer with Keyhive.

## Cancellation and shutdown

`handle.close().await` stops the dial and waits for the cleanup it owns. Dropping a pending open cancels its future; the opener is responsible for resources it has not handed over. Once the node owns the transport, it disconnects it on failure or cancellation. A registered attempt rolls back only its own link ID. The supervisor waits for disconnects it owns before retrying; the attempt timeout does not cut that cleanup short.

An explicit disconnect closes the dial that owns the link. `disconnect_from_peer` closes every dial whose target, current, or last peer is that identity, even in backoff; it leaves alone a discovery dial that has not yet registered a peer. To move a discovery dial to another replica, close it and dial again. Node shutdown seals admission and stops all dials. The listener waits for admitted supervisors to finish during shutdown. The [lifecycle tests](../subduction_core/src/subduction/dial/tests.rs) exercise startup, loss, flapping, expiry, and shutdown with a scripted opener and a paused clock.

## Wasm binding

In [JavaScript](../subduction_wasm/README.md#managed-outbound-connections), `node.dial(dialer, options)` returns a handle synchronously. The application supplies `connect(signal: AbortSignal): Promise<Transport>`. That promise represents one open, not a successful handshake or a sequence of retries.

```ts
// openTransport is the application's wire opener.
const handle = node.dial({ connect: signal => openTransport(url, signal) }, {
  audience: { serviceName: new URL(url).host },
  retry: {}, // default backoff; omitting retry means one attempt
  attemptTimeoutMilliseconds: 5_000,
  settleAfterMilliseconds: 15_000,
})
```

The [binding](../subduction_wasm/src/dial.rs) aborts the signal if the pending open is cancelled or times out. If the promise still resolves with a transport after cancellation, the binding disconnects it instead of registering it. A transport the node already holds closes the dial. Callers with an already-open wire use `connectTransport()` or `acceptTransport()`.

The node registers an `onDisconnect` listener on every transport it adopts and treats a call as loss of the link, so a transport whose pending `recvBytes()` never settles after the wire dies still triggers a redial. `onDisconnect` adds a listener: the built-in transports keep every listener, call each once, and call one added after the loss right away.

`handle.status` exposes the current snapshot. `handle.subscribe(listener)` delivers it immediately and returns an unsubscribe function. After window expiry, for example, `state` can be `"backoff"` while `blocksLookupSettlement` is `false`. `retryNow()` shortens that backoff without reopening the window; `close()` returns a promise for dial cleanup. The [browser test](../subduction_wasm/e2e/dialer.spec.ts) verifies that after socket loss a nudge establishes a fresh authenticated link on the same dial.
