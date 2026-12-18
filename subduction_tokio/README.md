# subduction_tokio

A wrapper around `subduction_core` which uses `tokio` as a runtime and provides
convenient APIs for handling reconnection.

## Quick start

Enable `websocket` for the bundled outbound connector (Rustls). The default
feature set does not depend on WebSockets.

```rust,ignore
// The write vocabulary comes from `subduction_core`, which Tokio users also depend on.
use subduction_core::subduction::batch::{AddOptions, Batch};
use subduction_tokio::{ExpectedPeer, ReconnectPolicy, Node};
use subduction_tokio::websocket::WebSocketConnector;

let node = Node::builder()
    .storage(storage)
    .policy(policy)
    .signer(signer)
    .start()?;
let handle = node.handle();

let connection = handle
    .connect(WebSocketConnector::new(url), ExpectedPeer::Known(server_id))
    .reconnect(ReconnectPolicy::exponential_backoff())
    .await?;

handle
    .add(tree_id, Batch::new(commits, fragments), AddOptions::default())
    .await?;
let result = handle
    .sync_with_peer(server_id, tree_id, true, subduction_tokio::CallTimeout::Default)
    .await?;

connection.close().await?;
let report = node.close().await;
// Inspect forced, unfinished_tasks, and failure; shutdown isn't always graceful.
```
