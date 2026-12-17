//! Composed handler that dispatches wire messages to sub-handlers. Keyhive
//! frames go to the built-in keyhive protocol when one is configured and to
//! a registered JS handler otherwise.

use alloc::{
    boxed::Box,
    format,
    rc::Rc,
    string::{String, ToString},
    sync::Arc,
};

use async_lock::Mutex;
use future_form::Local;
use futures::future::LocalBoxFuture;
use js_sys::Uint8Array;
use sedimentree_core::id::SedimentreeId;
use subduction_core::{
    authenticated::Authenticated,
    connection::message::SyncMessage,
    handler::{Handler, sync::SyncHandler},
    peer::id::PeerId,
    remote_heads::{RemoteHeads, RemoteHeadsNotifier},
    spawn::Spawn,
    subduction::error::{IoError, ListenError},
    transport::message::MessageTransport,
};
use subduction_ephemeral::handler::EphemeralHandler;
use subduction_keyhive::KeyhiveMessage;
use wasm_bindgen::prelude::*;

use crate::{
    clock::JsClock,
    keyhive::KeyhiveSync,
    policy::ephemeral::JsEphemeralPolicy,
    remote_heads::JsRemoteHeadsObserver,
    runtime::ManagedTransport,
    subduction::{JsDepthMetric, WasmEffects, WasmSpawn},
    wire::WireMessage,
};
use sedimentree_wasm::storage::JsStorage;

// ── JS FrameHandler interface ────────────────────────────────────────

#[wasm_bindgen(typescript_custom_section)]
const TS_FRAME_HANDLER: &str = r#"
/**
 * Handler for keyhive (SUK) protocol frames.
 *
 * Register via `Subduction.registerFrameHandler()`. The two methods
 * mirror the Rust `Handler` trait's `handle` / `on_peer_disconnect`. A
 * Subduction constructed with a `keyhive` option handles keyhive frames
 * itself and does not call this handler.
 */
export interface FrameHandler {
    /** Called with each inbound keyhive frame's payload, an encoded `SignedMessage` without its `SUK\x01` envelope. */
    onMessage(payload: Uint8Array, peerId: PeerId): void;
    /** Called once when a peer's last connection is gone, including during shutdown. */
    onPeerDisconnect(peerId: PeerId): void;
}
"#;

#[wasm_bindgen]
extern "C" {
    /// A JS object implementing the `FrameHandler` interface.
    #[wasm_bindgen(js_name = FrameHandler, typescript_type = "FrameHandler")]
    pub type JsFrameHandler;

    #[wasm_bindgen(method, catch, js_name = onMessage)]
    fn js_on_message(
        this: &JsFrameHandler,
        payload: Uint8Array,
        peer_id: String,
    ) -> Result<(), JsValue>;

    #[wasm_bindgen(method, catch, js_name = onPeerDisconnect)]
    fn js_on_peer_disconnect(this: &JsFrameHandler, peer_id: String) -> Result<(), JsValue>;
}

impl core::fmt::Debug for JsFrameHandler {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("JsFrameHandler").finish()
    }
}

impl Clone for JsFrameHandler {
    fn clone(&self) -> Self {
        JsCast::unchecked_into(JsValue::from(self).clone())
    }
}

// ── WasmKeyhiveHandler ───────────────────────────────────────────────

type WasmConn = MessageTransport<ManagedTransport>;

#[derive(Debug, thiserror::Error)]
#[error("keyhive frame handler error: {0}")]
pub(crate) struct WasmKeyhiveHandlerError(String);

/// Keyhive frame handler. It passes decoded SUK payloads to the built-in
/// keyhive protocol if there is one and to a registered JS
/// [`FrameHandler`](JsFrameHandler) otherwise.
pub(crate) struct WasmKeyhiveHandler {
    handler: Arc<Mutex<Option<JsFrameHandler>>>,
    builtin: Option<Rc<KeyhiveSync>>,
}

impl core::fmt::Debug for WasmKeyhiveHandler {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("WasmKeyhiveHandler").finish_non_exhaustive()
    }
}

impl WasmKeyhiveHandler {
    pub(crate) fn new(
        handler: Arc<Mutex<Option<JsFrameHandler>>>,
        builtin: Option<Rc<KeyhiveSync>>,
    ) -> Self {
        Self { handler, builtin }
    }
}

impl Handler<Local, WasmConn> for WasmKeyhiveHandler {
    type Message = KeyhiveMessage;
    type HandlerError = WasmKeyhiveHandlerError;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<WasmConn, Local>,
        message: KeyhiveMessage,
    ) -> LocalBoxFuture<'a, Result<(), Self::HandlerError>> {
        Box::pin(async move {
            if let Some(builtin) = &self.builtin {
                return builtin
                    .handle_frame(conn, message)
                    .await
                    .map_err(|e| WasmKeyhiveHandlerError(e.to_string()));
            }
            let guard = self.handler.lock().await;
            if let Some(ref handler) = *guard {
                let payload = Uint8Array::from(message.payload());
                let peer_id = sedimentree_wasm::pojo::hex(conn.peer_id().as_bytes());
                handler
                    .js_on_message(payload, peer_id)
                    .map_err(|e| WasmKeyhiveHandlerError(format!("{e:?}")))?;
            }
            Ok(())
        })
    }

    fn on_peer_connect(&self, _peer: PeerId) -> LocalBoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn on_peer_disconnect(&self, peer: PeerId) -> LocalBoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(builtin) = &self.builtin {
                builtin.remove_peer(peer).await;
                return;
            }
            let guard = self.handler.lock().await;
            if let Some(ref handler) = *guard {
                let peer_id = sedimentree_wasm::pojo::hex(peer.as_bytes());
                if let Err(e) = handler.js_on_peer_disconnect(peer_id) {
                    tracing::error!("keyhive frame handler onPeerDisconnect error: {:?}", e);
                }
            }
        })
    }
}

// ── WasmComposedHandler ──────────────────────────────────────────────

type WasmSyncHandler =
    SyncHandler<Local, WasmEffects, WasmConn, JsDepthMetric, JsRemoteHeadsObserver>;

type WasmEphemeralHandler =
    EphemeralHandler<Local, WasmConn, JsEphemeralPolicy, JsClock, WasmSpawn>;

pub(crate) type WasmListenError = ListenError<Local, JsStorage, WasmConn, WireMessage>;

pub(crate) struct WasmComposedHandler {
    sync: WasmSyncHandler,
    ephemeral: WasmEphemeralHandler,
    keyhive: WasmKeyhiveHandler,
    spawner: WasmSpawn,
}

impl core::fmt::Debug for WasmComposedHandler {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("WasmComposedHandler")
            .finish_non_exhaustive()
    }
}

impl WasmComposedHandler {
    pub(crate) fn new(
        sync: WasmSyncHandler,
        ephemeral: WasmEphemeralHandler,
        keyhive: WasmKeyhiveHandler,
        spawner: WasmSpawn,
    ) -> Self {
        Self {
            sync,
            ephemeral,
            keyhive,
            spawner,
        }
    }
}

impl RemoteHeadsNotifier<Local> for WasmComposedHandler {
    fn notify_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> LocalBoxFuture<'_, ()> {
        self.sync.notify_remote_heads(id, peer, heads)
    }
}

impl Handler<Local, WasmConn> for WasmComposedHandler {
    type Message = WireMessage;
    type HandlerError = WasmListenError;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<WasmConn, Local>,
        message: WireMessage,
    ) -> LocalBoxFuture<'a, Result<(), Self::HandlerError>> {
        Box::pin(async move {
            match message {
                WireMessage::Sync(sync_msg) => {
                    Handler::<Local, WasmConn>::handle(&self.sync, conn, *sync_msg)
                        .await
                        .map_err(convert_sync_listen_error)
                }
                WireMessage::Ephemeral(eph_msg) => {
                    if let Err(e) =
                        Handler::<Local, WasmConn>::handle(&self.ephemeral, conn, eph_msg).await
                    {
                        tracing::error!(error = %e, "ephemeral handler error (non-fatal)");
                    }
                    Ok(())
                }
                WireMessage::Keyhive(msg) => {
                    if let Err(e) =
                        Handler::<Local, WasmConn>::handle(&self.keyhive, conn, msg).await
                    {
                        tracing::error!(error = %e, "keyhive handler error (non-fatal)");
                    }
                    Ok(())
                }
            }
        })
    }

    fn on_peer_connect(&self, peer: PeerId) -> LocalBoxFuture<'_, ()> {
        Box::pin(async move {
            Handler::<Local, WasmConn>::on_peer_connect(&self.sync, peer).await;
            Handler::<Local, WasmConn>::on_peer_connect(&self.ephemeral, peer).await;
            Handler::<Local, WasmConn>::on_peer_connect(&self.keyhive, peer).await;
        })
    }

    fn on_connection_ready<'a>(
        &'a self,
        conn: &'a Authenticated<WasmConn, Local>,
    ) -> Option<LocalBoxFuture<'a, ()>> {
        let peer = conn.peer_id();
        Some(Box::pin(async move {
            let ephemeral = self.ephemeral.clone();
            self.spawner.spawn(Box::pin(
                async move { ephemeral.subscribe_peer(peer).await },
            ));
            if let Some(keyhive) = &self.keyhive.builtin
                && let Err(error) = keyhive.add_peer(peer).await
            {
                tracing::warn!(%peer, %error, "keyhive could not register the peer");
            }
        }))
    }

    fn on_peer_disconnect(&self, peer: PeerId) -> LocalBoxFuture<'_, ()> {
        Box::pin(async move {
            Handler::<Local, WasmConn>::on_peer_disconnect(&self.sync, peer).await;
            Handler::<Local, WasmConn>::on_peer_disconnect(&self.ephemeral, peer).await;
            Handler::<Local, WasmConn>::on_peer_disconnect(&self.keyhive, peer).await;
        })
    }
}

fn convert_sync_listen_error(
    err: ListenError<Local, JsStorage, WasmConn, SyncMessage>,
) -> WasmListenError {
    match err {
        ListenError::IoError(io_err) => ListenError::IoError(match io_err {
            IoError::Storage(e) => IoError::Storage(e),
            IoError::StorageInterrupted => IoError::StorageInterrupted,
            IoError::Load(error) => IoError::Load(error),
            IoError::ConnSend(e) => IoError::ConnSend(e),
            IoError::ConnRecv(e) => IoError::ConnRecv(e),
            IoError::ConnCall(e) => IoError::ConnCall(e),
            IoError::BlobMismatch(e) => IoError::BlobMismatch(e),
        }),
        ListenError::TrySendError => ListenError::TrySendError,
    }
}
