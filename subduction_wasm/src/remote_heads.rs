//! Wasm [`RemoteHeadsObserver`] that forwards notifications to a JS callback.

use crate::stored::events::{Event, Events};
use sedimentree_core::id::SedimentreeId;
use sedimentree_wasm::pojo::hex;
use subduction_core::{
    peer::id::PeerId,
    remote_heads::{RemoteHeads, RemoteHeadsObserver},
};
use wasm_bindgen::JsValue;

/// A [`RemoteHeadsObserver`] that optionally calls a JavaScript function.
///
/// When a callback is set, it is invoked with `(sedimentreeId, peerId, heads)`
/// where all identifiers (including the commit IDs in `heads`) are canonical hex strings.
#[derive(Clone, Default)]
pub struct JsRemoteHeadsObserver {
    callback: Option<js_sys::Function>,
    events: Events,
}

impl JsRemoteHeadsObserver {
    pub(crate) fn for_watches(callback: Option<js_sys::Function>, events: Events) -> Self {
        Self { callback, events }
    }
}

impl core::fmt::Debug for JsRemoteHeadsObserver {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("JsRemoteHeadsObserver")
            .field("has_callback", &self.callback.is_some())
            .finish_non_exhaustive()
    }
}

impl RemoteHeadsObserver for JsRemoteHeadsObserver {
    fn on_remote_heads(&self, id: SedimentreeId, peer: PeerId, heads: RemoteHeads) {
        self.events
            .emit(id, || Event::Heads(peer, heads.heads.clone()));
        let Some(ref callback) = self.callback else {
            return;
        };
        let js_id = hex(id.as_bytes());
        let js_peer = hex(peer.as_bytes());
        let js_heads = heads
            .heads
            .into_iter()
            .map(|d| JsValue::from(hex(d.as_bytes())))
            .collect::<js_sys::Array>();

        if let Err(e) = callback.call3(
            &JsValue::NULL,
            &JsValue::from(js_id),
            &JsValue::from(js_peer),
            &js_heads,
        ) {
            tracing::warn!("remote heads callback error: {e:?}");
        }
    }
}
