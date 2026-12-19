//! Remote heads for JavaScript: the `onRemoteHeads` callback and the
//! `remoteHeads()` async iterator, both fed by the core's
//! [`RemoteHeadsStream`].

use alloc::{boxed::Box, rc::Rc};
use core::cell::Cell;

use async_lock::Mutex;
use future_form::Local;
use futures::{
    StreamExt,
    future::{AbortHandle, LocalBoxFuture},
    stream::{AbortRegistration, Abortable},
};
use js_sys::{Object, Promise, Reflect};
use sedimentree_core::id::SedimentreeId;
use sedimentree_wasm::pojo::hex;
use subduction_core::{
    peer::id::PeerId,
    remote_heads::{RemoteHeads, RemoteHeadsEvent, RemoteHeadsObserver, RemoteHeadsStream},
};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

#[wasm_bindgen(typescript_custom_section)]
const TYPES: &str = r#"
export interface RemoteHeadsEvent {
    id: SedimentreeId;
    peer: PeerId;
    /** Sorted and deduplicated. */
    heads: CommitId[];
}

export interface RemoteHeadsOptions {
    /** Stop iterating. Pending reads reject with signal.reason. */
    signal?: AbortSignal;
}

/**
 * Changes to remote peers' heads, from now on. Ends after `close()`, a `break`,
 * or when the node closes; on node close, reports still pending are yielded
 * first.
 */
export interface RemoteHeadsUpdates extends AsyncIterableIterator<RemoteHeadsEvent> {
    /** Stop iterating and unsubscribe. */
    close(): void;
}
"#;

/// A [`RemoteHeadsObserver`] that calls a JavaScript function, awaiting the
/// Promise it returns, if any.
///
/// The callback receives `(sedimentreeId, peerId, heads)` as canonical hex
/// strings. A throw or rejection is logged and does not stop later calls.
#[derive(Clone)]
pub struct JsRemoteHeadsObserver {
    callback: js_sys::Function,
}

impl JsRemoteHeadsObserver {
    /// Wrap a JS callback.
    #[must_use]
    pub const fn new(callback: js_sys::Function) -> Self {
        Self { callback }
    }
}

impl core::fmt::Debug for JsRemoteHeadsObserver {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("JsRemoteHeadsObserver")
            .finish_non_exhaustive()
    }
}

impl RemoteHeadsObserver<Local> for JsRemoteHeadsObserver {
    fn on_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> LocalBoxFuture<'_, ()> {
        let js_heads = heads
            .heads
            .iter()
            .map(|d| JsValue::from(hex(d.as_bytes())))
            .collect::<js_sys::Array>();
        let returned = self.callback.call3(
            &JsValue::NULL,
            &JsValue::from(hex(id.as_bytes())),
            &JsValue::from(hex(peer.as_bytes())),
            &js_heads,
        );

        Box::pin(async move {
            match returned {
                Ok(value) => {
                    // `Promise.resolve` also adopts thenables (other realms,
                    // promise libraries), so those are awaited too; a plain
                    // value resolves at once.
                    if let Err(e) = JsFuture::from(Promise::resolve(&value)).await {
                        tracing::warn!("onRemoteHeads rejected: {e:?}");
                    }
                }
                Err(e) => tracing::warn!("onRemoteHeads threw: {e:?}"),
            }
        })
    }
}

pub(crate) fn wrap(
    stream: RemoteHeadsStream,
    signal: JsValue,
) -> Result<JsRemoteHeadsUpdates, JsValue> {
    let (abort, registration) = AbortHandle::new_pair();
    crate::stored::heads_iterator(
        RemoteHeadsDriver {
            stream: Rc::new(Mutex::new(Abortable::new(stream, registration))),
            abort,
            closed: Rc::new(Cell::new(false)),
        },
        signal,
    )
}

#[wasm_bindgen]
extern "C" {
    /// An async iterator of changes to remote peers' heads.
    #[wasm_bindgen(typescript_type = "RemoteHeadsUpdates")]
    pub type JsRemoteHeadsUpdates;

    /// Options for `remoteHeads`.
    #[wasm_bindgen(typescript_type = "RemoteHeadsOptions")]
    pub type JsRemoteHeadsOptions;
}

/// Implementation detail of `remoteHeads`. Use the returned iterator's
/// `close()` or `for await` cancellation rather than this driver.
#[wasm_bindgen(private, skip_typescript)]
pub struct RemoteHeadsDriver {
    stream: Rc<Mutex<Abortable<RemoteHeadsStream>>>,
    abort: AbortHandle,
    closed: Rc<Cell<bool>>,
}

impl core::fmt::Debug for RemoteHeadsDriver {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("RemoteHeadsDriver")
            .field("closed", &self.closed.get())
            .finish_non_exhaustive()
    }
}

#[wasm_bindgen]
impl RemoteHeadsDriver {
    /// Serialize concurrent reads without retaining an exported-object borrow.
    ///
    /// Not run through the node's runtime, which would abort the read when
    /// the node closes: closing ends the core stream after the reports still
    /// pending, so a read gets those, then `done`.
    pub fn next(&self) -> Promise {
        let stream = self.stream.clone();
        let closed = self.closed.clone();
        wasm_bindgen_futures::future_to_promise(async move {
            if closed.get() {
                return iterator_result(None);
            }

            let mut stream = stream.lock().await;
            let next = stream.next().await;
            if closed.get() {
                unsubscribe(&mut stream);
                return iterator_result(None);
            }

            iterator_result(next)
        })
    }

    /// Stop iterating and unsubscribe, including a read waiting for data.
    pub fn close(&self) {
        self.closed.set(true);
        self.abort.abort();
        if let Some(mut stream) = self.stream.try_lock() {
            unsubscribe(&mut stream);
        }
        // A pending read releases the lock after the abort wakes it, and
        // unsubscribes before returning done.
    }
}

impl Drop for RemoteHeadsDriver {
    fn drop(&mut self) {
        self.close();
    }
}

/// Drop the core stream (its queue unsubscribes) behind an ended one.
fn unsubscribe(stream: &mut Abortable<RemoteHeadsStream>) {
    let (_, registration): (AbortHandle, AbortRegistration) = AbortHandle::new_pair();
    *stream = Abortable::new(RemoteHeadsStream::ended(), registration);
}

fn set(object: &Object, key: &str, value: &JsValue) -> Result<(), JsValue> {
    Reflect::set(object, &key.into(), value).map(|_| ())
}

fn iterator_result(event: Option<RemoteHeadsEvent>) -> Result<JsValue, JsValue> {
    let result = Object::new();
    set(&result, "done", &JsValue::from_bool(event.is_none()))?;
    if let Some(RemoteHeadsEvent { id, peer, heads }) = event {
        let value = Object::new();
        set(&value, "id", &hex(id.as_bytes()).into())?;
        set(&value, "peer", &hex(peer.as_bytes()).into())?;
        let heads = heads
            .heads
            .iter()
            .map(|d| JsValue::from(hex(d.as_bytes())))
            .collect::<js_sys::Array>();
        set(&value, "heads", &heads)?;
        set(&result, "value", &value)?;
    }
    Ok(result.into())
}
