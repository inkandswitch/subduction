//! JavaScript async iteration over the core coordinator; no exported Rust borrow
//! survives a Promise wait. The core stream owns loading and recovery; this
//! adapter handles JS iteration, cancellation, and node lifecycle checks.

use crate::runtime::Runtime;
use alloc::{rc::Rc, string::ToString};
use async_lock::Mutex;
use core::cell::Cell;
use futures::{StreamExt, future::AbortHandle};
use js_sys::{Object, Promise, Reflect, Uint8Array};
use sedimentree_wasm::pojo;
use subduction_core::watch::{LoadError, PeerSyncState, StoredItem, WatchEvent, WatchStream};
use wasm_bindgen::prelude::*;

#[wasm_bindgen(typescript_custom_section)]
const TYPES: &str = r#"
/** Document-sync progress, not continuous replica equality. No built-in peer deadline. */
export type PeerSyncState =
    | { state: "syncing" }
    /** Accepted local processing completed, possibly with no data (the peer may
     * not have the document). Later data may still arrive. */
    | { state: "synced" }
    /** The peer doesn't authorize this node to fetch the document. */
    | { state: "unauthorized" }
    | { state: "unavailable" }
    | { state: "excluded" };

export interface PeerState {
    peerId: PeerId;
    status: PeerSyncState;
}

export type WatchEvent =
    | { type: "commit"; metadata: CommitMetadata; blob: Uint8Array }
    | { type: "fragment"; metadata: FragmentMetadata; blob: Uint8Array }
    | { type: "storageChecked" }
    /** Complete replacement, sorted by peer ID; initially emitted even with no peers.
     * Accepted data and required recovery precede a peer becoming synced.
     * Covers direct rounds, not upstream forwarding or global document absence. */
    | { type: "peerStates"; peers: PeerState[] }
    | { type: "rescanRequired" };

export interface LoadAndWatchOptions {
    /** Cancel observation and outstanding sync attempts. Pending reads reject with signal.reason. */
    signal?: AbortSignal;
}

/**
 * Async iterator over watch events, not a Web ReadableStream. Ends after
 * `close()`, a `break`, or when the node closes (after the events already
 * delivered to it).
 */
export interface WatchStream extends AsyncIterableIterator<WatchEvent> {
    /** Cancel observation. Started storage writes are not rolled back. */
    close(): void;
}
"#;

#[wasm_bindgen(inline_js = r#"
export function storedSignal(options) {
    const signal = options?.signal;
    if (signal == null) return undefined;
    // Shape, not instanceof: a signal from another realm or a polyfill works too.
    if (typeof signal.addEventListener !== 'function' || typeof signal.aborted !== 'boolean') {
        throw new TypeError('signal: expected an AbortSignal');
    }
    if (signal.aborted) throw signal.reason;
    return signal;
}
export function storedIterator(driver, signal) {
    let aborted = false;
    let reason;
    let finished = false;
    const cleanup = () => signal?.removeEventListener('abort', onAbort);
    const onAbort = () => {
        aborted = true;
        reason = signal.reason;
        cleanup();
        driver.close();
    };
    const close = () => {
        finished = true;
        cleanup();
        driver.close();
    };
    try {
        signal?.addEventListener('abort', onAbort, { once: true });
        // Also handle a signal aborted between admission and registration.
        if (signal?.aborted) onAbort();
    } catch (error) {
        driver.close();
        throw error;
    }
    return {
        async next() {
            if (aborted) throw reason;
            if (finished) return { done: true };
            try {
                const result = await driver.next();
                if (aborted) throw reason;
                if (result.done) { finished = true; cleanup(); }
                return result;
            } catch (error) {
                finished = true;
                cleanup();
                if (aborted) throw reason;
                throw error;
            }
        },
        return() { close(); return Promise.resolve({ done: true }); },
        close,
        [Symbol.asyncIterator]() { return this; }
    };
}
"#)]
extern "C" {
    /// An async iterator of stored items and ordered completion markers.
    #[wasm_bindgen(typescript_type = "WatchStream")]
    pub type JsStoredUpdates;
    /// Options for caller-controlled cancellation of `loadAndWatch`.
    #[wasm_bindgen(typescript_type = "LoadAndWatchOptions")]
    pub type JsLoadAndWatchOptions;
    #[wasm_bindgen(catch, js_name = storedSignal)]
    pub(crate) fn signal(options: Option<JsLoadAndWatchOptions>) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(catch, js_name = storedIterator)]
    fn stored_iterator(
        driver: StoredUpdatesDriver,
        signal: JsValue,
    ) -> Result<JsStoredUpdates, JsValue>;

    // The same iterator shell and signal check serve `remoteHeads`: they need
    // only a driver with `next()` and `close()`.
    #[wasm_bindgen(catch, js_name = storedSignal)]
    pub(crate) fn heads_signal(
        options: Option<crate::remote_heads::JsRemoteHeadsOptions>,
    ) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(catch, js_name = storedIterator)]
    pub(crate) fn heads_iterator(
        driver: crate::remote_heads::RemoteHeadsDriver,
        signal: JsValue,
    ) -> Result<crate::remote_heads::JsRemoteHeadsUpdates, JsValue>;
}

pub(crate) fn wrap(
    stream: WatchStream,
    runtime: Runtime,
    signal: JsValue,
) -> Result<JsStoredUpdates, JsValue> {
    let abort = stream.abort_handle();
    stored_iterator(
        StoredUpdatesDriver {
            stream: Rc::new(Mutex::new(stream)),
            runtime,
            abort,
            closed: Rc::new(Cell::new(false)),
        },
        signal,
    )
}

/// Implementation detail of `loadAndWatch`. Use the returned
/// iterator's `close()` or `for await` cancellation rather than this driver.
#[wasm_bindgen(private, skip_typescript)]
pub struct StoredUpdatesDriver {
    stream: Rc<Mutex<WatchStream>>,
    runtime: Runtime,
    abort: AbortHandle,
    closed: Rc<Cell<bool>>,
}
impl core::fmt::Debug for StoredUpdatesDriver {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StoredUpdatesDriver")
            .field("closed", &self.closed.get())
            .finish_non_exhaustive()
    }
}
#[wasm_bindgen]
impl StoredUpdatesDriver {
    /// Serialize concurrent reads without retaining an exported-object borrow.
    ///
    /// Not run through the node's runtime, which would abort the read when
    /// the node closes. Closing ends the core stream after the events still
    /// buffered, with `LoadError::Closed`; while the node is closing that is
    /// the end of iteration, not a failure. `Closed` from anything else (lost
    /// storage observation) still rejects.
    pub fn next(&self) -> Promise {
        let stream = self.stream.clone();
        let runtime = self.runtime.clone();
        let closed = self.closed.clone();
        wasm_bindgen_futures::future_to_promise(async move {
            if closed.get() {
                return iterator_result(None);
            }
            let mut stream = stream.lock().await;
            let next = stream.next().await;
            if closed.get() {
                stream.close();
                return iterator_result(None);
            }
            let result = match next {
                Some(Ok(event)) => iterator_result(Some(event)),
                Some(Err(LoadError::Closed)) if runtime.is_closing() => iterator_result(None),
                Some(Err(error)) => Err(load_error(&error)),
                None => iterator_result(None),
            };
            // Conversion may reenter close through JavaScript accessors.
            if closed.get() {
                stream.close();
                iterator_result(None)
            } else {
                result
            }
        })
    }

    /// Cancel observation, including a read currently waiting for data.
    pub fn close(&self) {
        self.closed.set(true);
        self.abort.abort();
        if let Some(mut stream) = self.stream.try_lock() {
            stream.close();
        }
        // A pending read releases the lock after abort wakes it; it then clears
        // the stream before returning done. Queued reads observe the same flag.
    }
}
impl Drop for StoredUpdatesDriver {
    fn drop(&mut self) {
        self.close();
    }
}

fn load_error(error: &LoadError) -> JsValue {
    let name = match error {
        LoadError::Unavailable => "DocumentUnavailableError",
        LoadError::TimedOut => "LoadTimeoutError",
        LoadError::Closed => "SubductionClosedError",
        LoadError::Operation(_) => "StoredDataError",
    };
    let js = js_sys::Error::new(&error.to_string());
    js.set_name(name);
    js.into()
}
fn set(object: &Object, key: &str, value: &JsValue) -> Result<(), JsValue> {
    Reflect::set(object, &key.into(), value).map(|_| ())
}
fn iterator_result(event: Option<WatchEvent>) -> Result<JsValue, JsValue> {
    let result = Object::new();
    set(&result, "done", &JsValue::from_bool(event.is_none()))?;
    if let Some(event) = event {
        let value = Object::new();
        let kind = match event {
            WatchEvent::Item(StoredItem::Commit(item)) => {
                set(&value, "metadata", &pojo::commit_metadata(item.payload()))?;
                set(&value, "blob", &Uint8Array::from(item.blob().as_slice()))?;
                "commit"
            }
            WatchEvent::Item(StoredItem::Fragment(item)) => {
                set(&value, "metadata", &pojo::fragment_metadata(item.payload()))?;
                set(&value, "blob", &Uint8Array::from(item.blob().as_slice()))?;
                "fragment"
            }
            WatchEvent::StorageChecked => "storageChecked",
            WatchEvent::PeerStates { peers } => {
                let entries = js_sys::Array::new();
                for peer in peers {
                    let entry = Object::new();
                    set(&entry, "peerId", &pojo::hex(peer.peer_id.as_bytes()).into())?;
                    let status = Object::new();
                    let state = match peer.status {
                        PeerSyncState::Syncing => "syncing",
                        PeerSyncState::Synced => "synced",
                        PeerSyncState::Unauthorized => "unauthorized",
                        PeerSyncState::Unavailable => "unavailable",
                        PeerSyncState::Excluded => "excluded",
                    };
                    set(&status, "state", &state.into())?;
                    set(&entry, "status", &status)?;
                    entries.push(&entry);
                }
                set(&value, "peers", &entries)?;
                "peerStates"
            }
            WatchEvent::RescanRequired => "rescanRequired",
        };
        set(&value, "type", &kind.into())?;
        set(&result, "value", &value)?;
    }
    Ok(result.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;
    use subduction_core::{peer::id::PeerId, watch::PeerState};
    use wasm_bindgen_test::wasm_bindgen_test;

    #[wasm_bindgen_test]
    #[allow(clippy::unwrap_used)]
    fn peer_state_conversion_preserves_every_status_and_owns_its_objects() {
        for (status, expected) in [
            (PeerSyncState::Syncing, "syncing"),
            (PeerSyncState::Synced, "synced"),
            (PeerSyncState::Unauthorized, "unauthorized"),
            (PeerSyncState::Unavailable, "unavailable"),
            (PeerSyncState::Excluded, "excluded"),
        ] {
            let result = iterator_result(Some(WatchEvent::PeerStates {
                peers: vec![PeerState {
                    peer_id: PeerId::new([0xab; 32]),
                    status,
                }],
            }))
            .unwrap();
            let value = Reflect::get(&result, &"value".into()).unwrap();
            assert_eq!(Reflect::get(&value, &"type".into()).unwrap(), "peerStates");
            let peers: js_sys::Array = Reflect::get(&value, &"peers".into())
                .unwrap()
                .dyn_into()
                .unwrap();
            assert_eq!(peers.length(), 1);
            let peer = peers.get(0);
            assert_eq!(
                Reflect::get(&peer, &"peerId".into()).unwrap(),
                "ab".repeat(32)
            );
            let status = Reflect::get(&peer, &"status".into()).unwrap();
            assert_eq!(Reflect::get(&status, &"state".into()).unwrap(), expected);
            // Ordinary independently owned objects, not exported Rust wrappers.
            Reflect::set(&status, &"state".into(), &"consumer-owned".into()).unwrap();
        }
    }
}
