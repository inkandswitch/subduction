//! JavaScript async iteration over the core coordinator; no exported Rust borrow
//! survives a Promise wait. The core stream owns loading and recovery; this
//! adapter handles JS iteration, cancellation, and node lifecycle checks.

use crate::{policy::signals::PolicyWatch, runtime::Runtime};
use alloc::{rc::Rc, string::ToString};
use async_lock::Mutex;
use core::cell::{Cell, RefCell};
use futures::{
    FutureExt, StreamExt,
    future::{AbortHandle, Either},
};
use js_sys::{Object, Promise, Reflect, Uint8Array};
use sedimentree_wasm::pojo;
use subduction_core::watch::{
    LoadError, Lookup, LookupOutcome, LookupStop, PeerSyncState, StoredItem, WatchEvent,
    WatchStream,
};
use wasm_bindgen::prelude::*;

pub(crate) mod events;

#[wasm_bindgen(typescript_custom_section)]
const TYPES: &str = r#"
/** Document-sync progress, not continuous replica equality. No built-in peer deadline. */
export type PeerSyncState =
    | { state: "syncing" }
    /** Accepted local processing completed, possibly with no data or an explicit
     * missing-document response. Later data may still arrive. */
    | { state: "synced" }
    | { state: "unavailable" }
    | { state: "excluded" };

export interface PeerState {
    peerId: PeerId;
    status: PeerSyncState;
}

export interface LookupPeer {
    peerId: PeerId;
    outcome: "supplied" | "empty" | "unavailable" | "excluded";
}
export type WatchEvent =
    | { type: "commit"; metadata: CommitMetadata; blob: Uint8Array }
    | { type: "fragment"; metadata: FragmentMetadata; blob: Uint8Array }
    | { type: "storageChecked" }
    /** Complete replacement, sorted by peer ID; initially emitted even with no peers.
     * Accepted data and required recovery precede a peer becoming synced.
     * Covers direct rounds, not upstream forwarding or global document absence. */
    | { type: "peerStates"; peers: PeerState[] }
    | { type: "rescanRequired" }
    | { type: "lookupLocal"; heads: CommitId[] }
    | { type: "lookupReady"; heads: CommitId[] }
    /** Known work is still pursuing history, possibly after an earlier settlement. */
    | { type: "lookupSearching" }
    /** Empty is not proof of absence. The watch remains live. */
    | { type: "lookupSettled"; heads: CommitId[]; peers: LookupPeer[] }
    | { type: "remoteHeads"; peerId: PeerId; heads: CommitId[] }
    | { type: "ephemeral"; peerId: PeerId; payload: Uint8Array };

export interface LoadAndWatchOptions {
    /** Cancel observation and outstanding sync attempts. Pending reads reject with signal.reason. */
    signal?: AbortSignal;
    /** Emit lookup markers in addition to records and peer snapshots. */
    lookup?: boolean;
    /** Observe remote heads and subscribe to best-effort ephemeral messages on this tree. */
    events?: boolean;
}

/** Async iterator over watch events, not a Web ReadableStream. */
export interface WatchStream extends AsyncIterableIterator<WatchEvent> {
    /** Cancel observation. Started storage writes are not rolled back. */
    close(): void;
    /** Stop lookup marker work; the initial local marker and live watch still run. */
    stopLookup(): void;
}
"#;

#[wasm_bindgen(inline_js = r#"
export function storedOptions(options) {
    const signal = options?.signal;
    if (signal?.aborted) throw signal.reason;
    const lookup = options?.lookup;
    if (lookup !== undefined && typeof lookup !== 'boolean') throw new TypeError('lookup: expected a boolean');
    const events = options?.events;
    if (events !== undefined && typeof events !== 'boolean') throw new TypeError('events: expected a boolean');
    return [signal, lookup === true, events === true];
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
                if (result.done) close();
                return result;
            } catch (error) {
                close();
                if (aborted) throw reason;
                throw error;
            }
        },
        return() { close(); return Promise.resolve({ done: true }); },
        close,
        stopLookup() { driver.stopLookup(); },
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
    #[wasm_bindgen(catch, js_name = storedOptions)]
    pub(crate) fn options(options: Option<JsLoadAndWatchOptions>)
    -> Result<js_sys::Array, JsValue>;
    #[wasm_bindgen(catch, js_name = storedIterator)]
    fn stored_iterator(
        driver: StoredUpdatesDriver,
        signal: JsValue,
    ) -> Result<JsStoredUpdates, JsValue>;
}

pub(crate) fn wrap(
    stream: WatchStream,
    runtime: Runtime,
    signal: JsValue,
    policy: Option<PolicyWatch>,
    events: Option<events::Interest>,
) -> Result<JsStoredUpdates, JsValue> {
    let abort = stream.abort_handle();
    let lookup = stream.lookup_stop_handle();
    let policy = Rc::new(RefCell::new(policy));
    if policy.borrow().is_some()
        && let Some(stopped) = stream.producer_stopped()
    {
        use subduction_core::spawn::Spawn;
        let policy = Rc::downgrade(&policy);
        runtime.spawner().spawn(
            async move {
                let _ = stopped.recv().await;
                if let Some(policy) = policy.upgrade() {
                    let released = policy.take();
                    drop(released);
                }
            }
            .boxed_local(),
        );
    }
    stored_iterator(
        StoredUpdatesDriver {
            stream: Rc::new(Mutex::new(stream)),
            runtime,
            abort,
            lookup,
            closed: Rc::new(Cell::new(false)),
            policy,
            events: RefCell::new(events),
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
    lookup: LookupStop,
    closed: Rc<Cell<bool>>,
    policy: Rc<RefCell<Option<PolicyWatch>>>,
    events: RefCell<Option<events::Interest>>,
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
    pub fn next(&self) -> Promise {
        let stream = self.stream.clone();
        let runtime = self.runtime.clone();
        let closed = self.closed.clone();
        let events = self
            .events
            .borrow()
            .as_ref()
            .map(|events| events.receiver.clone());
        wasm_bindgen_futures::future_to_promise(async move {
            if closed.get() {
                return iterator_result(None);
            }
            runtime
                .run(async {
                    let mut stream = stream.lock().await;
                    let next = if let Some(events) = events {
                        match futures::future::select(stream.next(), events.recv().boxed_local())
                            .await
                        {
                            Either::Left((next, _)) => next,
                            Either::Right((Ok(event), _)) if !closed.get() => {
                                return auxiliary_result(&event);
                            }
                            Either::Right((_, next)) => next.await,
                        }
                    } else {
                        stream.next().await
                    };
                    if closed.get() {
                        stream.close();
                        return iterator_result(None);
                    }
                    let result = match next {
                        Some(Ok(event)) => iterator_result(Some(event)),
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
                .await
        })
    }

    /// Stop computing lookup markers without closing the watch.
    #[wasm_bindgen(js_name = stopLookup)]
    pub fn stop_lookup(&self) {
        self.lookup.stop();
    }

    /// Cancel observation, including a read currently waiting for data.
    pub fn close(&self) {
        self.closed.set(true);
        self.abort.abort();
        drop(self.events.take());
        let policy = self.policy.take();
        drop(policy);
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
        LoadError::Deleted => "DocumentDeletedError",
        LoadError::Operation(_) => "StoredDataError",
    };
    let js = js_sys::Error::new(&error.to_string());
    js.set_name(name);
    js.into()
}
fn set(object: &Object, key: &str, value: &JsValue) -> Result<(), JsValue> {
    Reflect::set(object, &key.into(), value).map(|_| ())
}
fn auxiliary_result(event: &events::Event) -> Result<JsValue, JsValue> {
    let (peer, value) = match event {
        events::Event::Heads(peer, heads) => {
            let heads: js_sys::Array = heads
                .iter()
                .map(|head| JsValue::from(pojo::hex(head.as_bytes())))
                .collect();
            (
                peer,
                pojo::object(&[("type", "remoteHeads".into()), ("heads", heads.into())]),
            )
        }
        events::Event::Ephemeral(peer, payload) => (
            peer,
            pojo::object(&[
                ("type", "ephemeral".into()),
                ("payload", Uint8Array::from(payload.as_slice()).into()),
            ]),
        ),
    };
    Reflect::set(&value, &"peerId".into(), &pojo::hex(peer.as_bytes()).into())?;
    Ok(pojo::object(&[("done", false.into()), ("value", value)]))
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
            WatchEvent::Lookup(lookup) => {
                let (kind, heads) = match lookup {
                    Lookup::Local { heads } => ("lookupLocal", Some(heads)),
                    Lookup::Ready { heads } => ("lookupReady", Some(heads)),
                    Lookup::Searching => ("lookupSearching", None),
                    Lookup::Settled { heads, peers } => {
                        let entries = js_sys::Array::new();
                        for peer in peers {
                            let outcome = match peer.outcome {
                                LookupOutcome::Supplied => "supplied",
                                LookupOutcome::Empty => "empty",
                                LookupOutcome::Unavailable => "unavailable",
                                LookupOutcome::Excluded => "excluded",
                            };
                            entries.push(&pojo::object(&[
                                ("peerId", pojo::hex(peer.peer_id.as_bytes()).into()),
                                ("outcome", outcome.into()),
                            ]));
                        }
                        set(&value, "peers", &entries)?;
                        ("lookupSettled", Some(heads))
                    }
                };
                if let Some(heads) = heads {
                    let heads: js_sys::Array = heads
                        .into_iter()
                        .map(|head| JsValue::from(pojo::hex(head.as_bytes())))
                        .collect();
                    set(&value, "heads", &heads)?;
                }
                kind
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
