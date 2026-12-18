//! Disconnect listeners for the built-in Wasm transports.

use alloc::{rc::Rc, vec::Vec};
use core::cell::RefCell;

use js_sys::Function;
use wasm_bindgen::JsValue;

/// Listeners registered through `onDisconnect`.
///
/// Several parties may listen to one transport: the application and the node
/// that owns it. Each listener fires once. A listener added after the
/// disconnect fires immediately, so a late registration cannot miss it.
#[derive(Debug, Default, Clone)]
pub(crate) struct OnDisconnect(Rc<RefCell<Listeners>>);

#[derive(Debug, Default)]
struct Listeners {
    fired: bool,
    pending: Vec<Function>,
}

impl OnDisconnect {
    /// Add a listener, or call it now if the transport already disconnected.
    pub(crate) fn add(&self, callback: Function) {
        let mut listeners = self.0.borrow_mut();
        if listeners.fired {
            drop(listeners);
            call(&callback);
        } else {
            listeners.pending.push(callback);
        }
    }

    /// Mark the transport disconnected and call every pending listener.
    ///
    /// The borrow is released before calling into JS, so a listener may
    /// re-enter `add`.
    pub(crate) fn fire(&self) {
        let pending = {
            let mut listeners = self.0.borrow_mut();
            listeners.fired = true;
            core::mem::take(&mut listeners.pending)
        };

        for callback in &pending {
            call(callback);
        }
    }
}

fn call(callback: &Function) {
    if let Err(e) = callback.call0(&JsValue::NULL) {
        tracing::error!("onDisconnect callback threw: {e:?}");
    }
}
