//! Structural JavaScript byte transport and its core trait implementations.
pub mod authenticated;
pub mod fetch_client;
pub mod longpoll;
pub mod message_port;
mod on_disconnect;
pub mod websocket;

use crate::error::WasmHandshakeError;
use alloc::{
    format,
    string::{String, ToString},
    vec::Vec,
};
use future_form::Local;
use futures::{FutureExt, future::LocalBoxFuture};
use js_sys::Promise;
pub(crate) use on_disconnect::OnDisconnect;
use subduction_core::{handshake::Handshake, transport::Transport};
use thiserror::Error;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

/// Default discovery service for local `MessageChannel` connections.
pub const DEFAULT_LOCAL_SERVICE_NAME: &str = "subduction:local";

#[wasm_bindgen(typescript_custom_section)]
const TS: &str = r#"
/**
 * A byte transport the node authenticates and owns. A node reads with
 * `recvBytes` and learns of a dead wire from either signal below, so a
 * transport must give at least one.
 */
export interface Transport {
    sendBytes(bytes: Uint8Array): Promise<void>;
    /** Reject pending and later calls once the wire is closed. */
    recvBytes(): Promise<Uint8Array>;
    disconnect(): Promise<void>;
    /**
     * Add a listener for loss of the wire. Keep every listener, since the
     * application and the node may both register; call each once; call one
     * added after the loss right away. The node treats a call as a lost link.
     */
    onDisconnect(callback: () => void): void;
}
"#;
#[wasm_bindgen]
extern "C" {
    /// Caller-provided byte transport service.
    #[wasm_bindgen(js_name = Transport, typescript_type = "Transport")]
    pub type JsTransport;
    #[wasm_bindgen(method, catch, js_name = sendBytes)]
    fn js_send_bytes(this: &JsTransport, bytes: &js_sys::Uint8Array) -> Result<Promise, JsValue>;
    #[wasm_bindgen(method, catch, js_name = recvBytes)]
    fn js_recv_bytes(this: &JsTransport) -> Result<Promise, JsValue>;
    #[wasm_bindgen(method, catch, js_name = disconnect)]
    fn js_disconnect(this: &JsTransport) -> Result<Promise, JsValue>;
    /// Add a disconnect listener. The node treats its call as loss of the wire.
    #[wasm_bindgen(method, catch, js_name = onDisconnect)]
    pub fn js_on_disconnect(this: &JsTransport, callback: &js_sys::Function)
    -> Result<(), JsValue>;
}
impl core::fmt::Debug for JsTransport {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("JsTransport").finish()
    }
}
impl Clone for JsTransport {
    fn clone(&self) -> Self {
        JsCast::unchecked_into(JsValue::from(self).clone())
    }
}
impl PartialEq for JsTransport {
    fn eq(&self, other: &Self) -> bool {
        JsValue::from(self) == JsValue::from(other)
    }
}
impl Transport<Local> for JsTransport {
    type SendError = JsTransportError;
    type RecvError = JsTransportError;
    type DisconnectionError = JsTransportError;
    fn send_bytes(&self, bytes: &[u8]) -> LocalBoxFuture<'_, Result<(), Self::SendError>> {
        let bytes = js_sys::Uint8Array::from(bytes);
        async move {
            JsFuture::from(self.js_send_bytes(&bytes).map_err(JsTransportError::Send)?)
                .await
                .map_err(JsTransportError::Send)?;
            Ok(())
        }
        .boxed_local()
    }
    fn recv_bytes(&self) -> LocalBoxFuture<'_, Result<Vec<u8>, Self::RecvError>> {
        async move {
            let value = JsFuture::from(self.js_recv_bytes().map_err(JsTransportError::Recv)?)
                .await
                .map_err(JsTransportError::Recv)?;
            Ok(js_sys::Uint8Array::new(&value).to_vec())
        }
        .boxed_local()
    }
    fn disconnect(&self) -> LocalBoxFuture<'_, Result<(), Self::DisconnectionError>> {
        async move {
            JsFuture::from(self.js_disconnect().map_err(JsTransportError::Disconnect)?)
                .await
                .map_err(JsTransportError::Disconnect)?;
            Ok(())
        }
        .boxed_local()
    }
}
impl Handshake<Local> for JsTransport {
    type Error = WasmHandshakeError;
    fn send(&mut self, bytes: Vec<u8>) -> LocalBoxFuture<'_, Result<(), Self::Error>> {
        let array = js_sys::Uint8Array::from(bytes.as_slice());
        async move {
            JsFuture::from(
                self.js_send_bytes(&array)
                    .map_err(|e| WasmHandshakeError::Transport(e.into()))?,
            )
            .await
            .map_err(|e| WasmHandshakeError::Transport(e.into()))?;
            Ok(())
        }
        .boxed_local()
    }
    fn recv(&mut self) -> LocalBoxFuture<'_, Result<Vec<u8>, Self::Error>> {
        async move {
            let value = JsFuture::from(
                self.js_recv_bytes()
                    .map_err(|e| WasmHandshakeError::Transport(e.into()))?,
            )
            .await
            .map_err(|e| WasmHandshakeError::Transport(e.into()))?;
            let array: js_sys::Uint8Array = value
                .dyn_into()
                .map_err(|v| WasmHandshakeError::Transport(v.into()))?;
            Ok(array.to_vec())
        }
        .boxed_local()
    }
}
/// Failures from a JavaScript transport callback.
#[derive(Error, Debug, Clone)]
pub enum JsTransportError {
    /// Disconnect failed.
    #[error("Disconnect error: {}", describe_js_error(.0))]
    Disconnect(JsValue),
    /// Send failed.
    #[error("Send error: {}", describe_js_error(.0))]
    Send(JsValue),
    /// Receive failed.
    #[error("Recv error: {}", describe_js_error(.0))]
    Recv(JsValue),

    /// The transport reported through `onDisconnect` that its wire is gone.
    #[error("transport disconnected")]
    Disconnected,
}
impl From<JsTransportError> for JsValue {
    fn from(err: JsTransportError) -> Self {
        let error = js_sys::Error::new(&err.to_string());
        error.set_name("TransportError");
        error.into()
    }
}

/// Render a rejection as `name: message`, for any error-like object
/// (including `Error`s from another realm, which fail `instanceof`).
///
/// Never throws: fields are read with `Reflect` and kept only if they are
/// strings. `Debug` is used only for values that are not `Error`s, because
/// wasm-bindgen's `Debug` for an `Error` interpolates `name` and `message`
/// and throws when either is a `Symbol` or a throwing getter.
fn describe_js_error(value: &JsValue) -> String {
    let field = |key: &str| {
        js_sys::Reflect::get(value, &JsValue::from_str(key))
            .ok()
            .and_then(|v| v.as_string())
    };
    match (field("name"), field("message")) {
        (Some(name), Some(message)) => format!("{name}: {message}"),
        (name, message) if value.is_instance_of::<js_sys::Error>() => format!(
            "{}: {}",
            name.as_deref().unwrap_or("Error"),
            message.as_deref().unwrap_or("<unreadable message>")
        ),
        _ => format!("{value:?}"),
    }
}

#[cfg(all(test, target_arch = "wasm32"))]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use wasm_bindgen_test::wasm_bindgen_test;

    fn set(target: &JsValue, key: &str, value: &JsValue) {
        js_sys::Reflect::set(target, &key.into(), value).expect("plain property set");
    }

    #[wasm_bindgen_test]
    fn display_includes_error_name_and_message() {
        let error = js_sys::Error::new("Attempted to read from closed channel");
        error.set_name("ReadFromClosedChannel");
        assert_eq!(
            JsTransportError::Recv(error.into()).to_string(),
            "Recv error: ReadFromClosedChannel: Attempted to read from closed channel"
        );
    }

    #[wasm_bindgen_test]
    fn display_reads_error_like_objects() {
        let error = js_sys::Object::new();
        set(&error, "name", &"AbortError".into());
        set(&error, "message", &"aborted".into());
        assert_eq!(
            JsTransportError::Recv(error.into()).to_string(),
            "Recv error: AbortError: aborted"
        );
    }

    #[wasm_bindgen_test]
    fn display_tolerates_non_string_message() {
        let error = js_sys::Error::new("boom");
        set(&error, "message", &JsValue::from(5));
        assert_eq!(
            JsTransportError::Send(error.into()).to_string(),
            "Send error: Error: <unreadable message>"
        );
    }

    #[wasm_bindgen_test]
    fn display_tolerates_symbol_name() {
        let error = js_sys::Error::new("boom");
        set(&error, "name", &js_sys::Symbol::for_("weird").into());
        assert_eq!(
            JsTransportError::Send(error.into()).to_string(),
            "Send error: Error: boom"
        );
    }

    #[wasm_bindgen_test]
    fn display_falls_back_to_debug_for_non_errors() {
        let shown = JsTransportError::Disconnect("gone".into()).to_string();
        assert!(shown.contains("gone"), "{shown}");
    }
}
