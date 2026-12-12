//! Private WebSocket byte-transport driver. Authentication belongs to the node,
//! using core witnesses; there are no JS authenticated-transport/value classes.
use crate::transport::OnDisconnect;
use alloc::{rc::Rc, string::ToString, vec::Vec};
use core::cell::{Cell, RefCell};
use future_form::Local;
use futures::{FutureExt, channel::oneshot, future::LocalBoxFuture};
use subduction_core::transport::Transport;
use thiserror::Error;
use wasm_bindgen::{JsCast, closure::Closure, prelude::*};
use web_sys::{BinaryType, CloseEvent, Event, MessageEvent, Url, WebSocket, js_sys};

/// Byte budget for frames received but not yet consumed.
///
/// The `WebSocket` API cannot apply backpressure: browsers and undici read and
/// buffer without limit underneath `onmessage`, and undici dispatches every
/// frame of one TCP read synchronously, before any microtask (and so any
/// consumer) can run. A frame-count bound turns ordinary bursts of small
/// frames into self-inflicted disconnects, so the bound is on bytes, and only
/// stops a stalled consumer from accumulating forever. It must exceed the
/// largest single message a peer may send (the CLI defaults to 50 MiB).
///
/// Queued frames stay in the JS heap as `ArrayBuffer`s and are copied into
/// Wasm memory only when consumed, since Wasm linear memory never shrinks.
const MAX_INBOUND_BUFFERED_BYTES: u64 = 256 * 1024 * 1024;

/// Fixed cost charged per queued frame on top of its payload, so a flood of
/// empty or tiny frames (each still a JS object, a heap slot, and a queue
/// entry) cannot grow the queue without bound.
const FRAME_OVERHEAD_BYTES: u64 = 64;

/// Close code sent when the inbound budget is exceeded. Private-use range,
/// since the `WebSocket` API rejects client-sent codes other than 1000 and
/// 3000–4999; chosen to echo RFC 6455's 1008 "policy violation".
const CLOSE_INBOUND_OVERFLOW: u16 = 4008;

/// Clean closes with these codes are routine (normal, going away, no status).
const ROUTINE_CLOSE_CODES: [u16; 3] = [1000, 1001, 1005];

/// Private driver holding the socket, buffers, and owned event callbacks.
#[wasm_bindgen(js_name = SubductionWebSocket, private, skip_typescript)]
#[derive(Debug, Clone)]
pub struct WasmWebSocket {
    socket: WebSocket,
    inbound_reader: async_channel::Receiver<js_sys::ArrayBuffer>,
    inbound_closer: Rc<async_channel::Sender<js_sys::ArrayBuffer>>,
    inbound_buffered: Rc<Cell<u64>>,
    on_disconnect: OnDisconnect,
    callbacks: Rc<SocketCallbacks>,
}
#[derive(Debug)]
struct SocketCallbacks {
    socket: WebSocket,
    _message: Closure<dyn FnMut(MessageEvent)>,
    _close: Closure<dyn FnMut(CloseEvent)>,
}
impl SocketCallbacks {
    fn detach(&self) {
        self.socket.set_onmessage(None);
        self.socket.set_onclose(None);
    }
}
impl Drop for SocketCallbacks {
    fn drop(&mut self) {
        self.detach();
        drop(self.socket.close());
    }
}
struct OpeningSocket {
    socket: WebSocket,
    opened: bool,
}
impl Drop for OpeningSocket {
    fn drop(&mut self) {
        self.socket.set_onopen(None);
        self.socket.set_onerror(None);
        if !self.opened {
            drop(self.socket.close());
        }
    }
}
impl WasmWebSocket {
    /// Cancellation-safe opening before authentication and registration.
    pub(crate) async fn open(address: &Url) -> Result<Self, WebSocketAuthenticatedTransportError> {
        let ws = WebSocket::new(&address.href())
            .map_err(WebSocketAuthenticatedTransportError::SocketCreationFailed)?;
        Ok(Self::from_open_socket(Self::wait_for_open(ws).await?))
    }
    fn from_open_socket(ws: WebSocket) -> Self {
        Self::with_inbound_budget(ws, MAX_INBOUND_BUFFERED_BYTES)
    }
    fn with_inbound_budget(ws: WebSocket, budget: u64) -> Self {
        let (inbound_writer, inbound_reader) = async_channel::unbounded::<js_sys::ArrayBuffer>();
        let inbound_writer = Rc::new(inbound_writer);
        let inbound_buffered = Rc::new(Cell::new(0_u64));
        let on_disconnect = OnDisconnect::default();
        let msg_writer = inbound_writer.clone();
        let msg_buffered = inbound_buffered.clone();
        let overflow_socket = ws.clone();
        let onmessage = Closure::<dyn FnMut(_)>::new(move |event: MessageEvent| {
            if let Ok(buf) = event.data().dyn_into::<js_sys::ArrayBuffer>() {
                if msg_writer.is_closed() {
                    return;
                }
                let buffered = msg_buffered.get() + frame_cost(&buf);
                if buffered > budget {
                    tracing::warn!(
                        buffered,
                        budget,
                        "WebSocket inbound buffer overflow; closing connection"
                    );
                    msg_writer.close();
                    if let Err(e) = overflow_socket.close_with_code_and_reason(
                        CLOSE_INBOUND_OVERFLOW,
                        "inbound buffer overflow",
                    ) {
                        tracing::error!("WebSocket close with code failed, closing without: {e:?}");
                        if let Err(e) = overflow_socket.close() {
                            tracing::debug!("WebSocket::close() failed: {e:?}");
                        }
                    }
                    return;
                }
                msg_buffered.set(buffered);
                // Unbounded and open (checked above), so this cannot fail.
                drop(msg_writer.try_send(buf));
            } else {
                tracing::error!(
                    "unexpected message event (not ArrayBuffer): {:?}",
                    event.data()
                );
            }
        });
        let close_writer = inbound_writer.clone();
        let close_callback = on_disconnect.clone();
        let onclose = Closure::<dyn FnMut(_)>::new(move |event: CloseEvent| {
            let (code, reason) = (event.code(), event.reason());
            if event.was_clean() && ROUTINE_CLOSE_CODES.contains(&code) {
                tracing::debug!(code, reason, "WebSocket closed by peer");
            } else {
                tracing::warn!(code, reason, clean = event.was_clean(), "WebSocket closed");
            }
            close_writer.close();
            close_callback.take_and_fire();
        });
        ws.set_binary_type(BinaryType::Arraybuffer);
        ws.set_onmessage(Some(onmessage.as_ref().unchecked_ref()));
        ws.set_onclose(Some(onclose.as_ref().unchecked_ref()));
        let callbacks = Rc::new(SocketCallbacks {
            socket: ws.clone(),
            _message: onmessage,
            _close: onclose,
        });
        Self {
            socket: ws,
            inbound_reader,
            inbound_closer: inbound_writer,
            inbound_buffered,
            on_disconnect,
            callbacks,
        }
    }
    async fn wait_for_open(
        ws: WebSocket,
    ) -> Result<WebSocket, WebSocketAuthenticatedTransportError> {
        let (open_tx, open_rx) = oneshot::channel::<Result<(), WebSocketTransportFailed>>();
        let open_tx_cell = Rc::new(RefCell::new(Some(open_tx)));
        let open_tx_clone = open_tx_cell.clone();
        let onopen = Closure::<dyn FnMut(_)>::new(move |_event: Event| {
            if let Some(tx) = open_tx_clone.borrow_mut().take() {
                let _ = tx.send(Ok(()));
            }
        });
        let onerror_tx = open_tx_cell.clone();
        let onerror = Closure::<dyn FnMut(_)>::new(move |_event: Event| {
            if let Some(tx) = onerror_tx.borrow_mut().take() {
                let _ = tx.send(Err(WebSocketTransportFailed));
            }
        });
        ws.set_onopen(Some(onopen.as_ref().unchecked_ref()));
        ws.set_onerror(Some(onerror.as_ref().unchecked_ref()));
        if ws.ready_state() == WebSocket::OPEN
            && let Some(tx) = open_tx_cell.borrow_mut().take()
        {
            let _ = tx.send(Ok(()));
        }
        // Detach before dropping closures, and close a cancelled dial.
        let mut guard = OpeningSocket {
            socket: ws.clone(),
            opened: false,
        };
        open_rx
            .await
            .map_err(|_| WebSocketAuthenticatedTransportError::Canceled)??;
        guard.opened = true;
        drop(guard);
        drop(onopen);
        drop(onerror);
        Ok(ws)
    }
    async fn recv_buffer(&self) -> Result<js_sys::ArrayBuffer, ReadFromClosedChannel> {
        let buf = self
            .inbound_reader
            .recv()
            .await
            .map_err(|_| ReadFromClosedChannel)?;
        self.inbound_buffered
            .set(self.inbound_buffered.get().saturating_sub(frame_cost(&buf)));
        Ok(buf)
    }
}
#[wasm_bindgen(js_class = SubductionWebSocket)]
impl WasmWebSocket {
    /// Send a frame.
    /// # Errors
    /// Propagates socket send failures.
    #[wasm_bindgen(js_name = sendBytes)]
    pub async fn send_bytes(&self, bytes: &[u8]) -> Result<(), WasmSendError> {
        Transport::<Local>::send_bytes(self, bytes).await?;
        Ok(())
    }
    /// Receive a frame.
    /// # Errors
    /// Returns an error when the channel closes.
    #[wasm_bindgen(js_name = recvBytes)]
    pub async fn recv_bytes(&self) -> Result<js_sys::Uint8Array, ReadFromClosedChannel> {
        let buf = self.recv_buffer().await?;
        Ok(js_sys::Uint8Array::new(&buf))
    }
    /// Disconnect and notify the runtime observer.
    #[wasm_bindgen(js_name = disconnect)]
    pub async fn wasm_disconnect(&self) {
        let _ = Transport::<Local>::disconnect(self).await;
    }
    /// Install the runtime's disconnect observer.
    #[wasm_bindgen(js_name = onDisconnect)]
    pub fn on_disconnect(&self, callback: js_sys::Function) {
        self.on_disconnect.set(Closure::<dyn Fn()>::new(move || {
            if let Err(e) = callback.call0(&JsValue::NULL) {
                tracing::error!("onDisconnect callback threw: {e:?}");
            }
        }));
    }
}
impl PartialEq for WasmWebSocket {
    fn eq(&self, other: &Self) -> bool {
        self.socket == other.socket
    }
}
impl Transport<Local> for WasmWebSocket {
    type SendError = SendError;
    type RecvError = ReadFromClosedChannel;
    type DisconnectionError = DisconnectionError;
    fn send_bytes(&self, bytes: &[u8]) -> LocalBoxFuture<'_, Result<(), Self::SendError>> {
        let data = bytes.to_vec();
        async move {
            self.socket
                .send_with_u8_array(&data)
                .map_err(SendError::SocketSend)?;
            Ok(())
        }
        .boxed_local()
    }
    fn recv_bytes(&self) -> LocalBoxFuture<'_, Result<Vec<u8>, Self::RecvError>> {
        async {
            let buf = self.recv_buffer().await?;
            Ok(js_sys::Uint8Array::new(&buf).to_vec())
        }
        .boxed_local()
    }
    fn disconnect(&self) -> LocalBoxFuture<'_, Result<(), Self::DisconnectionError>> {
        async {
            self.callbacks.detach();
            if let Err(e) = self.socket.close() {
                tracing::debug!("WebSocket::close() failed (may already be closed): {e:?}");
            }
            self.inbound_closer.close();
            // Notify immediately, not on a later browser onclose event.
            self.on_disconnect.take_and_fire();
            Ok(())
        }
        .boxed_local()
    }
}
/// Socket send failure.
#[derive(Debug, Error)]
pub enum SendError {
    /// Browser rejected a send.
    #[error("WebSocket error while sending: {0:?}")]
    SocketSend(JsValue),
}
/// Socket disconnect failure (currently infallible).
#[derive(Debug, Clone, Copy, Error)]
#[error("WebSocket disconnection error (should not occur)")]
pub struct DisconnectionError;
/// Attempted to read from a closed inbound channel.
#[derive(Debug, Clone, Copy, Error)]
#[error("Attempted to read from closed channel")]
pub struct ReadFromClosedChannel;
impl From<ReadFromClosedChannel> for JsValue {
    fn from(err: ReadFromClosedChannel) -> Self {
        let error = js_sys::Error::new(&err.to_string());
        error.set_name("ReadFromClosedChannel");
        error.into()
    }
}
/// Failure to open the socket used for an authenticated connection.
#[derive(Debug, Error)]
pub enum WebSocketAuthenticatedTransportError {
    /// Browser rejected construction.
    #[error("WebSocket creation failed: {0:?}")]
    SocketCreationFailed(JsValue),
    /// Socket failed to open.
    #[error(transparent)]
    TransportFailed(#[from] WebSocketTransportFailed),
    /// Setup cancelled.
    #[error("transport setup canceled")]
    Canceled,
}
impl From<WebSocketAuthenticatedTransportError> for JsValue {
    fn from(err: WebSocketAuthenticatedTransportError) -> Self {
        let error = js_sys::Error::new(&err.to_string());
        error.set_name("WebSocketAuthenticatedTransportError");
        error.into()
    }
}
/// Socket failed during opening.
#[derive(Debug, Clone, Copy, Error)]
#[error("WebSocket transport failed")]
pub struct WebSocketTransportFailed;
/// JS error adapter for socket sends, not a wasm-bindgen value class.
#[derive(Debug, Error)]
#[error(transparent)]
pub struct WasmSendError(#[from] SendError);
impl From<WasmSendError> for JsValue {
    fn from(err: WasmSendError) -> Self {
        let error = js_sys::Error::new(&err.to_string());
        error.set_name("SendError");
        error.into()
    }
}

/// Budget charged for one queued frame.
fn frame_cost(buf: &js_sys::ArrayBuffer) -> u64 {
    u64::from(buf.byte_length()) + FRAME_OVERHEAD_BYTES
}

#[cfg(all(test, target_arch = "wasm32"))]
mod tests;
