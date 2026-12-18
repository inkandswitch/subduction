//! Adapts JavaScript dialers to the node-owned core dial supervisor.

use super::api::{TransportAudience, require_methods};
use crate::{
    runtime::{ManagedTransport, Runtime},
    transport::JsTransport,
};
use alloc::{
    format,
    string::{String, ToString},
};
use core::time::Duration;
use future_form::Local;
use futures::{FutureExt, future::LocalBoxFuture};
use js_sys::{BigInt, Function, Promise};
use sedimentree_wasm::pojo as p;
use subduction_core::{
    handshake::audience::Audience,
    subduction::dial::{
        BackoffPolicy, DialHandle, DialOptions, DialState, DialStatus, Dialer, InvalidBackoff,
    },
};
use wasm_bindgen::{JsCast, prelude::*};
use wasm_bindgen_futures::{JsFuture, future_to_promise};

#[wasm_bindgen(inline_js = r#"
// Keep the abort listener until Rust has taken ownership, even if the promise
// resolved but the Rust future was cancelled before it could resume.
export function beginDial(owner, connect, signal) {
    let wire;
    function dispose() {
        const unowned = wire;
        wire = undefined;
        if (unowned) Promise.resolve().then(() => unowned.disconnect()).catch(() => {});
    }

    signal.addEventListener('abort', dispose, { once: true });
    const opened = Promise.resolve().then(() => {
        signal.throwIfAborted();
        return connect.call(owner, signal);
    }).then(value => {
        wire = value;
        if (signal.aborted) dispose();
        signal.throwIfAborted();
        return value;
    });
    return { opened, claim() { signal.removeEventListener('abort', dispose); wire = undefined; } };
}

export function dialHandle(driver) {
    const listeners = new Set();
    let observing = false;
    function notify(listener, value) {
        try { listener(value); }
        catch (error) { console.error('Subduction dial subscriber failed', error); }
    }

    async function observe(revision) {
        while (listeners.size) {
            await driver.changed(revision);
            const { revision: next, ...value } = driver.snapshot();
            revision = next;
            for (const listener of [...listeners]) if (listeners.has(listener)) notify(listener, value);
            if (value.state === 'closed') { listeners.clear(); break; }
        }

        observing = false;
    }

    return {
        get status() { const { revision, ...value } = driver.snapshot(); return value; },
        subscribe(listener) {
            const { revision, ...value } = driver.snapshot();
            if (value.state !== 'closed') listeners.add(listener);
            notify(listener, value);
            if (!observing && listeners.size) { observing = true; void observe(revision); }
            return () => { listeners.delete(listener); };
        },
        retryNow() { driver.retryNow(); },
        close() { return driver.close(); },
    };
}

"#)]
extern "C" {
    type Opening;
    #[wasm_bindgen(method, getter)]
    fn opened(this: &Opening) -> Promise;
    #[wasm_bindgen(method)]
    fn claim(this: &Opening);
    #[wasm_bindgen(js_name = beginDial)]
    fn begin_dial(owner: &JsValue, connect: &Function, signal: &web_sys::AbortSignal) -> Opening;
    #[wasm_bindgen(js_name = dialHandle)]
    fn dial_handle(driver: JsValue) -> JsValue;
}

pub(crate) struct JsDialer {
    owner: JsValue,
    connect: Function,
    runtime: Runtime,
}

struct AbortOpen(Option<web_sys::AbortController>);
impl Drop for AbortOpen {
    fn drop(&mut self) {
        if let Some(abort) = self.0.take() {
            abort.abort();
        }
    }
}

impl Dialer<Local> for JsDialer {
    type Wire = ManagedTransport;
    type Error = OpenError;

    fn connect(&self) -> LocalBoxFuture<'_, Result<ManagedTransport, OpenError>> {
        async move {
            let controller = web_sys::AbortController::new().map_err(OpenError::Js)?;
            let signal = controller.signal();
            let mut abort = AbortOpen(Some(controller));
            let opening = begin_dial(&self.owner, &self.connect, &signal);
            let value = JsFuture::from(opening.opened())
                .await
                .map_err(OpenError::Js)?;
            require_methods(
                &value,
                "transport",
                &["sendBytes", "recvBytes", "disconnect", "onDisconnect"],
            )
            .map_err(OpenError::Js)?;
            // A getter above can close the node. The abort guard still owns the
            // wire until this synchronous adoption step completes.
            self.runtime.ensure_open().map_err(OpenError::Js)?;
            let lease = self.runtime.own(value.unchecked_into::<JsTransport>());
            opening.claim();
            abort.0.take();
            if !lease.is_fresh() {
                return Err(OpenError::AlreadyRegistered);
            }

            let transport = lease.transport();
            lease.disarm_cleanup();
            Ok(transport)
        }
        .boxed_local()
    }

    fn is_retryable(error: &OpenError) -> bool {
        match error {
            OpenError::AlreadyRegistered => false,
            OpenError::Js(_) => true,
        }
    }
}

fn milliseconds(obj: &JsValue, key: &str, path: &str) -> Result<Option<Duration>, JsValue> {
    let value = p::field(obj, key)?;
    if value.is_undefined() {
        return Ok(None);
    }

    let ms = p::u32_value(&value, path)?;
    if ms > i32::MAX.cast_unsigned() {
        return Err(p::invalid(path, "expected a timer-safe integer"));
    }

    Ok(Some(Duration::from_millis(u64::from(ms))))
}

pub(crate) fn parse(
    runtime: Runtime,
    owner: &JsValue,
    options: &JsValue,
) -> Result<(JsDialer, Audience, DialOptions), JsValue> {
    p::record(owner, "dialer")?;
    let connect = p::field(owner, "connect")?
        .dyn_into::<Function>()
        .map_err(|_| p::invalid("dialer.connect", "expected a function"))?;
    p::record(options, "options")?;
    let retry = p::field(options, "retry")?;
    let backoff = if retry.is_undefined() {
        None
    } else {
        p::record(&retry, "options.retry")?;
        let defaults = BackoffPolicy::default();
        let initial = milliseconds(
            &retry,
            "initialDelayMilliseconds",
            "options.retry.initialDelayMilliseconds",
        )?;
        let max = milliseconds(
            &retry,
            "maxDelayMilliseconds",
            "options.retry.maxDelayMilliseconds",
        )?;
        let healthy = milliseconds(
            &retry,
            "healthyAfterMilliseconds",
            "options.retry.healthyAfterMilliseconds",
        )?;
        Some(
            BackoffPolicy::new(
                initial.unwrap_or(defaults.initial_delay()),
                max.unwrap_or(defaults.max_delay()),
                healthy.unwrap_or(defaults.healthy_after()),
            )
            .map_err(|error| backoff_error(error, initial.is_none(), max.is_none()))?,
        )
    };

    let audience = match TransportAudience::parse(&p::field(options, "audience")?)? {
        TransportAudience::Known(peer) => Audience::known(peer),
        TransportAudience::Service(service) => Audience::discover(service.as_bytes()),
    };

    let options = DialOptions {
        retry: backoff,
        attempt_timeout: milliseconds(
            options,
            "attemptTimeoutMilliseconds",
            "options.attemptTimeoutMilliseconds",
        )?
        .unwrap_or(DialOptions::default().attempt_timeout),
        settle_after: milliseconds(
            options,
            "settleAfterMilliseconds",
            "options.settleAfterMilliseconds",
        )?,
    };

    Ok((
        JsDialer {
            owner: owner.clone(),
            connect,
            runtime,
        },
        audience,
        options,
    ))
}

/// Name the JS field, and say when a default took part in the conflict.
fn backoff_error(error: InvalidBackoff, default_initial: bool, default_max: bool) -> JsValue {
    let ms = |d: Duration, default: bool| {
        let suffix = if default { " (default)" } else { "" };
        format!("{}{suffix}", d.as_millis())
    };

    match error {
        InvalidBackoff::ZeroInitialDelay => {
            p::invalid("options.retry.initialDelayMilliseconds", "must be positive")
        }

        InvalidBackoff::MaxBelowInitial {
            initial_delay,
            max_delay,
        } => p::invalid(
            "options.retry.maxDelayMilliseconds",
            &format!(
                "{} must be at least initialDelayMilliseconds, {}",
                ms(max_delay, default_max),
                ms(initial_delay, default_initial)
            ),
        ),
    }
}

fn snapshot(status: DialStatus) -> JsValue {
    let state = match status.state {
        DialState::Connecting => "connecting",
        DialState::Connected => "connected",
        DialState::Backoff => "backoff",
        DialState::Closed => "closed",
    };

    p::object(&[
        ("revision", BigInt::from(status.revision).into()),
        ("state", state.into()),
        (
            "peerId",
            status
                .peer_id
                .map_or(JsValue::UNDEFINED, |peer| p::hex(peer.as_bytes()).into()),
        ),
        (
            "lastFailure",
            status
                .last_failure
                .map_or(JsValue::UNDEFINED, |failure| failure.to_string().into()),
        ),
        (
            "blocksLookupSettlement",
            status.blocks_lookup_settlement.into(),
        ),
    ])
}

#[derive(Debug)]
#[wasm_bindgen(private, skip_typescript)]
pub struct DialDriver(DialHandle);

#[wasm_bindgen]
impl DialDriver {
    pub fn snapshot(&self) -> JsValue {
        snapshot(self.0.status())
    }

    pub fn changed(&self, revision: u64) -> Promise {
        let dial = self.0.clone();
        future_to_promise(async move {
            dial.changed(revision).await;
            Ok(JsValue::UNDEFINED)
        })
    }

    #[wasm_bindgen(js_name = retryNow)]
    pub fn retry_now(&self) {
        self.0.retry_now();
    }

    pub fn close(&self) -> Promise {
        let dial = self.0.clone();
        future_to_promise(async move {
            dial.close().await;
            Ok(JsValue::UNDEFINED)
        })
    }
}

pub(crate) fn handle(dial: DialHandle) -> JsValue {
    dial_handle(DialDriver(dial).into())
}

/// Why a JS dialer could not open a transport.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OpenError {
    /// `connect` handed back a transport that is already a live link.
    #[error("dialer returned an already registered transport")]
    AlreadyRegistered,

    /// `connect` rejected, or returned something that is not a transport.
    #[error("{}", js_message(.0))]
    Js(JsValue),
}

/// A thrown string, an error's `message`, or failing that the value itself.
fn js_message(error: &JsValue) -> String {
    error
        .as_string()
        .or_else(|| {
            js_sys::Reflect::get(error, &"message".into())
                .ok()
                .and_then(|message| message.as_string())
        })
        .unwrap_or_else(|| format!("{error:?}"))
}
