//! Where a Wasm node draws its random bytes: the platform RNG, or a function
//! passed as the `entropy` option.
//!
//! The platform RNG is `crypto.getRandomValues`, through `getrandom`. A
//! runtime without Web Crypto (React Native without a polyfill, some embedded
//! JS engines) must pass its own source, and a test can pass a seeded one to
//! make a node reproducible.

use js_sys::{Function, Promise, Uint8Array};
use subduction_crypto::entropy::{Entropy, OsEntropy};
use thiserror::Error;
use wasm_bindgen::{JsCast, JsValue};

/// Bytes the `entropy` option must fill at construction to be accepted.
const PROBE_LEN: u32 = 32;

/// Where a Wasm node draws its random bytes.
#[derive(Debug, Clone)]
pub enum WasmEntropy {
    /// The platform RNG: `crypto.getRandomValues`.
    Platform,

    /// The `entropy` option: a function that fills a `Uint8Array` in place.
    Js(Function),
}

impl WasmEntropy {
    /// The platform RNG, or `fill` once it has filled a probe array.
    ///
    /// Probing at construction turns a callback that cannot work into an
    /// error here, instead of a trap on the node's first random draw.
    ///
    /// # Errors
    ///
    /// Returns [`EntropyProbeError`] if `fill` throws, returns a promise, or
    /// leaves the probe array zeroed.
    pub fn from_option(fill: Option<Function>) -> Result<Self, EntropyProbeError> {
        let Some(fill) = fill else {
            return Ok(Self::Platform);
        };
        let probe = Uint8Array::new_with_length(PROBE_LEN);
        let returned = fill
            .call1(&JsValue::UNDEFINED, &probe)
            .map_err(|_| EntropyProbeError::Threw)?;
        if returned.is_instance_of::<Promise>() {
            return Err(EntropyProbeError::ReturnedPromise);
        }
        if probe.to_vec().iter().all(|&byte| byte == 0) {
            return Err(EntropyProbeError::LeftZeroed);
        }
        Ok(Self::Js(fill))
    }
}

impl Entropy for WasmEntropy {
    /// # Panics
    ///
    /// Panics if the platform RNG is unavailable, or if the `entropy`
    /// callback throws after passing its probe.
    #[allow(clippy::expect_used)]
    fn fill(&self, buf: &mut [u8]) {
        match self {
            Self::Platform => OsEntropy.fill(buf),
            Self::Js(fill) => {
                let len = u32::try_from(buf.len()).expect("a random draw fits in a Uint8Array");
                let array = Uint8Array::new_with_length(len);
                fill.call1(&JsValue::UNDEFINED, &array)
                    .expect("the `entropy` callback threw");
                array.copy_to(buf);
            }
        }
    }
}

/// Why the `entropy` option was rejected at construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Error)]
pub enum EntropyProbeError {
    /// The function threw.
    #[error("it threw")]
    Threw,

    /// The function returned a promise; it must fill the array synchronously.
    #[error("it returned a promise; it must fill the array synchronously")]
    ReturnedPromise,

    /// The function returned without filling the array.
    #[error("it left the array zeroed; it must fill the array it is given")]
    LeftZeroed,
}
