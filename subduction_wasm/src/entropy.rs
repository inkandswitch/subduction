//! Where a Wasm node draws its random bytes: the platform RNG, or a function
//! passed as the `entropySource` option.
//!
//! The platform RNG is `crypto.getRandomValues`, through `getrandom`. A
//! runtime without Web Crypto (React Native without a polyfill, some embedded
//! JS engines) must pass its own source, and a test can pass a seeded one to
//! make a node reproducible.

use alloc::{format, string::String};

use js_sys::{Error as JsError, Function, Promise, Uint8Array};
use subduction_crypto::entropy::{EntropySource, OsEntropySource};
use thiserror::Error;
use wasm_bindgen::{JsCast, JsValue};

/// Bytes the `entropySource` option must fill at construction to be accepted.
const PROBE_LEN: u32 = 32;

/// Where a Wasm node draws its random bytes.
#[derive(Debug, Clone)]
pub enum WasmEntropySource {
    /// The platform RNG: `crypto.getRandomValues`.
    Platform,

    /// The `entropySource` option: a function that fills a `Uint8Array` in place.
    Js(Function),
}

impl WasmEntropySource {
    /// The platform RNG, or `fill` once it has filled a probe array.
    ///
    /// Probing at construction turns a callback that cannot work into an
    /// error here, instead of a trap on the node's first random draw.
    ///
    /// # Errors
    ///
    /// Returns [`EntropySourceProbeError`] if `fill` throws, returns a promise, or
    /// leaves the probe array zeroed.
    pub fn from_option(fill: Option<Function>) -> Result<Self, EntropySourceProbeError> {
        let Some(fill) = fill else {
            return Ok(Self::Platform);
        };
        let probe = Uint8Array::new_with_length(PROBE_LEN);
        let returned = fill.call1(&JsValue::UNDEFINED, &probe).map_err(|thrown| {
            EntropySourceProbeError::Threw {
                message: describe(&thrown),
            }
        })?;
        if returned.is_instance_of::<Promise>() {
            return Err(EntropySourceProbeError::ReturnedPromise);
        }
        if probe.to_vec().iter().all(|&byte| byte == 0) {
            return Err(EntropySourceProbeError::LeftZeroed);
        }
        Ok(Self::Js(fill))
    }
}

impl EntropySource for WasmEntropySource {
    /// # Panics
    ///
    /// Panics if the platform RNG is unavailable, or if the `entropySource`
    /// callback throws after passing its probe.
    #[allow(clippy::expect_used)]
    fn fill(&self, buf: &mut [u8]) {
        match self {
            Self::Platform => OsEntropySource.fill(buf),
            Self::Js(fill) => {
                let len = u32::try_from(buf.len()).expect("a random draw fits in a Uint8Array");
                let array = Uint8Array::new_with_length(len);
                fill.call1(&JsValue::UNDEFINED, &array)
                    .expect("the `entropySource` callback threw");
                array.copy_to(buf);
            }
        }
    }
}

/// Why the `entropySource` option was rejected at construction.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Error)]
pub enum EntropySourceProbeError {
    /// The function threw when asked to fill a probe array.
    #[error("the `entropySource` function threw when asked to fill an array: {message}")]
    Threw {
        /// What it threw: an `Error`'s message, or the thrown value itself.
        message: String,
    },

    /// The function returned a promise. It must fill the array before it
    /// returns, because the node draws random bytes synchronously.
    #[error(
        "the `entropySource` function returned a promise; it must fill the array before returning"
    )]
    ReturnedPromise,

    /// The function returned without writing to the array it was given.
    #[error("the `entropySource` function returned without filling the array it was given")]
    LeftZeroed,
}

/// A thrown JS value as text: an `Error`'s message, a thrown string as is,
/// and anything else as its debug form.
fn describe(thrown: &JsValue) -> String {
    thrown
        .dyn_ref::<JsError>()
        .map(|error| String::from(error.message()))
        .or_else(|| thrown.as_string())
        .unwrap_or_else(|| format!("{thrown:?}"))
}
