//! # Subduction
//!
//! Subduction is a sync protocol for local-first applications built on [`Sedimentree`].
//!
//! ## Getting Started
//!
//! Use [`SubductionBuilder`] to construct a [`Subduction`] instance.
//! The builder tracks required fields at the type level — calling
//! [`build`] is a compile error until `signer`, `storage`, and
//! `spawner` have all been set.
//!
//! ```ignore
//! use subduction_core::subduction::builder::{Built, SubductionBuilder};
//!
//! // Required: signer (identity), storage + policy, and spawner.
//! // Everything else has sensible defaults.
//! let Built { subduction, listener, manager, .. } = SubductionBuilder::new()
//!     .signer(my_signer)
//!     .storage(my_storage, Arc::new(my_policy))
//!     .spawner(TokioSpawn)
//!     .build();
//!
//! // Spawn the background tasks
//! tokio::spawn(listener);
//! tokio::spawn(manager);
//!
//! // Connect to a peer and sync
//! let peer_id = connection.peer_id();
//! subduction.add_connection(connection).await?;
//! subduction.full_sync_with_peer(&peer_id, true, CallTimeout::Default).await;
//! ```
//!
//! ### Optional configuration
//!
//! ```ignore
//! let Built { subduction, listener, manager, .. } = SubductionBuilder::new()
//!     .signer(my_signer)
//!     .storage(my_storage, Arc::new(my_policy))
//!     .spawner(TokioSpawn)
//!     .timer(TokioTimeout)
//!     .discovery_id(DiscoveryId::new(b"sync.example.com"))
//!     .nonce_cache(NonceCache::new(Duration::from_secs(300)))
//!     .build::<Sendable, MyConnection>();
//! ```
//!
//! Built trees are kept in a
//! [`MinimizedTreeStore`](minimized_tree_store::MinimizedTreeStore), an
//! unbounded in-memory one by default. Bound it, or supply your own store:
//!
//! ```ignore
//! let Built { subduction, listener, manager, .. } = SubductionBuilder::new()
//!     .signer(my_signer)
//!     .storage(my_storage, Arc::new(my_policy))
//!     .spawner(WasmSpawn)
//!     .timer(JsTimeout)
//!     .minimized_tree_store(MemoryMinimizedTreeStore::with_capacity(1_024))
//!     .build::<Local, MyConnection>();
//! ```
//!
//! See the [`subduction`] module for the full **API guide** covering
//! naming conventions, API levels, and common patterns.
//!
//! ## Metadata validity
//!
//! Locally published commits and fragments must satisfy Sedimentree's
//! [wire-format limits](sedimentree_core#wire-format-validity). These limits
//! ensure that the metadata can be encoded; they do not establish that a
//! fragment correctly describes application history or is at the right depth.
//!
//! Methods accepting raw commit or fragment fields validate them before signing,
//! storing, or propagating them. Oversized sets return
//! [`WriteError::InvalidLooseCommit`](subduction::error::WriteError::InvalidLooseCommit)
//! or [`WriteError::InvalidFragment`](subduction::error::WriteError::InvalidFragment).
//! Raw batch methods validate the entire batch first: if any item exceeds a
//! limit, none of the batch is signed or written.
//!
//! Validation and persistence are separate steps. Once validation succeeds,
//! storage can still fail after writing some items on a non-transactional
//! backend; see [`Storage::save_batch`](storage::traits::Storage::save_batch).
//!
//! ## Modules
//!
//! - [`subduction`] — Main sync manager, builder, and API guide
//! - [`connection`] — Connection traits and handshake protocol
//! - [`handler`] — Message handler trait for dispatch extensibility
//! - [`policy`] — Authorization policies ([`ConnectionPolicy`], [`StoragePolicy`])
//! - [`storage`] — Storage capabilities ([`Fetcher`], [`Putter`], [`Destroyer`])
//! - [`peer`] — Peer identity ([`PeerId`])
//!
//! For cryptographic primitives ([`Signer`], [`Signed`]), see [`subduction_crypto`].
//!
//! [`Sedimentree`]: sedimentree_core::sedimentree::Sedimentree
//! [`SubductionBuilder`]: subduction::builder::SubductionBuilder
//! [`build`]: subduction::builder::SubductionBuilder::build
//! [`ConnectionPolicy`]: policy::ConnectionPolicy
//! [`StoragePolicy`]: policy::StoragePolicy
//! [`Fetcher`]: storage::fetcher::Fetcher
//! [`Putter`]: storage::putter::Putter
//! [`Destroyer`]: storage::destroyer::Destroyer
//! [`Signer`]: subduction_crypto::signer::Signer
//! [`Signed`]: subduction_crypto::signed::Signed
//! [`PeerId`]: peer::id::PeerId

#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(feature = "std")]
extern crate std;

extern crate alloc;

pub mod authenticated;
pub mod collections;
pub mod connection;
pub mod effects;
pub mod handler;
pub mod handshake;
pub mod minimized_tree_store;
pub mod multiplexer;
pub mod nonce_cache;
pub mod peer;
pub mod policy;
pub mod remote_heads;
pub mod spawn;
pub mod storage;
pub mod stored;
pub mod subduction;
pub mod timeout;
pub mod timestamp;
pub mod transport;

#[cfg(feature = "metrics")]
#[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
pub mod metrics;

#[cfg(any(test, feature = "test_utils"))]
#[cfg_attr(docsrs, doc(cfg(feature = "test_utils")))]
pub mod test_utils;
