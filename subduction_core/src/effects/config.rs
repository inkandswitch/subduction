//! The stock [`Effects`](super::Effects) implementation.
//!
//! [`Config`] carries no data. It only names one type per capability slot,
//! and each `Has*` impl bounds only its own slot.

use core::{fmt, marker::PhantomData};

use future_form::FutureForm;
use subduction_crypto::{
    entropy::{EntropySource, OsEntropySource},
    signer::Signer,
};

use super::{
    entropy::HasEntropySource, minimized_tree_store::HasMinimizedTreeStore,
    policy::HasStoragePolicy, signer::HasSigner, spawner::HasSpawner, storage::HasStorage,
    timer::HasTimer,
};
use crate::{
    minimized_tree_store::{MinimizedTreeStore, memory::MemoryMinimizedTreeStore},
    policy::storage::StoragePolicy,
    spawn::Spawn,
    storage::traits::Storage,
    timeout::Timeout,
};

/// The stock effects type, naming each component type.
///
/// Slots, in order: storage, policy, signer, timer, spawner, minimized tree
/// store, entropy. The tree store defaults to the in-process
/// [`MemoryMinimizedTreeStore`], and entropy to the platform's RNG
/// ([`OsEntropySource`]), which is an [`EntropySource`] only with the `getrandom`
/// feature; without it, name a source of your own.
pub struct Config<
    Store,
    Policy,
    Sign,
    Timer,
    Sp,
    Trees = MemoryMinimizedTreeStore,
    Ent = OsEntropySource,
>(
    #[allow(clippy::type_complexity)]
    PhantomData<fn() -> (Store, Policy, Sign, Timer, Sp, Trees, Ent)>,
);

impl<Async: FutureForm, Store, Policy, Sign, Timer, Sp, Trees: MinimizedTreeStore<Async>, Ent>
    HasMinimizedTreeStore<Async> for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    type MinimizedTreeStore = Trees;
}

impl<Async: FutureForm, Store, Policy: StoragePolicy<Async>, Sign, Timer, Sp, Trees, Ent>
    HasStoragePolicy<Async> for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    type FetchDisallowed = Policy::FetchDisallowed;
    type Policy = Policy;
    type PutDisallowed = Policy::PutDisallowed;
}

impl<Async: FutureForm, Store, Policy, Sign: Signer<Async>, Timer, Sp, Trees, Ent> HasSigner<Async>
    for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    type Signer = Sign;
}

impl<Async: FutureForm, Store, Policy, Sign, Timer, Sp: Spawn<Async> + Clone, Trees, Ent>
    HasSpawner<Async> for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    type Spawner = Sp;
}

impl<Async: FutureForm, Store: Storage<Async>, Policy, Sign, Timer, Sp, Trees, Ent>
    HasStorage<Async> for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    type Storage = Store;
    type StorageError = Store::Error;
}

impl<Async: FutureForm, Store, Policy, Sign, Timer: Timeout<Async> + Clone, Sp, Trees, Ent>
    HasTimer<Async> for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    type Timer = Timer;
}

impl<Store, Policy, Sign, Timer, Sp, Trees, Ent: EntropySource> HasEntropySource
    for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    type EntropySource = Ent;
}

// Manual impls: derives would demand the bound on every component type,
// though `Config` holds none of them.

impl<Store, Policy, Sign, Timer, Sp, Trees, Ent> Clone
    for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<Store, Policy, Sign, Timer, Sp, Trees, Ent> Copy
    for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
}

impl<Store, Policy, Sign, Timer, Sp, Trees, Ent> fmt::Debug
    for Config<Store, Policy, Sign, Timer, Sp, Trees, Ent>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Config")
    }
}
