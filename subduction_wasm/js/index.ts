// The package API: Rust owns protocol/lifecycle logic; JS owns built-in storage.
export * from '#wasm-bodge/bindings';

import { commitRecordDigest, fragmentRecordDigest, type SedimentreeStorage } from '#wasm-bodge/bindings';
import { memoryStorage, indexedDbStorage } from './storage.js';

/** Caller-owned in-memory storage. Records contain independently owned bytes. */
export function createMemoryStorage(): SedimentreeStorage {
    return memoryStorage() as SedimentreeStorage;
}

/** Open IndexedDB storage, upgrading a version-1 database in place. Close it
 * when no longer used. */
export async function createIndexedDbStorage(
    factory: IDBFactory,
    name?: string,
): Promise<SedimentreeStorage & { close(): void }> {
    const digests = { commits: commitRecordDigest, fragments: fragmentRecordDigest };
    return await indexedDbStorage(factory, name, digests) as SedimentreeStorage & { close(): void };
}
