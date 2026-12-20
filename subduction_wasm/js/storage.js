// Structural backends, exported by the wasm-bodge wrapper without a Wasm round
// trip (only upgrading an old IndexedDB database calls into Wasm). Only persist locally signed or previously verified envelopes: reloading
// through Rust checks encoding, and blob agreement whenever the blob is loaded,
// but not signatures again.
//
// These local-realm intrinsic getters work on foreign-realm typed arrays because
// they inspect internal slots, not the receiver's prototype or instanceof. Calling
// them directly also bypasses user-defined buffer/offset/length/tag getters.
const typedArray = Object.getPrototypeOf(Uint8Array.prototype);
const getBuffer = Object.getOwnPropertyDescriptor(typedArray, 'buffer').get;
const getOffset = Object.getOwnPropertyDescriptor(typedArray, 'byteOffset').get;
const getLength = Object.getOwnPropertyDescriptor(typedArray, 'byteLength').get;
const getTag = Object.getOwnPropertyDescriptor(typedArray, Symbol.toStringTag).get;
const arrayBufferLength = Object.getOwnPropertyDescriptor(ArrayBuffer.prototype, 'byteLength').get;

function id(value) {
    if (typeof value !== 'string' || !/^[0-9a-fA-F]{64}$/.test(value)) {
        throw new TypeError('id: expected 64 hex characters');
    }
    return value.toLowerCase();
}
function bytes(value) {
    if (getTag.call(value) !== 'Uint8Array') throw new TypeError('expected Uint8Array');
    const buffer = getBuffer.call(value);
    // Require ordinary ArrayBuffer backing. In an unmodified JS environment the
    // intrinsic typed-array buffer getter above can only return ArrayBuffer or
    // SharedArrayBuffer. Detached ArrayBuffers pass this check but fail when we
    // construct the view below; do not relabel that failure as shared memory.
    try { arrayBufferLength.call(buffer); }
    catch { throw new TypeError('expected ordinary ArrayBuffer backing (shared-memory buffers are not supported)'); }
    return new Uint8Array(new Uint8Array(buffer, getOffset.call(value), getLength.call(value)));
}
function list(value, path) {
    if (!Array.isArray(value)) throw new TypeError(`${path}: expected an array`);
    return value;
}
function kinds(value, path) {
    if (value === null || typeof value !== 'object') throw new TypeError(`${path}: expected an object`);
    const { commits, fragments } = value;
    return [commits, fragments];
}
// Read each input field once, copying bytes before any mutation.
function inputs(tree, value, path) {
    return list(value, path).map(r => {
        const { head, digest, signed, blob } = r;
        return { sedimentree_id: tree, head: id(head), digest: id(digest), signed: bytes(signed), blob: bytes(blob) };
    });
}
function heads(value, path) {
    return list(value, path).map(id);
}
function output(value) {
    return { signed: bytes(value.signed), blob: bytes(value.blob) };
}
function save(tree, records) {
    tree = id(tree);
    const [commits, fragments] = kinds(records, 'records');
    return [tree, inputs(tree, commits, 'commits'), inputs(tree, fragments, 'fragments')];
}
function lookup(tree, ids) {
    const [commits, fragments] = kinds(ids, 'ids');
    return [id(tree), heads(commits, 'commits'), heads(fragments, 'fragments')];
}

// Mirrors `MAX_PAYLOADS_PER_HEAD` in `subduction_core::storage::traits`.
const MAX_PAYLOADS_PER_HEAD = 4;

// Rows grouped by head, each group in input order.
function byHead(rows) {
    const groups = new Map();
    for (const r of rows) {
        const group = groups.get(r.head);
        if (group) group.push(r); else groups.set(r.head, [r]);
    }
    return groups;
}
// The first stored of one head's rows.
function first(rows) {
    return rows.reduce((a, b) => (b.order < a.order ? b : a));
}
function firsts(rows) {
    return [...byHead(rows).values()].map(first);
}
// The rows to add to one head that already stores `stored`: new digests, in
// input order, up to the cap, numbered after the stored rows.
function additions(stored, incoming) {
    const kept = new Set(stored.map(r => r.digest));
    let order = stored.reduce((next, r) => Math.max(next, r.order + 1), 0);
    const out = [];
    for (const r of incoming) {
        if (kept.size >= MAX_PAYLOADS_PER_HEAD) break;
        if (kept.has(r.digest)) continue;
        kept.add(r.digest);
        out.push({ ...r, order: order++ });
    }
    return out;
}

export function memoryStorage() {
    const ids = new Set();
    // `tree:head` → that head's rows, in the order they were stored.
    const stores = { commits: new Map(), fragments: new Map() };
    const key = (tree, head) => `${tree}:${head}`;
    const add = (map, tree, rows) => {
        for (const [head, incoming] of byHead(rows)) {
            const stored = map.get(key(tree, head)) ?? [];
            map.set(key(tree, head), stored.concat(additions(stored, incoming)));
        }
    };
    const all = (map, tree) => Array.from(map.values()).filter(rows => rows[0].sedimentree_id === tree).map(first);
    const get = (map, tree, hs) => hs.flatMap(h => {
        const rows = map.get(key(tree, h));
        return rows ? [output(first(rows))] : [];
    });
    return {
        async saveRecords(tree, records) {
            // All reads/copies/validation precede any mutation.
            const [t, cs, fs] = save(tree, records);
            if (cs.length + fs.length === 0) return;
            add(stores.commits, t, cs);
            add(stores.fragments, t, fs);
            ids.add(t);
        },
        async loadRecords(tree, records) {
            const [t, cs, fs] = lookup(tree, records);
            return { commits: get(stores.commits, t, cs), fragments: get(stores.fragments, t, fs) };
        },
        async loadAllRecords(tree) {
            tree = id(tree);
            return { commits: all(stores.commits, tree).map(output), fragments: all(stores.fragments, tree).map(output) };
        },
        async loadAllRecordMetas(tree) {
            tree = id(tree);
            const signed = r => bytes(r.signed);
            return { commits: all(stores.commits, tree).map(signed), fragments: all(stores.fragments, tree).map(signed) };
        },
        async deleteSedimentree(tree) {
            tree = id(tree);
            for (const map of Object.values(stores)) {
                for (const [k, rows] of map) if (rows[0].sedimentree_id === tree) map.delete(k);
            }
            ids.delete(tree);
        },
        async loadAllSedimentreeIds() { return [...ids]; },
        async containsSedimentreeId(tree) { return ids.has(id(tree)); },
    };
}

const VERSION = 2;
const ID_STORE = 'sedimentree_ids';
const STORES = ['commits', 'fragments'];
const INDEX = 'by_sedimentree_id';
const HEAD_INDEX = 'by_head';
function request(req) {
    return new Promise((resolve, reject) => {
        req.onsuccess = () => { req.onsuccess = req.onerror = null; resolve(req.result); };
        req.onerror = () => { req.onsuccess = req.onerror = null; reject(req.error); };
    });
}
function completed(tx) {
    return new Promise((resolve, reject) => {
        const clean = () => { tx.oncomplete = tx.onabort = tx.onerror = null; };
        tx.oncomplete = () => { clean(); resolve(); };
        tx.onabort = () => { clean(); reject(tx.error ?? new Error('IndexedDB transaction aborted')); };
        // Abort is the terminal error event. Do not suppress the default abort.
        tx.onerror = () => {};
    });
}
function createRecordStore(db, name) {
    const store = db.createObjectStore(name, { keyPath: ['sedimentree_id', 'head', 'digest'] });
    store.createIndex(INDEX, 'sedimentree_id');
    store.createIndex(HEAD_INDEX, ['sedimentree_id', 'head']);
}

// Version 1 keyed each record by `[tree, head]` (in a field named `digest`)
// and kept one per head. Rekey each as the first stored for its head, with
// the canonical digest of its signed envelope. A record whose digest can't
// be computed aborts the upgrade, leaving version 1 as it was.
function migrateRecordStore(db, tx, name, digestOf, fail) {
    const read = tx.objectStore(name).getAll();
    read.onsuccess = () => {
        try {
            const rows = read.result.map(r => ({
                sedimentree_id: r.sedimentree_id,
                head: r.digest,
                digest: digestOf(r.signed),
                order: 0,
                signed: r.signed,
                blob: r.blob,
            }));
            db.deleteObjectStore(name);
            createRecordStore(db, name);
            const store = tx.objectStore(name);
            for (const r of rows) store.add(r);
        } catch (error) {
            fail(error);
        }
    };
}

// `digests` computes each kind's canonical record digest from a signed
// envelope, for the version 1 migration.
export async function indexedDbStorage(factory, name, digests) {
    if (!factory || typeof factory.open !== 'function') throw new TypeError('expected IDBFactory');
    if (name !== undefined && typeof name !== 'string') throw new TypeError('expected database name');
    const opening = factory.open(name ?? '@automerge/subduction/db', VERSION);
    let migrationError;
    opening.onupgradeneeded = event => {
        const db = opening.result;
        const tx = opening.transaction;
        const fail = error => {
            migrationError ??= error;
            try { tx.abort(); } catch { /* already finished */ }
        };
        if (!db.objectStoreNames.contains(ID_STORE)) db.createObjectStore(ID_STORE);
        for (const store of STORES) {
            if (!db.objectStoreNames.contains(store)) createRecordStore(db, store);
            else if (event.oldVersion < 2) migrateRecordStore(db, tx, store, digests[store], fail);
        }
    };
    let db;
    try { db = await request(opening); }
    catch (error) { throw migrationError ?? error; }
    finally { opening.onupgradeneeded = null; }
    db.onversionchange = () => db.close();
    let closed = false;
    async function transaction(stores, mode, run) {
        if (closed) throw new Error('IndexedDB storage is closed');
        const tx = db.transaction(stores, mode);
        const done = completed(tx);
        try {
            const result = await run(tx);
            await done;
            return result;
        } catch (error) {
            try { tx.abort(); } catch { /* already finished */ }
            await done.catch(() => {});
            throw error;
        }
    }
    function deleteAll(tx, storeName, tree) {
        return new Promise((resolve, reject) => {
            const cursor = tx.objectStore(storeName).index(INDEX).openCursor(tree);
            cursor.onerror = () => reject(cursor.error);
            cursor.onsuccess = () => {
                const next = cursor.result;
                if (!next) { cursor.onsuccess = cursor.onerror = null; resolve(); return; }
                next.delete(); next.continue();
            };
        });
    }
    // Add each head's new rows after reading what it stores, in the same
    // transaction: readwrite transactions on the same stores never overlap,
    // across tabs too, so "first stored" and the cap are exact.
    async function addAll(store, tree, rows) {
        await Promise.all([...byHead(rows)].map(async ([head, incoming]) => {
            const stored = await request(store.index(HEAD_INDEX).getAll([tree, head]));
            for (const r of additions(stored, incoming)) store.add(r);
        }));
    }
    const allRows = (tx, storeName, tree) => request(tx.objectStore(storeName).index(INDEX).getAll(tree));
    // Every write is one readwrite transaction; IndexedDB commits transactions
    // with overlapping scopes in creation order, which gives saveRecords its
    // ordering contract.
    return {
        close() { closed = true; db.onversionchange = null; db.close(); },
        async saveRecords(tree, records) {
            const [t, commits, fragments] = save(tree, records);
            if (commits.length + fragments.length === 0) return;
            await transaction([ID_STORE, ...STORES], 'readwrite', async tx => {
                await Promise.all([
                    addAll(tx.objectStore('commits'), t, commits),
                    addAll(tx.objectStore('fragments'), t, fragments),
                ]);
                tx.objectStore(ID_STORE).put(1, t);
            });
        },
        async loadRecords(tree, records) {
            const [t, commits, fragments] = lookup(tree, records);
            return transaction(STORES, 'readonly', async tx => {
                const get = (storeName, hs) => Promise.all(hs.map(h => request(tx.objectStore(storeName).index(HEAD_INDEX).getAll([t, h]))));
                const [cs, fs] = await Promise.all([get('commits', commits), get('fragments', fragments)]);
                const found = groups => groups.filter(rows => rows.length > 0).map(rows => output(first(rows)));
                return { commits: found(cs), fragments: found(fs) };
            });
        },
        async loadAllRecords(tree) {
            tree = id(tree);
            return transaction(STORES, 'readonly', async tx => {
                const [cs, fs] = await Promise.all(STORES.map(storeName => allRows(tx, storeName, tree)));
                return { commits: firsts(cs).map(output), fragments: firsts(fs).map(output) };
            });
        },
        // Rows hold the envelope and the blob together, so this reads the same
        // rows as `loadAllRecords` and returns only the envelopes.
        async loadAllRecordMetas(tree) {
            tree = id(tree);
            return transaction(STORES, 'readonly', async tx => {
                const [cs, fs] = await Promise.all(STORES.map(storeName => allRows(tx, storeName, tree)));
                const signed = r => bytes(r.signed);
                return { commits: firsts(cs).map(signed), fragments: firsts(fs).map(signed) };
            });
        },
        async deleteSedimentree(tree) {
            tree = id(tree);
            await transaction([ID_STORE, ...STORES], 'readwrite', async tx => {
                tx.objectStore(ID_STORE).delete(tree);
                await Promise.all(STORES.map(storeName => deleteAll(tx, storeName, tree)));
            });
        },
        async loadAllSedimentreeIds() {
            return transaction([ID_STORE], 'readonly', async tx => (await request(tx.objectStore(ID_STORE).getAllKeys())).map(id));
        },
        async containsSedimentreeId(tree) {
            tree = id(tree);
            return transaction([ID_STORE], 'readonly', async tx => (await request(tx.objectStore(ID_STORE).count(tree))) !== 0);
        },
    };
}
