// Structural backends, exported by the wasm-bodge wrapper without a Wasm round
// trip. Only persist locally signed or previously verified envelopes: reloading
// through Rust checks encoding and blob agreement, not signatures again.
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
// Read each input field once, copying bytes before any mutation.
function inputs(tree, value, path) {
    return list(value, path).map(r => {
        const { head, signed, blob } = r;
        return { sedimentree_id: tree, digest: id(head), signed: bytes(signed), blob: bytes(blob) };
    });
}
function heads(value, path) {
    return list(value, path).map(id);
}
function output(value) {
    return { signed: bytes(value.signed), blob: bytes(value.blob) };
}
function save(tree, commits, fragments) {
    tree = id(tree);
    return [tree, inputs(tree, commits, 'commits'), inputs(tree, fragments, 'fragments')];
}
function lookup(tree, commits, fragments) {
    return [id(tree), heads(commits, 'commits'), heads(fragments, 'fragments')];
}

export function memoryStorage() {
    const ids = new Set();
    const commits = new Map();
    const fragments = new Map();
    const key = (tree, head) => `${tree}:${head}`;
    const all = (map, tree) => Array.from(map.values()).filter(r => r.sedimentree_id === tree);
    const get = (map, tree, hs) => hs.flatMap(h => {
        const r = map.get(key(tree, h));
        return r ? [output(r)] : [];
    });
    return {
        async saveRecords(tree, cs, fs) {
            // All reads/copies/validation precede any mutation.
            [tree, cs, fs] = save(tree, cs, fs);
            for (const r of cs) commits.set(key(tree, r.digest), r);
            for (const r of fs) fragments.set(key(tree, r.digest), r);
            ids.add(tree);
            return cs.length + fs.length;
        },
        async loadRecords(tree, cs, fs) {
            [tree, cs, fs] = lookup(tree, cs, fs);
            return { commits: get(commits, tree, cs), fragments: get(fragments, tree, fs) };
        },
        async loadAllRecords(tree) {
            tree = id(tree);
            return { commits: all(commits, tree).map(output), fragments: all(fragments, tree).map(output) };
        },
        async loadAllSigned(tree) {
            tree = id(tree);
            const signed = r => bytes(r.signed);
            return { commits: all(commits, tree).map(signed), fragments: all(fragments, tree).map(signed) };
        },
        async deleteRecords(tree, cs, fs) {
            [tree, cs, fs] = lookup(tree, cs, fs);
            for (const h of cs) commits.delete(key(tree, h));
            for (const h of fs) fragments.delete(key(tree, h));
        },
        async deleteSedimentree(tree) {
            tree = id(tree);
            for (const map of [commits, fragments]) {
                for (const r of all(map, tree)) map.delete(key(tree, r.digest));
            }
            ids.delete(tree);
        },
        async loadAllSedimentreeIds() { return [...ids]; },
        async containsSedimentreeId(tree) { return ids.has(id(tree)); },
    };
}

const ID_STORE = 'sedimentree_ids';
const INDEX = 'by_sedimentree_id';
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

export async function indexedDbStorage(factory, name) {
    if (!factory || typeof factory.open !== 'function') throw new TypeError('expected IDBFactory');
    if (name !== undefined && typeof name !== 'string') throw new TypeError('expected database name');
    const opening = factory.open(name ?? '@automerge/subduction/db', 1);
    opening.onupgradeneeded = () => {
        const db = opening.result;
        if (!db.objectStoreNames.contains(ID_STORE)) db.createObjectStore(ID_STORE);
        for (const name of ['commits', 'fragments']) {
            const store = db.objectStoreNames.contains(name)
                ? opening.transaction.objectStore(name)
                : db.createObjectStore(name, { keyPath: ['sedimentree_id', 'digest'] });
            if (!store.indexNames.contains(INDEX)) store.createIndex(INDEX, 'sedimentree_id');
        }
    };
    let db;
    try { db = await request(opening); }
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
    const STORES = ['commits', 'fragments'];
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
    // Version 1, store/index names, compound keys and byte fields are identical
    // to the previous Rust backend. No migration or re-encoding is necessary.
    // Every write is one readwrite transaction; IndexedDB commits transactions
    // with overlapping scopes in creation order, which gives saveRecords its
    // ordering contract.
    return {
        close() { closed = true; db.onversionchange = null; db.close(); },
        async saveRecords(tree, commits, fragments) {
            [tree, commits, fragments] = save(tree, commits, fragments);
            return transaction([ID_STORE, ...STORES], 'readwrite', tx => {
                for (const r of commits) tx.objectStore('commits').put(r);
                for (const r of fragments) tx.objectStore('fragments').put(r);
                tx.objectStore(ID_STORE).put(1, tree);
                return commits.length + fragments.length;
            });
        },
        async loadRecords(tree, commits, fragments) {
            [tree, commits, fragments] = lookup(tree, commits, fragments);
            return transaction(STORES, 'readonly', async tx => {
                const get = (storeName, hs) => Promise.all(hs.map(h => request(tx.objectStore(storeName).get([tree, h]))));
                const [cs, fs] = await Promise.all([get('commits', commits), get('fragments', fragments)]);
                const found = rows => rows.filter(r => r !== undefined).map(output);
                return { commits: found(cs), fragments: found(fs) };
            });
        },
        async loadAllRecords(tree) {
            tree = id(tree);
            return transaction(STORES, 'readonly', async tx => {
                const all = storeName => request(tx.objectStore(storeName).index(INDEX).getAll(tree));
                const [cs, fs] = await Promise.all([all('commits'), all('fragments')]);
                return { commits: cs.map(output), fragments: fs.map(output) };
            });
        },
        // Rows hold the envelope and the blob together, so this reads the same
        // rows as `loadAllRecords` and returns only the envelopes.
        async loadAllSigned(tree) {
            tree = id(tree);
            return transaction(STORES, 'readonly', async tx => {
                const all = storeName => request(tx.objectStore(storeName).index(INDEX).getAll(tree));
                const [cs, fs] = await Promise.all([all('commits'), all('fragments')]);
                const signed = r => bytes(r.signed);
                return { commits: cs.map(signed), fragments: fs.map(signed) };
            });
        },
        async deleteRecords(tree, commits, fragments) {
            [tree, commits, fragments] = lookup(tree, commits, fragments);
            await transaction(STORES, 'readwrite', tx => {
                for (const h of commits) tx.objectStore('commits').delete([tree, h]);
                for (const h of fragments) tx.objectStore('fragments').delete([tree, h]);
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
