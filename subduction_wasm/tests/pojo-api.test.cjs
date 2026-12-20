// Run against the built wasm-bodge package (Rust bindings + JS storage wrapper).
// scripts/test-pojo-api.sh rebuilds it before running these tests.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { resolve } = require('node:path');
const wasm = require(resolve(process.env.POJO_WASM_PATH ?? resolve(__dirname, '../dist/wrapper/cjs/node.cjs')));
const { indexedDB } = require('../node_modules/fake-indexeddb');
const { Subduction, createMemorySigner, createMemoryStorage, createIndexedDbStorage } = wasm;
const id = n => n.toString(16).padStart(2, '0').repeat(32);
const input = (n = 2) => ({ head: id(n), parents: [], blob: Uint8Array.of(n, 9) });
const deadline = promise => Promise.race([promise, new Promise((_, reject) => {
    const timer = setTimeout(() => reject(new Error('test timed out')), 5000);
    timer.unref();
})]);
function node(t, options = {}) {
    const n = new Subduction({ signer: createMemorySigner(), storage: createMemoryStorage(), ...options });
    t.after(async () => { try { await n.close(); } finally { n.free(); } });
    return n;
}
async function metadataFor(t, blob) {
    const fixture = node(t);
    await fixture.add(id(1), { commits: [{ ...input(), blob }] });
    return (await fixture.getCommits(id(1)))[0];
}
function plain(value) {
    if (value == null || typeof value !== 'object' || value instanceof Uint8Array) return;
    assert.equal(Object.getPrototypeOf(value), Array.isArray(value) ? Array.prototype : Object.prototype);
    assert.equal(value.free, undefined);
    for (const child of Object.values(value)) plain(child);
}

// The generated module must not leak private implementation classes.
test('only Subduction is exported as a library class', () => {
    const classes = Object.entries(wasm).filter(([, value]) => typeof value === 'function' && /^class\s/.test(Function.prototype.toString.call(value)));
    assert.deepEqual(classes.map(([name]) => name), ['Subduction']);
    for (const name of ['CommitId', 'Fragment', 'MemoryStorage', 'MemorySigner', 'AuthenticatedTransport', 'StoredUpdatesDriver']) {
        assert.equal(wasm[name], undefined);
    }
    // Keep the explicit public declaration in sync with generated bindings.
    const declaration = require('node:fs').readFileSync(resolve(__dirname, '../src/api.d.ts'), 'utf8');
    const body = declaration.split('export class Subduction {')[1].split('\n}')[0];
    for (const match of body.matchAll(/^\s*(static )?(\w+)\(/gm)) {
        const [, isStatic, name] = match;
        if (name !== 'constructor') assert.equal(typeof (isStatic ? Subduction : Subduction.prototype)[name], 'function', name);
    }
});

test('raw mixed batches, signed storage records and streams are recursively plain', async t => {
    const storage = createMemoryStorage();
    const save = storage.saveRecords;
    storage.saveRecords = async (tree, records) => {
        assert.equal(tree, id(171)); plain(records);
        const { commits, fragments } = records;
        assert.equal(commits[0].head, id(2));
        assert.match(commits[0].digest, /^[0-9a-f]{64}$/);
        assert.notEqual(commits[0].digest, commits[0].head);
        assert.ok(commits[0].signed instanceof Uint8Array);
        assert.ok(fragments[0].signed instanceof Uint8Array);
        return save(tree, records);
    };
    const n = node(t, { storage });
    await n.add(id(171).toUpperCase(), {
        commits: [input()],
        fragments: [{ head: id(3), boundary: [id(2)], checkpoints: ['AB'.repeat(12)], blob: Uint8Array.of(4) }],
    });
    const commits = await n.getCommits(id(171));
    const fragments = await n.getFragments(id(171));
    plain(commits); plain(fragments);
    assert.equal(commits[0].head, id(2));
    assert.equal(commits[0].blobMeta.sizeBytes, 2n);
    assert.deepEqual(fragments[0].checkpoints, ['ab'.repeat(12)]);
    const { commits: [stored] } = await storage.loadRecords(id(171), { commits: [id(2)], fragments: [] });
    plain(stored);
    assert.ok(stored.signed instanceof Uint8Array);
    const reloaded = node(t, { storage });
    assert.deepEqual(await reloaded.getCommits(id(171)), commits);
    assert.deepEqual(await reloaded.getFragments(id(171)), fragments);
    const events = n.loadAndWatch(id(171));
    let count = 0;
    for await (const event of events) {
        plain(event);
        if (event.type === 'storageChecked') break;
        count++;
    }
    assert.ok(count > 0);
    await n.close();
    assert.equal(commits[0].head, id(2)); // no lifetime tied to Wasm/node
    assert.deepEqual(stored.blob, Uint8Array.of(2, 9));
});

test('arguments are captured before any async work and frozen input is optional', async t => {
    const n = node(t);
    const commit = input();
    const batch = { commits: [commit], fragments: [] };
    const pending = n.add(id(1), batch);
    commit.head = id(8); commit.parents.push(id(9)); commit.blob.fill(0);
    batch.commits.length = 0;
    await pending;
    const [saved] = await n.getCommits(id(1));
    assert.equal(saved.head, id(2)); assert.deepEqual(saved.parents, []);
    assert.deepEqual(await n.getBlobs(id(1)), [Uint8Array.of(2, 9)]);
    await n.add(id(1), { commits: [Object.freeze({ ...input(3), parents: Object.freeze([]) })] });
});

test('all batch validation precedes signing/writing and errors identify field paths', async t => {
    const signer = createMemorySigner();
    let signed = 0, written = 0;
    const storage = createMemoryStorage();
    const save = storage.saveRecords;
    storage.saveRecords = (...args) => { written++; return save(...args); };
    const n = node(t, { storage, signer: { verifyingKey: () => signer.verifyingKey(), sign: bytes => { signed++; return signer.sign(bytes); } } });
    await assert.rejects(n.add(id(1), { commits: [input(), { ...input(3), head: 'zz'.repeat(32) }] }), /commits\[1\].head/);
    assert.equal(signed, 0); assert.equal(written, 0);
    for (const bad of ['', '0x' + id(1), ' ' + id(1), 'é'.repeat(32)]) {
        await assert.rejects(n.add(bad, { commits: [input()] }), /64 hex characters/);
    }
    await assert.rejects(n.add(id(1), { fragments: [{ head: id(3), boundary: [], checkpoints: [id(4)], blob: Uint8Array.of(1) }] }), /checkpoints\[0\]/);
    await assert.rejects(n.add(id(1), { commits: [{ ...input(), blob: [1, 2] }] }), /Uint8Array/);
    await assert.rejects(n.add(id(1), { commits: [{ ...input(), blob: new Uint8Array(new SharedArrayBuffer(2)) }] }), /shared-memory/);
    await assert.rejects(n.fetchBlobs(id(1), { timeoutMilliseconds: NaN }), /u32 integer/);
    await assert.rejects(n.syncWithAllPeers(id(1), { subscribe: 'yes' }), /boolean/);
    const metadata = await metadataFor(t, input().blob);
    const mismatched = { ...metadata, head: id(3), blobMeta: { ...metadata.blobMeta, sizeBytes: 99n } };
    await assert.rejects(n.add(id(1), { commits: [input(), { metadata: mismatched, blob: input().blob }] }), /blob does not match/);
    assert.equal(signed, 0); assert.equal(written, 0);
});

test('count limits apply after deduplication', async t => {
    const n = node(t);
    await n.add(id(1), { commits: [{ ...input(), parents: Array(300).fill(id(4)) }] });
    const parents = Array.from({length: 256}, (_, i) => i.toString(16).padStart(64, '0'));
    await assert.rejects(n.add(id(1), { commits: [{ ...input(3), parents }] }), /255/);
});

test('built records validate metadata and tree identity in the same batch API', async t => {
    const n = node(t);
    const blob = Uint8Array.of(1, 2);
    const metadata = await metadataFor(t, blob);
    await n.add(id(1), { commits: [{ metadata, blob }] });
    await assert.rejects(n.add(id(3), { commits: [{ metadata, blob }] }), /different sedimentree/);
    await assert.rejects(n.add(id(1), { commits: [{ metadata, blob: Uint8Array.of(9) }] }), /does not match/);
    const other = node(t);
    await other.add(id(1), { commits: [{ metadata, blob }] });
    assert.deepEqual(await other.getHeads(id(1)), [id(2)]);
    await other.add(id(1), {});
});

test('callback storage failures retain their cause and corrupt blobs are rejected', async t => {
    const storage = createMemoryStorage();
    const n = node(t, { storage });
    await n.add(id(1), { commits: [input()] });
    const { commits: [stored] } = await storage.loadRecords(id(1), { commits: [id(2)], fragments: [] });
    const cause = new Error('backend failure');
    const loadAllRecordMetas = storage.loadAllRecordMetas;
    storage.loadAllRecordMetas = () => { throw cause; };
    // A fresh node has no resident metadata and must hydrate through the callback.
    const other = node(t, { storage });
    await assert.rejects(other.getHeads(id(1)), error => error.name === 'SedimentreeStorageError' && error.cause === cause);
    storage.loadAllRecordMetas = loadAllRecordMetas;
    // Blob reads go through `loadAllRecords`, which checks each blob against its metadata.
    storage.loadAllRecords = async () => ({ commits: [{ signed: stored.signed, blob: Uint8Array.of(99) }], fragments: [] });
    const third = node(t, { storage });
    await assert.rejects(third.getBlobs(id(1)), error => error.name === 'SedimentreeStorageError');
});

test('link, hex policies, result keys and live streams work without value wrappers', async t => {
    const checked = [];
    const policy = {
        async authorizeConnect(peer) { assert.match(peer, /^[0-9a-f]{64}$/); checked.push(peer); },
        async authorizeFetch(peer, tree) { assert.equal(typeof peer, 'string'); assert.equal(typeof tree, 'string'); },
        async authorizePut(requestor, author, tree) { [requestor, author, tree].forEach(x => assert.equal(typeof x, 'string')); },
        async filterAuthorizedFetch(peer, ids) { return ids.map(id => id.toUpperCase()); },
    };
    const a = node(t, { policy }), b = node(t, { policy });
    await deadline(Subduction.link(a, b));
    await a.add(id(1), { commits: [input()] });
    const result = await deadline(a.syncWithAllPeers(id(1)));
    plain(result);
    assert.equal(Object.keys(result).length, 1);
    assert.equal(typeof result[Object.keys(result)[0]].success, 'boolean');
    const stream = b.loadAndWatch(id(1));
    try {
        for (;;) { const { value } = await deadline(stream.next()); if (value.type === 'commit') { assert.equal(value.metadata.head, id(2)); break; } }
    } finally { stream.close(); }
    assert.equal(checked.length, 2);
});

test('peer snapshots are complete plain objects and synced follows accepted data', async t => {
    const a = node(t), b = node(t);
    const stream = a.loadAndWatch(id(1));
    const next = async () => {
        const result = await deadline(stream.next());
        assert.equal(result.done, false);
        plain(result.value);
        return result.value;
    };
    try {
        assert.deepEqual(await next(), { type: 'storageChecked' });
        assert.deepEqual(await next(), { type: 'peerStates', peers: [] });
        await b.add(id(1), { commits: [input()] });
        await deadline(Subduction.link(a, b));
        const syncing = await next();
        assert.equal(syncing.type, 'peerStates');
        assert.equal(syncing.peers.length, 1);
        const peerId = syncing.peers[0].peerId;
        assert.match(peerId, /^[0-9a-f]{64}$/);
        assert.deepEqual(syncing.peers[0].status, { state: 'syncing' });
        const commit = await next();
        assert.equal(commit.type, 'commit');
        assert.equal(commit.metadata.head, id(2));
        const synced = await next();
        assert.deepEqual(synced, { type: 'peerStates', peers: [{ peerId, status: { state: 'synced' } }] });
        assert.ok(synced.peers.every(p => p.status.state === 'synced'));
        await a.disconnectFromPeer(peerId);
        assert.deepEqual(await next(), { type: 'peerStates', peers: [] });
        assert.deepEqual(syncing.peers[0].status, { state: 'syncing' }, 'old snapshots remain independent');
    } finally { stream.close(); }
});

test('custom structural transports authenticate known peers and clean up mismatches', async t => {
    const signerA = createMemorySigner(), signerB = createMemorySigner();
    const a = node(t, { signer: signerA }), b = node(t, { signer: signerB });
    const channel = new MessageChannel();
    const ta = wasm.makeMessagePortTransport(channel.port1), tb = wasm.makeMessagePortTransport(channel.port2);
    assert.equal(Object.getPrototypeOf(ta), Object.prototype);
    const peers = await deadline(Promise.all([
        a.connectTransport(ta, { expectedPeerId: signerB.peerId() }),
        b.acceptTransport(tb, { expectedPeerId: signerA.peerId() }),
    ]));
    assert.deepEqual(peers, [signerB.peerId(), signerA.peerId()]);
});

function dialStatus(handle, predicate) {
    let unsubscribe;
    const status = new Promise(resolve => {
        unsubscribe = handle.subscribe(value => { if (predicate(value)) resolve(value); });
    });
    return deadline(status).finally(() => unsubscribe());
}

test('managed dial waits through backoff and can recover in the background', async t => {
    const signerB = createMemorySigner();
    const a = node(t), b = node(t, { signer: signerB });
    let opens = 0;
    const admissions = [];
    const wires = [];
    const dial = a.dial({
        async connect(signal) {
            assert.equal(signal.aborted, false);
            if (++opens === 1) throw new Error('offline');
            const channel = new MessageChannel();
            const outgoing = wasm.makeMessagePortTransport(channel.port1);
            const incoming = wasm.makeMessagePortTransport(channel.port2);
            wires.push(outgoing, incoming);
            admissions.push(b.acceptTransport(incoming, { serviceName: 'dial-test' }).catch(error => error));
            return outgoing;
        },
    }, { retry: { initialDelayMilliseconds: 10_000, maxDelayMilliseconds: 10_000 }, audience: { serviceName: 'dial-test' }, settleAfterMilliseconds: 300 });
    try {
        assert.equal(opens, 0, 'admission does not invoke JS inline');
        assert.equal(dial.status.blocksLookupSettlement, true);
        const failed = await dialStatus(dial, s => s.state === 'backoff');
        assert.equal(failed.lastFailure, 'offline');
        assert.equal(failed.blocksLookupSettlement, true);
        dial.retryNow();
        const connected = await dialStatus(dial, s => s.state === 'connected');
        assert.equal(connected.peerId, signerB.peerId());
        assert.equal(connected.blocksLookupSettlement, false);
        await Promise.all(admissions);

        // Closing the old structural transport wakes its native receive loop.
        await Promise.all(wires.map(wire => wire.disconnect()));
        const recovering = await dialStatus(dial, s => s.state === 'backoff');
        assert.equal(recovering.blocksLookupSettlement, true);
        await dialStatus(dial, s => !s.blocksLookupSettlement);
        assert.equal(dial.status.state, 'backoff');
        assert.equal(dial.status.blocksLookupSettlement, false);
        dial.retryNow();
        await dialStatus(dial, s => s.state === 'connected');
        assert.equal(opens, 3);
    } finally {
        await deadline(dial.close());
        await Promise.all(wires.map(wire => wire.disconnect()));
    }
});

test('each managed registration onboards ephemeral topics without a status subscriber', async t => {
    const signer = createMemorySigner(), topic = id(66), received = new Set();
    const a = node(t, { onEphemeral: (_topic, _peer, bytes) => received.add(bytes[0]) });
    await a.subscribeEphemeral([topic]);
    // A restarted server keeps its identity but has no subscriptions carried over.
    const servers = [node(t, { signer }), node(t, { signer })];
    const accepted = servers.map(() => Promise.withResolvers());
    const wires = [];
    const handle = a.dial({ async connect() {
        const i = wires.length;
        const { port1, port2 } = new MessageChannel();
        const outgoing = wasm.makeMessagePortTransport(port1);
        wires.push(outgoing);
        servers[i].acceptTransport(wasm.makeMessagePortTransport(port2), { serviceName: 'topics' })
            .then(accepted[i].resolve, accepted[i].reject);
        return outgoing;
    } }, { audience: { serviceName: 'topics' }, retry: { initialDelayMilliseconds: 10 } });
    try {
        for (const [i, server] of servers.entries()) {
            await deadline(accepted[i].promise);
            // Subscribing has no acknowledgement. Publish until the remote has
            // processed the registration hook, without polling dial status.
            for (let n = 0; n < 100 && !received.has(i); n++) {
                await server.publishEphemeral(topic, Uint8Array.of(i));
                await new Promise(resolve => setTimeout(resolve, 10));
            }
            assert.ok(received.has(i), `registration ${i} did not subscribe`);
            if (i === 0) await wires[i].disconnect();
        }
    } finally { await deadline(handle.close()); }
});

test('timed-out and cancelled JS dialers close transports returned late', async t => {
    const a = node(t);
    for (const cancel of [false, true]) {
        let publish, release;
        const opening = new Promise(resolve => { publish = resolve; });
        const late = new Promise(resolve => { release = resolve; });
        const handle = a.dial({ connect(signal) { publish(signal); return late; } }, {
            audience: { serviceName: 'late' }, attemptTimeoutMilliseconds: cancel ? 10_000 : 35,
            settleAfterMilliseconds: 1000,
        });
        const signal = await deadline(opening);
        if (cancel) await deadline(handle.close());
        const closed = await dialStatus(handle, s => s.state === 'closed');
        if (!cancel) assert.match(closed.lastFailure, /timed out/);
        assert.equal(closed.blocksLookupSettlement, false);
        assert.equal(signal.aborted, true);
        let count = 0, disposed;
        const cleaned = new Promise(resolve => { disposed = resolve; });
        release({ async disconnect() { count++; disposed(); } });
        await deadline(cleaned);
        assert.equal(count, 1);
        assert.deepEqual(await a.getConnectedPeerIds(), []);
    }
});

test('the dial attempt deadline includes authentication and cleans up an opened wire', async t => {
    const a = node(t);
    let disconnected = 0;
    let sent = false;
    const dial = a.dial({
        async connect() {
            return {
                async sendBytes() { sent = true; },
                recvBytes() { return new Promise(() => {}); },
                async disconnect() { disconnected++; },
                onDisconnect() {},
            };
        },
    }, { audience: { serviceName: 'no-response' }, attemptTimeoutMilliseconds: 100, settleAfterMilliseconds: 1000 });
    const closed = await dialStatus(dial, s => s.state === 'closed');
    assert.match(closed.lastFailure, /timed out/);
    assert.equal(closed.blocksLookupSettlement, false);
    assert.equal(sent, true, 'the timeout happened after opening the wire');
    assert.equal(disconnected, 1);
    assert.deepEqual(await a.getConnectedPeerIds(), []);
});

test('settlement expiry and close do not abandon an owned disconnect', async t => {
    const a = node(t);
    const ready = Promise.withResolvers(), cleaning = Promise.withResolvers(), release = Promise.withResolvers();
    const dial = a.dial({ async connect() {
        return {
            async sendBytes() { ready.resolve(); }, recvBytes() { return new Promise(() => {}); },
            async disconnect() { cleaning.resolve(); await release.promise; }, onDisconnect() {},
        };
    } }, { audience: { serviceName: 'cleanup' }, attemptTimeoutMilliseconds: 150, settleAfterMilliseconds: 25 });
    try {
        await deadline(ready.promise);
        await dialStatus(dial, status => !status.blocksLookupSettlement);
        let closed = false;
        const closing = dial.close().then(() => { closed = true; });
        await deadline(cleaning.promise);
        await new Promise(resolve => setTimeout(resolve, 175));
        assert.equal(closed, false, 'the attempt timeout does not cut short owned cleanup');
        release.resolve();
        await deadline(closing);
    } finally { release.resolve(); await deadline(dial.close()); }
});

test('single-fragment publication preserves checkpoint prefixes exactly', async t => {
    const n = node(t);
    const fragment = { head: id(2), boundary: [id(3)], checkpoints: ['CD'.repeat(12), 'ab'.repeat(12), 'AB'.repeat(12)], blob: Uint8Array.of(6) };
    await n.add(id(1), { fragments: [fragment] });
    await n.add(id(1), { fragments: [fragment] }, { sync: "forward" });
    const [metadata] = await n.getFragments(id(1));
    assert.deepEqual(metadata.checkpoints, ['ab'.repeat(12), 'cd'.repeat(12)]);
    const reloaded = node(t, { storage: n.storage });
    assert.deepEqual(await reloaded.getFragments(id(1)), [metadata]);
});

test('abort and close preserve lifecycle behavior', async t => {
    const n = node(t);
    const controller = new AbortController();
    const stream = n.loadAndWatch(id(1), { signal: controller.signal });
    const reason = new Error('cancel');
    controller.abort(reason);
    await assert.rejects(stream.next(), e => e === reason);
    await n.close();
    await assert.rejects(n.add(id(1), { commits: [input()] }), e => e.name === 'SubductionClosedError');
    assert.throws(() => n.loadAndWatch(id(1)), e => e.name === 'SubductionClosedError');
});

test('IndexedDB keys records by tree, head and digest, and reopens without wrappers', async t => {
    const name = `pojo-${Date.now()}-${Math.random()}`;
    const storage = await createIndexedDbStorage(indexedDB, name);
    t.after(() => storage.close());
    const n = node(t, { storage });
    await n.add(id(1), { commits: [input()], fragments: [{ head: id(3), boundary: [], checkpoints: [], blob: Uint8Array.of(7) }] });
    await n.close();
    storage.close();
    const reopened = await createIndexedDbStorage(indexedDB, name);
    t.after(() => reopened.close());
    const other = node(t, { storage: reopened });
    assert.deepEqual(await other.getHeads(id(1)), [id(2), id(3)]);
    assert.equal((await other.getCommits(id(1)))[0].head, id(2));
    const open = indexedDB.open(name, 2);
    const db = await new Promise((resolve, reject) => { open.onsuccess = () => resolve(open.result); open.onerror = () => reject(open.error); });
    try {
        const req = db.transaction('commits').objectStore('commits').index('by_head').getAll([id(1), id(2)]);
        const [persisted, ...rest] = await new Promise((resolve, reject) => { req.onsuccess = () => resolve(req.result); req.onerror = () => reject(req.error); });
        assert.equal(rest.length, 0);
        assert.equal(persisted.sedimentree_id, id(1)); assert.equal(persisted.head, id(2));
        assert.match(persisted.digest, /^[0-9a-f]{64}$/); assert.equal(persisted.order, 0);
        assert.ok(persisted.signed instanceof Uint8Array); assert.ok(persisted.blob instanceof Uint8Array);
    } finally { db.close(); }
});

test('cross-realm arrays and Buffer slices are copied, not coerced', async t => {
    const vm = require('node:vm');
    const n = node(t);
    const foreign = vm.runInNewContext('({ parents: [], blob: Uint8Array.of(3, 4) })');
    await n.add(id(1), { commits: [{ head: id(2), ...foreign }] });
    const buffer = Buffer.from([99, 5, 6, 99]);
    await n.add(id(1), { commits: [{ head: id(3), parents: [], blob: buffer.subarray(1, 3) }] });
    assert.deepEqual((await n.getBlobs(id(1))).map(b => [...b]).sort(), [[3, 4], [5, 6]]);
    const bytes = Uint8Array.of(1);
    structuredClone(bytes.buffer, { transfer: [bytes.buffer] });
    await assert.rejects(n.add(id(1), { commits: [{ head: id(4), parents: [], blob: bytes }] }));
});

test('JS storage copies foreign-realm views and distinguishes shared from detached buffers', async t => {
    const vm = require('node:vm');
    const db = await createIndexedDbStorage(indexedDB, `realms-${Date.now()}`);
    t.after(() => db.close());
    for (const storage of [createMemoryStorage(), db]) {
        const foreign = vm.runInNewContext('Uint8Array.of(7, 8, 9).subarray(1)');
        // User-defined accessors must not hide a view's actual buffer or offset.
        Object.defineProperty(foreign, 'buffer', { get() { throw new Error('not intrinsic'); } });
        await storage.saveRecords(id(1), { commits: [{ head: id(2), digest: id(12), signed: foreign, blob: foreign }], fragments: [] });
        foreign.fill(0);
        const { commits: [saved] } = await storage.loadRecords(id(1), { commits: [id(2)], fragments: [] });
        assert.deepEqual([...saved.signed], [8, 9]);
        assert.deepEqual([...saved.blob], [8, 9]);
        const shared = vm.runInNewContext('new Uint8Array(new SharedArrayBuffer(2))');
        const good = { head: id(4), digest: id(14), signed: Uint8Array.of(1), blob: Uint8Array.of(1) };
        // A bad record fails the whole call before anything, including the id, is written.
        await assert.rejects(storage.saveRecords(id(5), { commits: [good, { head: id(3), digest: id(13), signed: shared, blob: shared }], fragments: [] }), /shared-memory/);
        const detached = Uint8Array.of(1);
        structuredClone(detached.buffer, { transfer: [detached.buffer] });
        await assert.rejects(storage.saveRecords(id(5), { commits: [], fragments: [good, { head: id(3), digest: id(13), signed: detached, blob: detached }] }), e =>
            e instanceof TypeError && !e.message.includes('shared-memory'));
        assert.deepEqual(await storage.loadRecords(id(5), { commits: [id(3), id(4)], fragments: [id(3), id(4)] }), { commits: [], fragments: [] });
        assert.equal(await storage.containsSedimentreeId(id(5)), false);
    }
});

test('getter failures reject without signing and each input field is read once', async t => {
    const n = node(t);
    const reason = new Error('getter failed');
    let promise;
    assert.doesNotThrow(() => { promise = n.add(id(1), { commits: [{ get head() { throw reason; } }] }); });
    await assert.rejects(promise, error => error === reason);
    const parents = [];
    Object.defineProperty(parents, 0, { get() { throw reason; } });
    assert.doesNotThrow(() => { promise = n.add(id(1), { commits: [{ ...input(), parents }] }); });
    await assert.rejects(promise, error => error === reason);
    const revoked = Proxy.revocable([], {}); revoked.revoke();
    assert.doesNotThrow(() => { promise = n.add(id(1), { commits: [{ ...input(), parents: revoked.proxy }] }); });
    await assert.rejects(promise, TypeError);
    const reads = { head: 0, parents: 0, blob: 0 };
    await n.add(id(1), { commits: [{
        get head() { reads.head++; return id(2); },
        get parents() { reads.parents++; return []; },
        get blob() { reads.blob++; return Uint8Array.of(1); },
    }] });
    assert.deepEqual(reads, { head: 1, parents: 1, blob: 1 });
});

test('constructor validates numeric options and initial signer identity', () => {
    const signer = createMemorySigner(), storage = createMemoryStorage();
    for (const maxResidentTrees of [-1, 1.5, NaN, Infinity, '10']) {
        assert.throws(() => new Subduction({ signer, storage, maxResidentTrees }), /u32 integer/);
    }
    assert.throws(() => new Subduction({ signer: { sign() {}, verifyingKey: () => Uint8Array.of(1) }, storage }), /expected 32 bytes/);
    const reason = new Error('identity failure');
    assert.throws(() => new Subduction({ signer: { sign() {}, verifyingKey() { throw reason; } }, storage }), e => e === reason);
});

test('keyhive methods require a keyhive option with every KeyhiveAccess method', async t => {
    const signer = createMemorySigner(), storage = createMemoryStorage();
    assert.throws(() => new Subduction({ signer, storage, keyhive: { id() {} } }), /contactCard/);
    const n = node(t);
    await assert.rejects(n.refreshKeyhiveCache(), /without a keyhive/);
    await assert.rejects(n.syncKeyhiveWithPeer(id(1)), /without a keyhive/);
});

test('admitted custom transports are owned even when close precedes the first poll', async t => {
    const n = node(t);
    let closes = 0;
    const transport = {
        async sendBytes() {}, recvBytes: () => new Promise(() => {}),
        async disconnect() { closes++; }, onDisconnect() {},
    };
    const connecting = n.connectTransport(transport, { serviceName: 'test' });
    const rejected = assert.rejects(connecting, error => error.name === 'SubductionClosedError');
    await n.close(); await rejected;
    assert.equal(closes, 1);
    await assert.rejects(n.connectTransport(transport, { serviceName: 'test' }), error => error.name === 'SubductionClosedError');
    assert.equal(closes, 1); // Already-closed admission must not take ownership.
});

test('custom metrics receive canonical commit IDs and return numeric depths', async t => {
    const ids = [];
    const n = node(t, { hashMetricOverride: commit => { ids.push(commit); return 1; } });
    await n.add(id(1), { commits: [{ ...input(), head: 'AB'.repeat(32) }] });
    assert.ok(ids.every(id => /^[0-9a-f]{64}$/.test(id)));
    assert.equal(n.commitDepth(id(2)), 1);
    const [metadata] = await n.getCommits(id(1));
    const wrongSize = { ...metadata, blobMeta: { ...metadata.blobMeta, sizeBytes: 2 } };
    await assert.rejects(n.add(id(1), { commits: [{ metadata: wrongSize, blob: input().blob }] }), /bigint/);
});

// onRemoteHeads: reports are filtered per (peer, tree) and forwarded only when the heads change.

/** Let the heads observer task run; it is fed when the triggering call returns. */
const settle = () => new Promise(resolveSettle => setTimeout(resolveSettle, 0));

/** Resolve once `count()` stops changing for `ms`; reject if it is still changing after 5 s. */
async function quiet(count, ms = 300) {
    const end = Date.now() + 5000;
    let last = count();
    for (;;) {
        await new Promise(resolveSleep => setTimeout(resolveSleep, ms));
        const now = count();
        if (now === last) return now;
        if (Date.now() > end) throw new Error(`onRemoteHeads still firing after 5 s (${now} callbacks)`);
        last = now;
    }
}

/** A node that records every `onRemoteHeads` call, and optionally syncs back from it. */
function watched(t, { syncBack = false } = {}) {
    const seen = [];
    const signer = createMemorySigner();
    const n = node(t, {
        signer,
        onRemoteHeads: async (tree, peer, heads) => {
            seen.push({ tree, peer, heads });
            // Awaited, and calls back into the node: no deferral needed.
            if (syncBack) await n.syncWithPeer(peer, tree).catch(() => {});
        },
    });
    return { n, seen, peer: signer.peerId() };
}

const sorted = heads => [...(heads ?? [])].sort();

test('onRemoteHeads goes quiet when the app syncs on every callback', async t => {
    const a = watched(t, { syncBack: true }), b = watched(t, { syncBack: true });
    await deadline(Subduction.link(a.n, b.n));
    await deadline(b.n.syncWithPeer(a.peer, id(9)));
    for (let k = 1; k <= 5; k++) await a.n.add(id(9), { commits: [input(k)] }, { sync: 'forward' });
    await quiet(() => a.seen.length + b.seen.length);
    assert.deepEqual(sorted(await b.n.getHeads(id(9))), sorted(await a.n.getHeads(id(9))));
});

test('syncing a converged tree again reports nothing', async t => {
    const a = watched(t), b = watched(t);
    await deadline(Subduction.link(a.n, b.n));
    await a.n.add(id(8), { commits: [input(3)] });
    await deadline(b.n.syncWithPeer(a.peer, id(8)));
    await settle();
    const before = b.seen.length;
    assert.ok(before >= 1, 'the first sync reports the heads');
    for (let k = 0; k < 5; k++) await deadline(b.n.syncWithPeer(a.peer, id(8)));
    await settle();
    assert.equal(b.seen.length, before);
});

test('reported heads are sorted and deduplicated', async t => {
    const a = watched(t), b = watched(t);
    await deadline(Subduction.link(a.n, b.n));
    // Hash-derived heads, so set order is unrelated to sorted order.
    const heads = Array.from({ length: 8 }, (_, k) => require('node:crypto').createHash('sha256').update(`head ${k}`).digest('hex'));
    for (const [k, head] of heads.entries()) await a.n.add(id(6), { commits: [{ head, parents: [], blob: Uint8Array.of(k) }] });
    await deadline(b.n.syncWithPeer(a.peer, id(6)));
    await settle();
    const reported = b.seen.at(-1).heads;
    assert.deepEqual(reported, [...heads].sort());
});

test('disconnectFromPeer clears the filter, so a re-linked peer is reported again', async t => {
    const a = watched(t), b = watched(t);
    await deadline(Subduction.link(a.n, b.n));
    await a.n.add(id(5), { commits: [input(4)] });
    await deadline(b.n.syncWithPeer(a.peer, id(5)));
    await deadline(b.n.syncWithPeer(a.peer, id(5)));
    await settle();
    const before = b.seen.length;
    assert.equal(before, 1, 'an unchanged re-sync reports nothing');
    await deadline(b.n.disconnectFromPeer(a.peer));
    await deadline(Subduction.link(a.n, b.n));
    await deadline(b.n.syncWithPeer(a.peer, id(5)));
    await settle();
    assert.equal(b.seen.length, before + 1);
});

test('dial options name the invalid field', async t => {
    const a = node(t);
    const dialer = { async connect() { throw new Error('unused'); } };
    const cases = [
        [{ attemptTimeoutMilliseconds: 0 }, 'options.attemptTimeoutMilliseconds: must be positive'],
        [{ retry: { initialDelayMilliseconds: 0 } }, 'options.retry.initialDelayMilliseconds: must be positive'],
        [{ retry: { initialDelayMilliseconds: 40_000 } },
            'options.retry.maxDelayMilliseconds: 30000 (default) must be at least initialDelayMilliseconds, 40000'],
    ];
    for (const [extra, message] of cases) {
        assert.throws(() => a.dial(dialer, { audience: { serviceName: 'options' }, ...extra }), { name: 'TypeError', message });
    }
    // A zero healthyAfter counts every link as healthy, which callers may want.
    const anyLink = a.dial(dialer, { audience: { serviceName: 'options' }, retry: { healthyAfterMilliseconds: 0 } });
    await deadline(anyLink.close());
});

test('a dial handed a transport the node already holds closes, even with retry', async t => {
    const a = node(t), b = node(t);
    const { port1, port2 } = new MessageChannel();
    const held = wasm.makeMessagePortTransport(port1);
    await deadline(Promise.all([
        a.connectTransport(held, { serviceName: 'reuse' }),
        b.acceptTransport(wasm.makeMessagePortTransport(port2), { serviceName: 'reuse' }),
    ]));
    let opens = 0;
    const dial = a.dial({ async connect() { opens++; return held; } }, {
        audience: { serviceName: 'reuse' }, retry: { initialDelayMilliseconds: 10, maxDelayMilliseconds: 10 },
    });
    const closed = await dialStatus(dial, s => s.state === 'closed');
    assert.equal(closed.lastFailure, 'dialer returned an already registered transport');
    assert.equal(opens, 1);
    assert.equal((await a.getConnectedPeerIds()).length, 1, 'the existing link survives');
});

test('onDisconnect alone reports loss when recvBytes never settles', async t => {
    const a = node(t), b = node(t);
    const wires = [];
    // Reads hang once the port closes; only onDisconnect says the wire is gone.
    function silentOnClose(inner) {
        const listeners = new Set();
        let lost = false;
        const lose = () => {
            if (lost) return;
            lost = true;
            for (const listener of listeners) listener();
            listeners.clear();
        };
        return {
            sendBytes: bytes => inner.sendBytes(bytes),
            recvBytes: () => new Promise(resolve => { inner.recvBytes().then(resolve, () => {}); }),
            async disconnect() { await inner.disconnect(); lose(); },
            onDisconnect(listener) { if (lost) listener(); else listeners.add(listener); },
            lose,
        };
    }
    const dial = a.dial({ async connect() {
        const { port1, port2 } = new MessageChannel();
        const outgoing = silentOnClose(wasm.makeMessagePortTransport(port1));
        const incoming = wasm.makeMessagePortTransport(port2);
        wires.push({ outgoing, incoming });
        b.acceptTransport(incoming, { serviceName: 'silent' }).catch(() => {});
        return outgoing;
    } }, { audience: { serviceName: 'silent' }, retry: { initialDelayMilliseconds: 10_000, maxDelayMilliseconds: 10_000 } });
    try {
        await dialStatus(dial, s => s.state === 'connected');
        const [{ outgoing, incoming }] = wires;
        outgoing.lose();
        const backoff = await dialStatus(dial, s => s.state === 'backoff');
        assert.equal(backoff.lastFailure, 'connection lost');
        await incoming.disconnect();
        dial.retryNow();
        await dialStatus(dial, s => s.state === 'connected');
        assert.equal(wires.length, 2);
    } finally {
        await deadline(dial.close());
        await Promise.all(wires.flatMap(({ outgoing, incoming }) => [outgoing.disconnect(), incoming.disconnect()]));
    }
});

test('a frame that arrived before onDisconnect is still read', async t => {
    const a = node(t), b = node(t);
    let opens = 0;
    const dial = a.dial({ async connect() {
        opens++;
        const { port1, port2 } = new MessageChannel();
        const inner = wasm.makeMessagePortTransport(port1);
        // The responder answers a challenge for another service with a rejection.
        b.acceptTransport(wasm.makeMessagePortTransport(port2), { serviceName: 'other' }).catch(() => {});
        const listeners = new Set(), readers = [];
        let lost = false, held;
        // Report loss first, then hand over the frame that was already queued.
        inner.recvBytes().then(frame => {
            lost = true;
            for (const listener of listeners) listener();
            listeners.clear();
            const reader = readers.shift();
            if (reader) reader(frame); else held = frame;
        }, () => {});
        return {
            sendBytes: bytes => inner.sendBytes(bytes),
            recvBytes() {
                if (held) { const frame = held; held = undefined; return Promise.resolve(frame); }
                return new Promise(resolve => { if (!lost) readers.push(resolve); });
            },
            disconnect: () => inner.disconnect(),
            onDisconnect(listener) { if (lost) listener(); else listeners.add(listener); },
        };
    } }, { audience: { serviceName: 'drain' }, retry: { initialDelayMilliseconds: 10_000, maxDelayMilliseconds: 10_000 } });
    const closed = await dialStatus(dial, s => s.state !== 'connecting');
    assert.equal(closed.state, 'closed', JSON.stringify(closed));
    assert.equal(closed.lastFailure, 'handshake rejected: InvalidAudience');
    assert.equal(opens, 1);
});

test('a batch with an unknown key or a missing wrapper is rejected, not ignored', async t => {
    const n = node(t);
    await assert.rejects(n.add(id(1), input()), {
        name: 'TypeError',
        message: 'batch.head: unknown key; expected commits or fragments (wrap one record as { commits: [record] })',
    });
    await assert.rejects(n.add(id(1), { commit: [input()] }), { name: 'TypeError', message: /^batch\.commit: unknown key/ });
    await assert.rejects(n.add(id(1), { commits: [], fragment: [] }), {
        name: 'TypeError',
        message: 'batch.fragment: unknown key; expected commits or fragments',
    });
    assert.equal(((await n.getCommits(id(1))) ?? []).length, 0);
    await n.add(id(1), {});
});

test('the entropySource option is where the node draws its random bytes', async t => {
    let draws = 0;
    const a = node(t, { entropySource: bytes => { draws += 1; crypto.getRandomValues(bytes); } });
    const atConstruction = draws;
    assert.ok(atConstruction >= 2, `probe and tree-store key, got ${atConstruction}`);
    await a.publishEphemeral(id(9), Uint8Array.of(1));
    assert.ok(draws > atConstruction, 'an ephemeral nonce comes from the option too');
});

test('an entropySource option that cannot fill an array is rejected at construction', () => {
    const make = entropySource => new Subduction({ signer: createMemorySigner(), storage: createMemoryStorage(), entropySource });
    assert.throws(() => make(() => { throw new Error('no rng'); }), { name: 'InitError', message: /`entropySource` function threw.*no rng/ });
    assert.throws(() => make(async bytes => { crypto.getRandomValues(bytes); }), { name: 'InitError', message: /promise/ });
    assert.throws(() => make(() => {}), { name: 'InitError', message: /without filling the array/ });
    assert.throws(() => make(42), { name: 'TypeError', message: /entropySource: expected a function/ });
});

test('onRemoteHeads calls run one at a time, awaiting each returned Promise', async t => {
    let running = 0, overlapped = false, calls = 0;
    const signer = createMemorySigner();
    const b = node(t, {
        onRemoteHeads: async () => {
            calls++;
            running++;
            overlapped ||= running > 1;
            await new Promise(resolveSlow => setTimeout(resolveSlow, 20));
            running--;
        },
    });
    const a = node(t, { signer });
    await deadline(Subduction.link(a, b));
    for (let k = 1; k <= 3; k++) {
        await a.add(id(10 + k), { commits: [input(k)] });
        await deadline(b.syncWithPeer(signer.peerId(), id(10 + k)));
    }
    await quiet(() => calls, 100);
    assert.ok(calls >= 3, `one call per changed tree (${calls})`);
    assert.equal(overlapped, false);
});

test('remoteHeads() iterates changes; break and close() unsubscribe', async t => {
    const signer = createMemorySigner();
    const a = node(t, { signer }), b = node(t);
    await deadline(Subduction.link(a, b));

    const updates = b.remoteHeads();
    const second = b.remoteHeads();
    await a.add(id(20), { commits: [input(1)] });
    await deadline(b.syncWithPeer(signer.peerId(), id(20)));

    for await (const event of updates) {
        assert.deepEqual(event, { id: id(20), peer: signer.peerId(), heads: sorted(await b.getHeads(id(20))) });
        break;
    }
    assert.deepEqual(await updates.next(), { done: true }, 'break unsubscribes');

    // Each iterator has its own queue: the first one's break did not consume this.
    const { value } = await deadline(second.next());
    assert.equal(value.id, id(20));

    const pending = second.next();
    second.close();
    assert.deepEqual(await deadline(pending), { done: true }, 'close() ends a pending read');

    const aborted = new AbortController();
    aborted.abort(new Error('stop'));
    assert.throws(() => b.remoteHeads({ signal: aborted.signal }), /stop/);
});

test('closing the node ends remoteHeads() after the reports still pending', async t => {
    const signer = createMemorySigner();
    const a = node(t, { signer }), b = node(t);
    await deadline(Subduction.link(a, b));
    const updates = b.remoteHeads();
    await a.add(id(30), { commits: [input(1)] });
    await deadline(b.syncWithPeer(signer.peerId(), id(30)));

    const seen = [];
    const loop = (async () => { for await (const event of updates) seen.push(event.id); })();
    await b.close();
    await deadline(loop);
    assert.deepEqual(seen, [id(30)], 'the pending report, then the loop ends');
    assert.deepEqual(await updates.next(), { done: true });
});

test('closing the node ends loadAndWatch() iteration', async t => {
    const n = node(t);
    const watch = n.loadAndWatch(id(31));
    const loop = (async () => { let events = 0; for await (const _ of watch) events++; return events; })();
    await settle();
    await n.close();
    assert.ok(await deadline(loop) >= 0, 'the loop ends without throwing');
    assert.deepEqual(await watch.next(), { done: true });
});

test('a signal that is not an AbortSignal is a TypeError naming it', t => {
    const n = node(t);
    for (const signal of ['x', 42, {}, { aborted: false }]) {
        const expected = { name: 'TypeError', message: 'signal: expected an AbortSignal' };
        assert.throws(() => n.remoteHeads({ signal }), expected);
        assert.throws(() => n.loadAndWatch(id(1), { signal }), expected);
    }
    for (const signal of [undefined, null]) {
        n.remoteHeads({ signal }).close();
        n.loadAndWatch(id(1), { signal }).close();
    }
});

test('built-in storages hold a tree exactly while it has records', async t => {
    const db = await createIndexedDbStorage(indexedDB, `records-${Date.now()}`);
    t.after(() => db.close());
    const rec = (n, blob = n) => ({ head: id(n), digest: id(100 + n), signed: Uint8Array.of(n), blob: Uint8Array.of(blob) });
    const out = r => ({ signed: r.signed, blob: r.blob });
    const sorted = list => [...list].sort((a, b) => a.signed[0] - b.signed[0]);
    for (const storage of [createMemoryStorage(), db]) {
        assert.equal(await storage.containsSedimentreeId(id(2)), false);

        await storage.saveRecords(id(2).toUpperCase(), { commits: [rec(3), rec(4)], fragments: [rec(5)] });
        await storage.saveRecords(id(2), { commits: [rec(3)], fragments: [] }); // idempotent
        assert.equal(await storage.containsSedimentreeId(id(2)), true);
        assert.deepEqual(await storage.loadAllSedimentreeIds(), [id(2)]);
        const all = await storage.loadAllRecords(id(2));
        plain(all);
        assert.deepEqual(sorted(all.commits), [out(rec(3)), out(rec(4))]);
        assert.deepEqual(all.fragments, [out(rec(5))]);
        // Commits and fragments are separate namespaces; missing heads are omitted.
        assert.deepEqual(await storage.loadRecords(id(2), { commits: [id(4), id(5), id(9)], fragments: [id(3), id(5)] }),
            { commits: [out(rec(4))], fragments: [out(rec(5))] });

        await storage.deleteSedimentree(id(2));
        assert.deepEqual(await storage.loadAllRecords(id(2)), { commits: [], fragments: [] });
        assert.equal(await storage.containsSedimentreeId(id(2)), false);
        assert.deepEqual(await storage.loadAllSedimentreeIds(), []);
        await storage.deleteSedimentree(id(2)); // deleting a missing tree is a no-op
        await assert.rejects(storage.loadRecords(id(1), { commits: id(2), fragments: [] }), /expected an array/);
        await assert.rejects(storage.loadRecords(id(1), [id(2)]), /expected an array/);
    }
});

test('built-in storages serve the first payload stored per head and keep at most four', async t => {
    const db = await createIndexedDbStorage(indexedDB, `first-${Date.now()}`);
    t.after(() => db.close());
    // Several payloads for head 3: digests 0x10.. and signed bytes n.
    const rec = n => ({ head: id(3), digest: id(16 + n), signed: Uint8Array.of(n), blob: Uint8Array.of(n) });
    const out = n => ({ signed: Uint8Array.of(n), blob: Uint8Array.of(n) });
    for (const storage of [createMemoryStorage(), db]) {
        // A payload that sorts last is stored first, so "first" can't be "lowest".
        await storage.saveRecords(id(2), { commits: [rec(5)], fragments: [rec(5)] });
        for (const n of [1, 2, 3]) await storage.saveRecords(id(2), { commits: [rec(n)], fragments: [] });
        // The head is now full: a fifth payload is dropped without an error.
        await storage.saveRecords(id(2), { commits: [rec(4), rec(1)], fragments: [rec(4), rec(1)] });
        const one = { commits: [out(5)], fragments: [out(5)] };
        assert.deepEqual(await storage.loadRecords(id(2), { commits: [id(3)], fragments: [id(3)] }), one);
        assert.deepEqual(await storage.loadAllRecords(id(2)), one);
        assert.deepEqual(await storage.loadAllRecordMetas(id(2)), { commits: [Uint8Array.of(5)], fragments: [Uint8Array.of(5)] });
        await storage.deleteSedimentree(id(2));
        assert.equal(await storage.containsSedimentreeId(id(2)), false);
    }
});

test('IndexedDB storage upgrades a version-1 database in place', async t => {
    const signed = async () => {
        const storage = createMemoryStorage();
        await node(t, { storage }).add(id(1), {
            commits: [input(2)],
            fragments: [{ head: id(3), boundary: [id(2)], checkpoints: [], blob: Uint8Array.of(4) }],
        });
        return storage.loadRecords(id(1), { commits: [id(2)], fragments: [id(3)] });
    };
    // Version 1 keyed one record per head by `[tree, head]`, in a field named `digest`.
    const writeVersion1 = (name, commit, fragment) => new Promise((resolve, reject) => {
        const opening = indexedDB.open(name, 1);
        opening.onupgradeneeded = () => {
            const v1 = opening.result;
            v1.createObjectStore('sedimentree_ids').put(1, id(1));
            for (const [store, head, record] of [['commits', id(2), commit], ['fragments', id(3), fragment]]) {
                const os = v1.createObjectStore(store, { keyPath: ['sedimentree_id', 'digest'] });
                os.createIndex('by_sedimentree_id', 'sedimentree_id');
                os.put({ sedimentree_id: id(1), digest: head, ...record });
            }
        };
        opening.onsuccess = () => { opening.result.close(); resolve(); };
        opening.onerror = () => reject(opening.error);
    });

    const { commits: [commit], fragments: [fragment] } = await signed();
    const name = `upgrade-${Date.now()}`;
    await writeVersion1(name, commit, fragment);
    const db = await createIndexedDbStorage(indexedDB, name);
    t.after(() => db.close());
    assert.deepEqual(await db.loadAllRecords(id(1)), { commits: [commit], fragments: [fragment] });
    assert.deepEqual(await db.loadAllSedimentreeIds(), [id(1)]);
    const reader = node(t, { storage: db });
    assert.deepEqual((await reader.getCommits(id(1))).map(c => c.head), [id(2)]);
    // The upgraded row is keyed by its canonical digest, so re-saving it is a no-op.
    const writer = node(t, { storage: db });
    await writer.add(id(1), { commits: [input(2)] });
    assert.deepEqual(await db.loadAllRecords(id(1)), { commits: [commit], fragments: [fragment] });

    // A record that doesn't decode aborts the upgrade and leaves version 1 as it was.
    const bad = `upgrade-bad-${Date.now()}`;
    await writeVersion1(bad, { signed: Uint8Array.of(1), blob: Uint8Array.of(1) }, fragment);
    await assert.rejects(createIndexedDbStorage(indexedDB, bad), error => error.name === 'SedimentreeStorageError');
    const version = await new Promise((resolve, reject) => {
        const opening = indexedDB.open(bad);
        opening.onsuccess = () => { const v = opening.result.version; opening.result.close(); resolve(v); };
        opening.onerror = () => reject(opening.error);
    });
    assert.equal(version, 1);
});

test('loadAllRecordMetas hydrates headers without blobs, and is optional', async t => {
    const inner = createMemoryStorage();
    const writer = node(t, { storage: inner });
    await writer.add(id(1), { commits: [input(2)], fragments: [{ head: id(3), boundary: [id(2)], checkpoints: [], blob: Uint8Array.of(4) }] });
    let signedLoads = 0;
    const storage = {
        ...inner,
        async loadAllRecordMetas(tree) {
            signedLoads++;
            const { commits, fragments } = await inner.loadAllRecords(tree);
            return { commits: commits.map(r => r.signed), fragments: fragments.map(r => r.signed) };
        },
    };
    const reader = node(t, { storage });
    assert.deepEqual(await reader.getHeads(id(1)), await writer.getHeads(id(1)));
    assert.ok(signedLoads > 0);
    assert.deepEqual(await reader.getCommits(id(1)), await writer.getCommits(id(1)));
    storage.loadAllRecordMetas = async () => ({ commits: [Uint8Array.of(1, 2, 3)], fragments: [] });
    await assert.rejects(node(t, { storage }).getHeads(id(1)), error => error.name === 'SedimentreeStorageError');
    // Without it, hydration reads full records.
    delete storage.loadAllRecordMetas;
    assert.deepEqual(await node(t, { storage }).getHeads(id(1)), await writer.getHeads(id(1)));
});
