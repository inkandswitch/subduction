const { test } = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { resolve } = require('node:path');
const { setTimeout: sleep } = require('node:timers/promises');
const { WebSocket, WebSocketServer } = require('ws');
const {
    Subduction, createMemorySigner, createMemoryStorage, listenWebSocket,
} = require(resolve(process.env.POJO_WASM_PATH ?? resolve(__dirname, '../dist/wrapper/cjs/node.cjs')));

function endpoint(t) {
    const signer = createMemorySigner();
    const node = new Subduction({ signer, storage: createMemoryStorage() });
    t.after(async () => { try { await node.close(); } finally { node.free(); } });
    return { node, id: signer.peerId() };
}

async function peers(node, ...expected) {
    await assertUntil(async () => assert.deepEqual((await node.getConnectedPeerIds()).sort(), expected.sort()));
}

async function assertUntil(check) {
    const deadline = Date.now() + 4000;
    for (;;) {
        try { return await check(); } catch (error) {
            if (Date.now() >= deadline) throw error;
            await sleep(10);
        }
    }
}

async function replicates(source, destination) {
    const tree = '11'.repeat(32), head = '22'.repeat(32);
    await source.add(tree, { commits: [{ head, parents: [], blob: Uint8Array.of(1, 2, 3) }] });
    const watch = destination.loadAndWatch(tree, { signal: AbortSignal.timeout(4000), lookup: true });
    for await (const event of watch) {
        if (event.type === 'commit') {
            assert.equal(event.metadata.head, head);
            assert.deepEqual(event.blob, Uint8Array.of(1, 2, 3));
            return;
        }
    }
    assert.fail('watch closed without a replicated commit');
}

async function websocketServer(t) {
    const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
    t.after(() => new Promise(resolve => {
        for (const socket of server.clients) socket.terminate();
        server.close(resolve);
    }));
    await once(server, 'listening');
    return { server, url: `ws://127.0.0.1:${server.address().port}` };
}

test('built-in WebSocket client authenticates and syncs with a hosted listener', { timeout: 8000 }, async t => {
    const a = endpoint(t), b = endpoint(t);
    const { server, url } = await websocketServer(t);
    const audience = { serviceName: new URL(url).host };
    const listener = listenWebSocket(b.node, server, { audience });
    try {
        assert.equal(await a.node.connectDiscover(url), b.id);
        await peers(b.node, a.id);
        await replicates(a.node, b.node);
        await listener.close();
        await peers(a.node);
        assert.equal(server.listenerCount('connection'), 0);
        assert.ok(server.address(), 'the host still owns its listening socket');
    } finally {
        await listener.close();
    }
});

test('WebSocket listener closes a stalled handshake and cancels ongoing admission on close', { timeout: 8000 }, async t => {
    const { server, url } = await websocketServer(t);
    const audience = { serviceName: 'test' };
    const node = { async acceptTransport(transport) { await transport.recvBytes(); } };
    const listener = listenWebSocket(node, server, { audience, handshakeTimeoutMilliseconds: 50 });
    try {
        const socket = new WebSocket(url);
        await once(socket, 'close');
    } finally {
        await listener.close();
    }

    const pending = listenWebSocket(node, server, { audience });
    try {
        const socket = new WebSocket(url);
        const disconnected = once(socket, 'close');
        await once(socket, 'open');
        await pending.close();
        await disconnected;
    } finally {
        await pending.close();
    }
});
