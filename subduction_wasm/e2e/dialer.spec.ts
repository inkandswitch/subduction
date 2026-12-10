import { test, expect } from './network-fixture';

test('a managed dial re-authenticates and registers a replacement WebSocket', async ({ page, serverAddress }) => {
  const result = await page.evaluate(async serverAddress => {
    const api = window.subduction;
    const node = new api.Subduction({ signer: api.createMemorySigner(), storage: api.createMemoryStorage() });
    let opens = 0;
    let socket: WebSocket;
    const dial = node.dial({
      async connect(signal) {
        opens++;
        const ws = socket = new WebSocket(`ws://${serverAddress}`);
        ws.binaryType = 'arraybuffer';
        const frames: Uint8Array[] = [];
        const readers: { resolve(bytes: Uint8Array): void; reject(error: Error): void }[] = [];
        const listeners = new Set<() => void>();
        const opened = Promise.withResolvers<void>();
        const disconnected = new Error('test socket closed');
        let closed = false;
        function finish() {
          if (closed) return;
          closed = true;
          ws.close();
          frames.length = 0;
          opened.reject(disconnected);
          for (const reader of readers.splice(0)) reader.reject(disconnected);
          for (const listener of listeners) listener();
          listeners.clear();
        }
        ws.onopen = () => opened.resolve();
        ws.onerror = ws.onclose = finish;
        ws.onmessage = ({ data }) => {
          if (closed) return;
          const frame = new Uint8Array(data);
          const reader = readers.shift();
          if (reader) reader.resolve(frame);
          else frames.push(frame);
        };
        signal.addEventListener('abort', finish, { once: true });
        try { await opened.promise; } finally { signal.removeEventListener('abort', finish); }
        return {
          async sendBytes(bytes) { ws.send(new Uint8Array(bytes)); },
          async recvBytes() {
            if (closed) throw disconnected;
            return frames.shift() ?? await new Promise<Uint8Array>((resolve, reject) => readers.push({ resolve, reject }));
          },
          async disconnect() { finish(); },
          onDisconnect(callback) { if (closed) callback(); else listeners.add(callback); },
        };
      },
    }, { retry: { initialDelayMilliseconds: 30_000, maxDelayMilliseconds: 30_000 }, audience: { serviceName: serverAddress }, settleAfterMilliseconds: 5_000 });
    async function when(state: string) {
      let unsubscribe!: () => void;
      try {
        return await new Promise<typeof dial.status>(resolve => {
          unsubscribe = dial.subscribe(status => { if (status.state === state) resolve(status); });
        });
      } finally { unsubscribe(); }
    }
    try {
      const first = await when('connected');
      socket!.close();
      const backoff = await when('backoff');
      dial.retryNow();
      const replacement = await when('connected');
      return { first: first.peerId, replacement: replacement.peerId, pendingRecovery: backoff.blocksLookupSettlement, opens };
    } finally {
      await dial.close();
      try { await node.close(); } finally { node.free(); }
    }
  }, serverAddress);
  expect(result.first).toMatch(/^[0-9a-f]{64}$/);
  expect(result.replacement).toEqual(result.first);
  expect(result.pendingRecovery).toBe(true);
  expect(result.opens).toBe(2);
});
