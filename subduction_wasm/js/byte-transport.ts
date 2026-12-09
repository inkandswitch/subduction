import type { Transport } from '#wasm-bodge/bindings';

/** One host message is one frame. Event sources cannot wait for backpressure. */
export function byteTransport(send: (bytes: Uint8Array) => void, detach: () => void) {
    const frames: Uint8Array[] = [];
    const readers: { resolve(bytes: Uint8Array): void; reject(error: Error): void }[] = [];
    const observers = new Set<() => void>();
    let failure: Error | undefined;

    function notify(callback: () => void) {
        try { callback(); } catch (error) { console.error('Subduction disconnect observer failed', error); }
    }
    function end(error = new Error('Subduction transport disconnected')) {
        if (failure) return;
        failure = error;
        frames.length = 0;
        for (const reader of readers.splice(0)) reader.reject(error);
        const callbacks = [...observers];
        observers.clear();
        try { detach(); } finally {
            for (const callback of callbacks) notify(callback);
        }
    }
    const transport: Transport = {
        async sendBytes(bytes) {
            if (failure) throw failure;
            try { send(bytes); } catch (error) {
                end(new Error('Subduction transport send failed', { cause: error }));
                throw error;
            }
        },
        async recvBytes() {
            if (failure) throw failure;
            const frame = frames.shift();
            if (frame) return frame;
            return new Promise((resolve, reject) => readers.push({ resolve, reject }));
        },
        async disconnect() { end(); },
        onDisconnect(callback) {
            if (failure) notify(callback);
            else observers.add(callback);
        },
    };
    return {
        transport,
        end,
        receive(bytes: Uint8Array) {
            if (failure) return;
            const reader = readers.shift();
            if (reader) reader.resolve(bytes);
            else if (frames.length < 64) frames.push(bytes);
            else end(new Error('Subduction transport receive queue overflow'));
        },
    };
}

/** Bound authentication, including transports whose remote endpoint goes silent. */
export function admitTransport(
    start: () => Promise<string>,
    transport: ReturnType<typeof byteTransport>,
    timeout: number,
    admitted?: () => void,
): Promise<void> {
    const timer = setTimeout(() => transport.end(new Error('Subduction authentication timed out')), timeout);
    let disconnected = false;
    transport.transport.onDisconnect(() => {
        disconnected = true;
        clearTimeout(timer);
    });
    // Invoke synchronously: an inbound transport must be installed before the next frame.
    const admission = async () => {
        try {
            await start();
            if (!disconnected) admitted?.();
        } catch {
            transport.end();
        } finally {
            clearTimeout(timer);
        }
    };
    return admission();
}
