import type { Subduction, TransportAudience } from '#wasm-bodge/bindings';
import { admitTransport, byteTransport } from './byte-transport.js';

/** The part of an accepted WebSocket used by the Subduction listener. */
export interface AcceptedWebSocket {
    binaryType: string;
    readonly readyState: number;
    send(bytes: Uint8Array): void;
    close(): void;
    addEventListener(type: 'message', listener: (event: { data: unknown }) => void): void;
    addEventListener(type: 'close' | 'error', listener: () => void): void;
    removeEventListener(type: 'message', listener: (event: { data: unknown }) => void): void;
    removeEventListener(type: 'close' | 'error', listener: () => void): void;
}

/** Compatible with a Node `ws.WebSocketServer`, including `noServer` mode. */
export interface WebSocketListener {
    on(event: 'connection', listener: (socket: AcceptedWebSocket) => void): void;
    on(event: 'close', listener: () => void): void;
    off(event: 'connection', listener: (socket: AcceptedWebSocket) => void): void;
    off(event: 'close', listener: () => void): void;
}

export interface WebSocketListenerOptions {
    /** Agreed with the client, not derived from untrusted upgrade headers. */
    audience: TransportAudience;
    /** Deadline for authenticating and registering each accepted socket. Default: 10s. */
    handshakeTimeoutMilliseconds?: number;
}

/** Listen on a caller-provided server. Close this listener before freeing the
 * node. It owns only the connections it accepts, not the HTTP/WebSocket server. */
export function listenWebSocket(
    node: Pick<Subduction, 'acceptTransport'>,
    server: WebSocketListener,
    { audience, handshakeTimeoutMilliseconds = 10_000 }: WebSocketListenerOptions,
): { close(): Promise<void> } {
    if (!Number.isInteger(handshakeTimeoutMilliseconds) || handshakeTimeoutMilliseconds <= 0 || handshakeTimeoutMilliseconds > 0x7fff_ffff) {
        throw new RangeError('Handshake timeout must be a positive timer-safe integer');
    }
    const connections = new Set<ReturnType<typeof byteTransport>>();
    const admissions = new Set<Promise<void>>();
    let closing: Promise<void> | undefined;

    function accept(socket: AcceptedWebSocket) {
        // The host emits 'connection' only once the WebSocket is open.
        if (closing || socket.readyState !== 1) return;
        socket.binaryType = 'arraybuffer';
        const wire = byteTransport(bytes => socket.send(bytes), () => {
            connections.delete(wire);
            socket.removeEventListener('message', message);
            socket.removeEventListener('close', disconnected);
            socket.removeEventListener('error', disconnected);
            socket.close();
        });
        function message({ data }: { data: unknown }) {
            if (data instanceof ArrayBuffer) wire.receive(new Uint8Array(data));
            else wire.end(new Error('Expected a binary Subduction WebSocket frame'));
        }
        function disconnected() { wire.end(); }
        socket.addEventListener('message', message);
        socket.addEventListener('close', disconnected);
        socket.addEventListener('error', disconnected);
        connections.add(wire);
        const pending = admitTransport(() => node.acceptTransport(wire.transport, audience), wire, handshakeTimeoutMilliseconds);
        admissions.add(pending);
        void pending.then(() => admissions.delete(pending));
    }

    function close(): Promise<void> {
        if (closing) return closing;
        closing = Promise.resolve().then(async () => {
            await Promise.all([...connections].map(wire => wire.transport.disconnect()));
            await Promise.all(admissions);
        });
        server.off('connection', accept);
        server.off('close', closed);
        return closing;
    }
    function closed() { void close(); }
    server.on('connection', accept);
    server.on('close', closed);
    return { close };
}
