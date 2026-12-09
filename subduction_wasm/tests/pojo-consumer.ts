// Typechecked against the actual package declarations by scripts/test-pojo-api.sh.
import { WebSocketServer } from 'ws';
import {
    Subduction, createMemorySigner, createWebCryptoSigner, createMemoryStorage,
    createIndexedDbStorage, makeMessagePortTransport, type Dialer, type WatchEvent, type WatchStream, type CommitMetadata, type Signer, type PeerState, type PeerSyncState,
    listenWebSocket,
} from '../';

const id = 'ab'.repeat(32);
const signer: Signer = createMemorySigner();
const webSigner: Promise<Signer> = createWebCryptoSigner();
const storage = createMemoryStorage();
const node = new Subduction({ signer, storage, hashMetricOverride: id => id.startsWith('00') ? 1 : 0,
    onRemoteHeads: (tree, peer, heads) => { tree.toLowerCase(); peer.toLowerCase(); heads.map(h => h.toLowerCase()); },
    onEphemeral: (topic, sender, bytes) => { topic.toLowerCase(); sender.toLowerCase(); bytes.slice(); },
});
const raw = Object.freeze({ head: id, parents: Object.freeze([id]), blob: Uint8Array.of(1) });
node.add(id, { commits: [raw] }, { sync: "forward" });
node.add(id, { commits: [raw], fragments: [{ head: id, boundary: [], checkpoints: [id.slice(0, 24)], blob: raw.blob }] });
node.syncWithAllPeers(id, { timeoutMilliseconds: 1000 });
node.add(id, { commits: [raw] });
node.getHeads(id).then(heads => heads?.map(h => h.toLowerCase()));
node.syncWithAllPeers(id).then(results => results[id]?.stats.remoteHeads);
declare const metadata: CommitMetadata;
node.add(id, { commits: [{ metadata, blob: raw.blob }] });
const depth: number = node.commitDepth(id);
createIndexedDbStorage(indexedDB).then(storage => storage.close());
const dialer: Dialer = {
    async connect(signal) {
        signal.throwIfAborted();
        return makeMessagePortTransport(new MessageChannel().port1);
    },
};
const dial = node.dial(dialer, { retry: { initialDelayMilliseconds: 250 }, audience: { expectedPeerId: id }, settleAfterMilliseconds: 1000 });
const unsubscribe = dial.subscribe(status => { status.peerId?.toLowerCase(); });
dial.retryNow();
unsubscribe();
void dial.close();
const listener = listenWebSocket(node, new WebSocketServer({ noServer: true }), { audience: { serviceName: 'localhost' } });
void listener.close();
const watch: WatchStream = node.loadAndWatch(id, { signal: new AbortController().signal, lookup: true, events: true });
watch.stopLookup();
const stream: AsyncIterable<WatchEvent> = watch;
async function read() {
    for await (const event of stream) {
        switch (event.type) {
            case 'commit': case 'fragment': case 'storageChecked':
            case 'peerStates': case 'rescanRequired': break;
            case 'lookupLocal': case 'lookupReady': event.heads.map(h => h.toLowerCase()); break;
            case 'lookupSearching': break;
            case 'lookupSettled': event.peers.map(p => p.outcome); break;
            case 'remoteHeads': event.peerId.toLowerCase(); break;
            case 'ephemeral': event.payload.slice(); break;
            default: { const exhaustive: never = event; void exhaustive; }
        }
        if (event.type === 'commit') event.metadata.head.toLowerCase();
        if (event.type === 'fragment') event.metadata.checkpoints.map(cp => cp.toLowerCase());
        if (event.type === 'peerStates') {
            const peers: PeerState[] = event.peers;
            const allSynced: boolean = peers.every(peer => peer.status.state === 'synced');
            const finishedTrying: boolean = peers.every(peer => peer.status.state !== 'syncing');
            peers.forEach(peer => {
                peer.peerId.toLowerCase();
                const status: PeerSyncState = peer.status;
                switch (status.state) {
                    case 'syncing': case 'synced': case 'unavailable': case 'excluded': break;
                    default: { const exhaustive: never = status; void exhaustive; }
                }
            });
            void allSynced; void finishedTrying;
        }
    }
}
// @ts-expect-error IDs are strings, not binary or wrapper objects.
node.getHeads(new Uint8Array(32));
// @ts-expect-error Raw publication requires a blob.
node.add(id, { commits: [{ head: id, parents: [] }] });
// @ts-expect-error Checkpoints are hex prefixes, not byte arrays.
node.add(id, { fragments: [{ head: id, boundary: [], checkpoints: [new Uint8Array(12)], blob: raw.blob }] });
// @ts-expect-error Plain metadata has no disposal method.
metadata.free();
void webSigner; void read; void depth;
