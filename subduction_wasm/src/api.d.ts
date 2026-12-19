export interface SubductionOptions {
    signer: Signer;
    storage: SedimentreeStorage;
    serviceName?: string;
    hashMetricOverride?: (commitId: CommitId) => number;
    maxResidentTrees?: number;
    policy?: Policy;
    ephemeralPolicy?: EphemeralPolicy;
    /**
     * Called when a remote peer's heads for a sedimentree change, with `heads`
     * sorted and deduplicated. Calls are sequential: a returned Promise is
     * awaited before the next call, and may call back into Subduction (e.g.
     * `syncWithPeer`). While it runs, newer heads for the same peer and tree
     * replace older pending ones. For a pull-based alternative, see
     * `remoteHeads()`.
     */
    onRemoteHeads?: (id: SedimentreeId, peer: PeerId, heads: CommitId[]) => void | Promise<void>;
    onEphemeral?: (topic: Topic, sender: PeerId, payload: Uint8Array) => void;
    /**
     * A keyhive to run Subduction's keyhive sync protocol for. Keyhive frames
     * then go to the protocol, not to a handler from `registerFrameHandler`.
     * The protocol stores nothing, so persist keyhive state from the
     * keyhive's event listener. Received events still waiting for their
     * dependencies are not reported to that listener, so they are lost on
     * reload and arrive again in the next full sync.
     *
     * Subduction calls the `KeyhiveAccess` methods when a peer connects, when
     * a keyhive frame arrives, and during `syncKeyhiveWithPeer`,
     * `fullSyncKeyhiveWithPeer` and `refreshKeyhiveCache`.
     * Nothing serializes those calls against the caller's own calls on the
     * keyhive, so the caller must keep the two from overlapping.
     */
    keyhive?: KeyhiveAccess;
    /**
     * Called after each keyhive frame. `ingested` is whether its sync ops
     * increased keyhive's op count and `confirmed` is whether the peer showed
     * it ingested events this side sent it. A frame that fails is not
     * reported, though it can still have ingested events.
     */
    onKeyhiveOutcome?: (peer: PeerId, ingested: boolean, confirmed: boolean) => void;
    defaultTimeoutMilliseconds?: number;
    /**
     * The node's source of random bytes (handshake nonces, fingerprint seeds,
     * request ids, hash keys): fill `bytes` in place, synchronously. Defaults
     * to `crypto.getRandomValues`. Pass one on a runtime without Web Crypto
     * (React Native without a polyfill), or a seeded one to make a test
     * reproducible. It is called once at construction to check it: a function
     * that throws, returns a promise, or leaves the array zeroed is rejected
     * with an `InitError`. It must not throw afterwards.
     */
    entropySource?: (bytes: Uint8Array) => void;
}
export interface SyncOptions { subscribe?: boolean; timeoutMilliseconds?: number }
export interface TimeoutOptions { timeoutMilliseconds?: number }
/** `forward` schedules background publication after a successful local write. */
export type WriteSync = "localOnly" | "forward";
export interface AddOptions { sync?: WriteSync }
export interface AddBatch {
    readonly commits?: readonly (CommitInput | BuiltCommitInput)[];
    readonly fragments?: readonly (FragmentInput | BuiltFragmentInput)[];
}
export interface ErrorInfo { name: string; message: string }
export interface SyncStats {
    commitsReceived: number; fragmentsReceived: number;
    commitsSent: number; fragmentsSent: number;
    totalReceived: number; totalSent: number;
    isEmpty: boolean; remoteHeads: CommitId[];
}
/**
 * How a sync round with one peer ended:
 * - `synced`: a connection completed the round, possibly with nothing to exchange (the peer may not have the document).
 * - `unauthorized`: the peer doesn't authorize this node to fetch the document.
 * - `excluded`: local policy doesn't allow disclosing the document to the peer, so nothing was sent.
 * - `unavailable`: no connection completed the round; see `transportErrors`.
 */
export type SyncOutcome = "synced" | "unauthorized" | "excluded" | "unavailable";
/** `success` is `outcome === "synced"`. */
export interface PeerSyncResult { outcome: SyncOutcome; success: boolean; stats: SyncStats; transportErrors: ErrorInfo[] }
/** `success` is true if any tree synced with any peer. */
export interface FullSyncResult { success: boolean; stats: SyncStats; transportErrors: ErrorInfo[] }
/** Keys are lowercase hex. An absent peer has no property (lookup is undefined). */
export type PeerResults = Record<PeerId, PeerSyncResult>;
export interface SedimentreeHeads { id: SedimentreeId; heads: CommitId[] }
export type TransportAudience = { expectedPeerId: PeerId; serviceName?: never } | { serviceName: string; expectedPeerId?: never };

/** `initialDelayMilliseconds` must be positive, and `maxDelayMilliseconds` at least `initialDelayMilliseconds`. */
export interface DialBackoff {
    /** Default: 250. */
    initialDelayMilliseconds?: number;
    /** Default: 30000. */
    maxDelayMilliseconds?: number;
    /** How long a link must last to reset backoff and renew the recovery window. 0 counts every link. Default: 5000. */
    healthyAfterMilliseconds?: number;
}
export interface Dialer {
    /**
     * Open a fresh transport for this attempt, without authenticating or retrying.
     * Never return a cached transport: one this node already holds closes the dial.
     */
    connect(signal: AbortSignal): Promise<Transport>;
}
export interface DialOptions {
    /** Omit to disable automatic retries. */
    retry?: DialBackoff;
    audience: TransportAudience;
    attemptTimeoutMilliseconds?: number;
    /** Maximum settlement wait per startup or recovery window. Omit to never block. */
    settleAfterMilliseconds?: number;
}
export interface DialStatus {
    state: "connecting" | "connected" | "backoff" | "closed";
    peerId?: PeerId;
    lastFailure?: string;
    blocksLookupSettlement: boolean;
}
export interface DialHandle {
    readonly status: DialStatus;
    subscribe(listener: (status: DialStatus) => void): () => void;
    retryNow(): void;
    close(): Promise<void>;
}

/** Data arguments are converted synchronously into owned Rust values before the
 * returned promise is scheduled. No input is consumed or detached. Outputs need
 * no disposal. Services are retained interfaces, not snapshots. */
export class Subduction {
    constructor(options: SubductionOptions);
    free(): void;
    close(): Promise<void>;
    readonly storage: SedimentreeStorage;
    /**
     * Write a batch locally, optionally pushing to existing subscribers. Keys other
     * than `commits` and `fragments` are rejected. A rejection does not prove
     * nothing was written; adding the same records again is safe.
     */
    add(id: SedimentreeId, batch: AddBatch, options?: AddOptions): Promise<void>;
    removeSedimentree(id: SedimentreeId): Promise<void>;
    getBlob(id: SedimentreeId, digest: Digest): Promise<Uint8Array | undefined>;
    getBlobs(id: SedimentreeId): Promise<Uint8Array[]>;
    fetchBlobs(id: SedimentreeId, options?: TimeoutOptions): Promise<Uint8Array[] | undefined>;
    getCommits(id: SedimentreeId): Promise<CommitMetadata[] | undefined>;
    getFragments(id: SedimentreeId): Promise<FragmentMetadata[] | undefined>;
    getHeads(id: SedimentreeId): Promise<CommitId[] | undefined>;
    getAllHeads(): Promise<SedimentreeHeads[]>;
    sedimentreeIds(): Promise<SedimentreeId[]>;
    getConnectedPeerIds(): Promise<PeerId[]>;
    /** The commit's depth under the node's hash metric; above zero marks a fragment boundary. */
    commitDepth(id: CommitId): number;
    loadAndWatch(id: SedimentreeId, options?: LoadAndWatchOptions): WatchStream;
    /** Follow changes to remote peers' heads from now on; see `RemoteHeadsUpdates`. */
    remoteHeads(options?: RemoteHeadsOptions): RemoteHeadsUpdates;
    syncWithPeer(peer: PeerId, id: SedimentreeId, options?: SyncOptions): Promise<PeerSyncResult>;
    syncWithAllPeers(id: SedimentreeId, options?: SyncOptions): Promise<PeerResults>;
    fullSyncWithPeer(peer: PeerId, options?: SyncOptions): Promise<FullSyncResult>;
    fullSyncWithAllPeers(options?: TimeoutOptions): Promise<FullSyncResult>;
    connect(address: string | URL, expectedPeerId: PeerId): Promise<PeerId>;
    connectDiscover(address: string | URL, serviceName?: string): Promise<PeerId>;
    connectLongPoll(address: string, expectedPeerId: PeerId): Promise<PeerId>;
    connectDiscoverLongPoll(address: string, serviceName?: string): Promise<PeerId>;
    dial(dialer: Dialer, options: DialOptions): DialHandle;
    connectTransport(transport: Transport, audience: TransportAudience): Promise<PeerId>;
    acceptTransport(transport: Transport, audience: TransportAudience): Promise<PeerId>;
    static link(a: Subduction, b: Subduction): Promise<void>;
    disconnectFromPeer(peer: PeerId): Promise<boolean>;
    publishEphemeral(topic: Topic, payload: Uint8Array): Promise<void>;
    subscribeEphemeral(topics: readonly Topic[]): Promise<void>;
    unsubscribeEphemeral(topics: readonly Topic[]): Promise<void>;
    registerFrameHandler(handler?: FrameHandler | null): Promise<void>;
    sendKeyhiveMessage(payload: Uint8Array, peer: PeerId): Promise<void>;
    /**
     * Start a keyhive round with a connected peer. This sends a digest check
     * if an earlier round left a syncpoint. Otherwise, it requests a full sync.
     * Requires the `keyhive` option.
     *
     * Only peers that speak Keyhive are synced: ones this node dialed (it
     * opens sync with them on connect) and ones that have sent it a Keyhive
     * frame. Resolves to `true` if a round started, and to `false` for a
     * connected peer that has not spoken Keyhive, which is sent nothing, so a
     * peer with Keyhive off is never sent Keyhive frames. Rejects for a peer
     * that is not connected.
     */
    syncKeyhiveWithPeer(peer: PeerId): Promise<boolean>;
    /**
     * Start a Keyhive round with a connected peer from a full comparison.
     * Requires the `keyhive` option. Resolves to whether a round started,
     * like `syncKeyhiveWithPeer`.
     */
    fullSyncKeyhiveWithPeer(peer: PeerId): Promise<boolean>;
    /**
     * Rebuild the keyhive event cache if keyhive's op count has changed.
     * Replies to peers come from this cache, so call it after keyhive changes.
     * Requires the `keyhive` option.
     */
    refreshKeyhiveCache(): Promise<void>;
}
