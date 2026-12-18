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
     * sorted and deduplicated. Return quickly and do not call back into
     * Subduction synchronously; schedule such calls (e.g. `queueMicrotask`).
     */
    onRemoteHeads?: (id: SedimentreeId, peer: PeerId, heads: CommitId[]) => void;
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
}
export interface SyncOptions { subscribe?: boolean; timeoutMilliseconds?: number }
export interface TimeoutOptions { timeoutMilliseconds?: number }
export interface FragmentRequested { head: CommitId; depth: number }
export interface ErrorInfo { name: string; message: string }
export interface SyncStats {
    commitsReceived: number; fragmentsReceived: number;
    commitsSent: number; fragmentsSent: number;
    totalReceived: number; totalSent: number;
    isEmpty: boolean; remoteHeads: CommitId[];
}
export interface PeerSyncResult { success: boolean; stats: SyncStats; transportErrors: ErrorInfo[] }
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
    storeCommit(id: SedimentreeId, commit: CommitInput): Promise<FragmentRequested | undefined>;
    addCommit(id: SedimentreeId, commit: CommitInput): Promise<FragmentRequested | undefined>;
    storeFragment(id: SedimentreeId, fragment: FragmentInput): Promise<void>;
    addFragment(id: SedimentreeId, fragment: FragmentInput): Promise<void>;
    storeBatch(id: SedimentreeId, batch: BatchInput): Promise<void>;
    addBatch(id: SedimentreeId, batch: BatchInput, options?: TimeoutOptions): Promise<PeerResults>;
    storeBuiltBatch(id: SedimentreeId, batch: BuiltBatchInput): Promise<void>;
    addBuiltBatch(id: SedimentreeId, batch: BuiltBatchInput, options?: TimeoutOptions): Promise<PeerResults>;
    storeCommitsBatch(id: SedimentreeId, commits: readonly CommitInput[]): Promise<void>;
    addCommitsBatch(id: SedimentreeId, commits: readonly CommitInput[], options?: TimeoutOptions): Promise<PeerResults>;
    storeFragmentsBatch(id: SedimentreeId, fragments: readonly FragmentInput[]): Promise<void>;
    addFragmentsBatch(id: SedimentreeId, fragments: readonly FragmentInput[], options?: TimeoutOptions): Promise<PeerResults>;
    storeSedimentree(id: SedimentreeId, tree: SedimentreeData, blobs: readonly Uint8Array[]): Promise<void>;
    addSedimentree(id: SedimentreeId, tree: SedimentreeData, blobs: readonly Uint8Array[], options?: TimeoutOptions): Promise<PeerResults>;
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
    commitDepth(id: CommitId): number;
    loadAndWatch(id: SedimentreeId, options?: LoadAndWatchOptions): WatchStream;
    syncWithPeer(peer: PeerId, id: SedimentreeId, options?: SyncOptions): Promise<PeerSyncResult>;
    syncWithAllPeers(id: SedimentreeId, options?: SyncOptions): Promise<PeerResults>;
    fullSyncWithPeer(peer: PeerId, options?: SyncOptions): Promise<PeerSyncResult>;
    fullSyncWithAllPeers(options?: TimeoutOptions): Promise<PeerSyncResult>;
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
     */
    syncKeyhiveWithPeer(peer: PeerId): Promise<void>;
    /** Start a keyhive round with a connected peer from a full comparison. Requires the `keyhive` option. */
    fullSyncKeyhiveWithPeer(peer: PeerId): Promise<void>;
    /**
     * Rebuild the keyhive event cache if keyhive's op count has changed.
     * Replies to peers come from this cache, so call it after keyhive changes.
     * Requires the `keyhive` option.
     */
    refreshKeyhiveCache(): Promise<void>;
}
