export type CommitId = string;
export type SedimentreeId = string;
export type PeerId = string;
export type Digest = string;
export type Topic = string;
export type Checkpoint = string;
export type Depth = number;
export interface BlobMeta { digest: Digest; sizeBytes: bigint }
export interface CommitMetadata {
    sedimentreeId: SedimentreeId;
    head: CommitId;
    parents: CommitId[];
    blobMeta: BlobMeta;
}
export interface FragmentMetadata {
    sedimentreeId: SedimentreeId;
    head: CommitId;
    boundary: CommitId[];
    checkpoints: Checkpoint[];
    blobMeta: BlobMeta;
}
export interface CommitInput {
    readonly head: CommitId;
    readonly parents: readonly CommitId[];
    readonly blob: Uint8Array;
}
export interface FragmentInput {
    readonly head: CommitId;
    readonly boundary: readonly CommitId[];
    readonly checkpoints: readonly Checkpoint[];
    readonly blob: Uint8Array;
}
export interface BatchInput {
    readonly commits?: readonly CommitInput[];
    readonly fragments?: readonly FragmentInput[];
}
export interface BuiltCommitInput { readonly metadata: CommitMetadata; readonly blob: Uint8Array }
export interface BuiltFragmentInput { readonly metadata: FragmentMetadata; readonly blob: Uint8Array }
export interface BuiltBatchInput {
    readonly commits?: readonly BuiltCommitInput[];
    readonly fragments?: readonly BuiltFragmentInput[];
}
export interface SedimentreeData { commits: CommitMetadata[]; fragments: FragmentMetadata[] }
/** A stored commit or fragment, as loaded: its signed envelope and its blob. */
export interface StoredRecord { signed: Uint8Array; blob: Uint8Array }
export interface LoadedRecords { commits: StoredRecord[]; fragments: StoredRecord[] }
/** One record to store. `head` is the commit ID (or the fragment's head).
 * `digest` is canonical, computed by Subduction: key records by
 * `[tree, head, digest]`, and never compute your own. */
export interface RecordInput { head: CommitId; digest: Digest; signed: Uint8Array; blob: Uint8Array }
export interface RecordInputs { commits: RecordInput[]; fragments: RecordInput[] }
/** Heads to load: commit IDs, and fragment heads. */
export interface RecordIds { commits: CommitId[]; fragments: CommitId[] }
/** Signed envelopes only, without blobs. */
export interface RecordMetas { commits: Uint8Array[]; fragments: Uint8Array[] }
/** Trusted, record-level persistence of locally signed or previously verified
 * envelopes, with the same contract as the Rust `Storage` trait. Reloads
 * check encoding and blob agreement, not signatures again. Never use these
 * callbacks to admit unverified externally supplied records.
 *
 * A record is a commit or fragment with its blob. Each record and its blob
 * are stored together or not at all, and saving a record already stored is a
 * no-op. A head can have several records (different blobs, say, one of them
 * bad): keep every distinct one, by digest, up to 4 per head, drop any
 * beyond that, and remember which was stored first. Every load returns
 * exactly one record per head: the first one stored. */
export interface SedimentreeStorage {
    /** Save records. A sedimentree exists exactly when it has a record;
     * Subduction never calls this with both lists empty.
     *
     * Ordering: once this resolves, no later save (to any sedimentree) is ever
     * persisted without these records. A crash may lose recent saves, never an
     * earlier save while it keeps a later one. One IndexedDB readwrite
     * transaction per call satisfies this, because transactions on the same
     * stores commit in order. Browsers do not promise fsync on resolve. */
    saveRecords(id: SedimentreeId, records: RecordInputs): Promise<void>;
    /** For each requested head found, the first record stored. Omit missing heads. */
    loadRecords(id: SedimentreeId, ids: RecordIds): Promise<LoadedRecords>;
    /** Every head in the tree, each with its first record stored. */
    loadAllRecords(id: SedimentreeId): Promise<LoadedRecords>;
    /** Optional: the signed envelopes, without blobs, of exactly the records
     * `loadAllRecords` returns. Hydration reads through it, so a store that
     * keeps blobs apart from envelopes should implement it and not read the
     * blobs. When absent, Subduction uses `loadAllRecords`. */
    loadAllRecordMetas?(id: SedimentreeId): Promise<RecordMetas>;
    /** Delete every record in a sedimentree. Deleting a missing one is a no-op. */
    deleteSedimentree(id: SedimentreeId): Promise<void>;
    /** Every sedimentree with at least one record. */
    loadAllSedimentreeIds(): Promise<SedimentreeId[]>;
    /** Optional: whether `id` has at least one record, as a single lookup.
     * When absent, Subduction scans `loadAllSedimentreeIds`. */
    containsSedimentreeId?(id: SedimentreeId): Promise<boolean>;
}
