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
/** A stored commit or fragment: its signed envelope and its blob. */
export interface StoredRecord { signed: Uint8Array; blob: Uint8Array }
export interface StoredRecords { commits: StoredRecord[]; fragments: StoredRecord[] }
/** A record to save. `head` is the commit ID (or the fragment's head). */
export interface RecordInput { head: CommitId; signed: Uint8Array; blob: Uint8Array }
/** Signed envelopes only, without blobs. */
export interface StoredSigned { commits: Uint8Array[]; fragments: Uint8Array[] }
/** Trusted, record-level persistence of locally signed or previously verified
 * envelopes. Reloads check encoding and blob agreement, not signatures again.
 * Never use these callbacks to admit unverified externally supplied records.
 *
 * A record is a commit or fragment with its blob, keyed within a sedimentree by
 * its head. Each record and its blob are stored together or not at all.
 * Saving a record that is already stored is a no-op. */
export interface SedimentreeStorage {
    /** Save records and return how many were given (commits + fragments).
     *
     * Registration: a successful save registers `id` in the same write, even
     * when both lists are empty. A failed save must not register it.
     *
     * Ordering: once this resolves, no later save (to any sedimentree) is ever
     * persisted without these records. A crash may lose recent saves, never an
     * earlier save while it keeps a later one. One IndexedDB readwrite
     * transaction per call satisfies this, because transactions on the same
     * stores commit in order. Browsers do not promise fsync on resolve. */
    saveRecords(id: SedimentreeId, commits: RecordInput[], fragments: RecordInput[]): Promise<number>;
    /** Load the requested commits and fragments by head. Omit missing heads. */
    loadRecords(id: SedimentreeId, commits: CommitId[], fragments: CommitId[]): Promise<StoredRecords>;
    /** Load every record in a sedimentree. If several payloads share one head,
     * return at least one of them. */
    loadAllRecords(id: SedimentreeId): Promise<StoredRecords>;
    /** The signed envelopes of every record, without blobs: the hydration
     * read. It must describe the same records as `loadAllRecords`, with the
     * same representatives for duplicate heads. Stores that keep blobs apart
     * from envelopes should not read the blobs here; stores that keep them
     * together can read the same rows and drop the blobs. */
    loadAllSigned(id: SedimentreeId): Promise<StoredSigned>;
    /** Delete every stored payload for the given heads. Ignore missing heads.
     * The sedimentree stays registered. */
    deleteRecords(id: SedimentreeId, commits: CommitId[], fragments: CommitId[]): Promise<void>;
    /** Delete every record in a sedimentree, and its registration. */
    deleteSedimentree(id: SedimentreeId): Promise<void>;
    /** Every registered sedimentree, including those with no records. */
    loadAllSedimentreeIds(): Promise<SedimentreeId[]>;
    /** Optional single-key registration lookup. When absent, Subduction scans
     * `loadAllSedimentreeIds`. */
    containsSedimentreeId?(id: SedimentreeId): Promise<boolean>;
}
