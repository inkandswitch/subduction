//! Error types for the canonical binary codec.

use thiserror::Error;

/// What type of data was being read when a buffer underflow occurred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadingType {
    /// Reading a u8.
    U8,
    /// Reading a u16.
    U16,
    /// Reading a u32.
    U32,
    /// Reading a u64.
    U64,
    /// Reading a fixed-size array.
    Array {
        /// Size of the array.
        size: usize,
    },
    /// Reading a byte slice.
    Slice {
        /// Length of the slice.
        len: usize,
    },
}

impl core::fmt::Display for ReadingType {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::U8 => write!(f, "u8"),
            Self::U16 => write!(f, "u16"),
            Self::U32 => write!(f, "u32"),
            Self::U64 => write!(f, "u64"),
            Self::Array { size } => write!(f, "[u8; {size}]"),
            Self::Slice { len } => write!(f, "&[u8] (len {len})"),
        }
    }
}

/// Buffer underflow when reading a primitive type.
///
/// Returned by primitive decode functions (`u8`, `u16`, etc.) that can only fail
/// due to insufficient bytes. Converts into [`DecodeError`] via `?`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("buffer too short reading {reading} at offset {offset}: need {need} bytes, have {have}")]
pub struct BufferTooShort {
    /// What type was being read.
    pub reading: ReadingType,
    /// Offset where the read was attempted.
    pub offset: usize,
    /// Minimum bytes needed from offset.
    pub need: usize,
    /// Actual bytes available from offset.
    pub have: usize,
}

/// Schema header doesn't match expected value.
///
/// For a decoder that reads one message type. A decoder that dispatches on
/// the schema to several returns [`UnknownSchema`] instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error(
    "invalid schema: expected {}, got {}",
    expected.escape_ascii(),
    got.escape_ascii()
)]
pub struct InvalidSchema {
    /// Expected schema bytes.
    pub expected: [u8; 4],
    /// Actual schema bytes found.
    pub got: [u8; 4],
}

/// Schema header names none of the message types a dispatching decoder
/// accepts.
///
/// Usually a peer on another protocol version, so it names what arrived and
/// everything that would have been read:
///
/// ```
/// use sedimentree_core::codec::error::UnknownSchema;
///
/// const ACCEPTED: &[[u8; 4]] = &[*b"SUM\x00", *b"SUK\x01"];
///
/// let error = UnknownSchema {
///     got: *b"SUK\x00",
///     accepted: ACCEPTED,
/// };
/// assert_eq!(
///     error.to_string(),
///     r"unknown schema SUK\x00: accepts SUM\x00, SUK\x01"
/// );
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub struct UnknownSchema {
    /// Schema bytes found.
    pub got: [u8; 4],
    /// The schemas the decoder dispatches on.
    pub accepted: &'static [[u8; 4]],
}

impl core::fmt::Display for UnknownSchema {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "unknown schema {}: accepts ", self.got.escape_ascii())?;
        for (i, schema) in self.accepted.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{}", schema.escape_ascii())?;
        }
        Ok(())
    }
}

/// Array elements are not in sorted order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("array not sorted at index {index}")]
pub struct UnsortedArray {
    /// Index where sort violation was detected.
    pub index: usize,
}

/// Enum discriminant/tag is not recognized.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("invalid enum tag {tag:#04x} for {type_name}")]
pub struct InvalidEnumTag {
    /// The invalid tag value.
    pub tag: u8,
    /// Name of the enum type.
    pub type_name: &'static str,
}

/// Declared size doesn't match actual data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("size mismatch: declared {declared}, actual {actual}")]
pub struct SizeMismatch {
    /// Size declared in the message.
    pub declared: usize,
    /// Actual size of the data.
    pub actual: usize,
}

/// [`BlobMeta`](crate::blob::BlobMeta) size exceeds maximum allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("blob too large: {size} bytes, max {max}")]
pub struct BlobTooLarge {
    /// Size of the blob.
    pub size: u64,
    /// Maximum allowed size.
    pub max: u64,
}

/// Array has too many elements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("{field} has too many elements: {count}, max {max}")]
pub struct ArrayTooLarge {
    /// Number of elements.
    pub count: usize,
    /// Maximum allowed.
    pub max: usize,
    /// Name of the array field.
    pub field: &'static str,
}

/// Duplicate element in array.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("duplicate element in {field} at index {index}")]
pub struct DuplicateElement {
    /// Index where duplicate was found.
    pub index: usize,
    /// Name of the array field.
    pub field: &'static str,
}

/// Schema discriminant doesn't match expected value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("invalid discriminant: expected {expected:#04x}, got {got:#04x}")]
pub struct InvalidDiscriminant {
    /// Expected discriminant byte.
    pub expected: u8,
    /// Actual discriminant byte found.
    pub got: u8,
}

/// Failed to decode a bijou64-encoded value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("bijou64 decode error at offset {offset}: {kind}")]
pub struct Bijou64Error {
    /// Offset where the bijou64 decoding was attempted.
    pub offset: usize,
    /// The underlying bijou64 error.
    pub kind: bijoux::u64::DecodeError,
}

/// Errors that can occur during decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum DecodeError {
    /// Buffer is too short when reading a specific primitive type.
    #[error(transparent)]
    BufferTooShort(#[from] BufferTooShort),

    /// Message is smaller than minimum required size for its type.
    #[error("{type_name} too short: need {need} bytes, have {have}")]
    MessageTooShort {
        /// Name of the message/payload type.
        type_name: &'static str,
        /// Minimum bytes required.
        need: usize,
        /// Actual bytes available.
        have: usize,
    },

    /// Schema header doesn't match expected value.
    #[error(transparent)]
    InvalidSchema(#[from] InvalidSchema),

    /// Schema header names none of the message types a dispatching decoder
    /// accepts.
    #[error(transparent)]
    UnknownSchema(#[from] UnknownSchema),

    /// Protocol version is not supported.
    #[error("unsupported protocol version: {0}")]
    UnsupportedVersion(u8),

    /// Ed25519 signature verification failed.
    #[error("invalid signature")]
    InvalidSignature,

    /// Ed25519 verifying key is invalid.
    #[error("invalid verifying key")]
    InvalidVerifyingKey,

    /// Array elements are not in sorted order.
    #[error(transparent)]
    UnsortedArray(#[from] UnsortedArray),

    /// Enum discriminant/tag is not recognized.
    #[error(transparent)]
    InvalidEnumTag(#[from] InvalidEnumTag),

    /// Schema discriminant doesn't match expected value.
    #[error(transparent)]
    InvalidDiscriminant(#[from] InvalidDiscriminant),

    /// Declared size doesn't match actual data.
    #[error(transparent)]
    SizeMismatch(#[from] SizeMismatch),

    /// [`BlobMeta`](crate::blob::BlobMeta) size exceeds maximum allowed.
    #[error(transparent)]
    BlobTooLarge(#[from] BlobTooLarge),

    /// Array has too many elements.
    #[error(transparent)]
    ArrayTooLarge(#[from] ArrayTooLarge),

    /// Duplicate element in array.
    #[error(transparent)]
    DuplicateElement(#[from] DuplicateElement),

    /// Failed to decode a bijou64-encoded value.
    #[error(transparent)]
    Bijou64(#[from] Bijou64Error),
}
