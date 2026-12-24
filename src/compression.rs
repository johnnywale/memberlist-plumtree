//! Message compression support for Plumtree.
//!
//! This module provides optional compression for message payloads to reduce
//! bandwidth usage. Compression is only applied when the payload exceeds
//! a configurable threshold.
//!
//! # Supported Algorithms
//!
//! - **Gzip**: Good compression ratio, widely supported
//! - **Zstd**: Better compression ratio and speed, recommended for modern deployments
//!
//! # Wire Format
//!
//! When compression is enabled, the wire format includes a flags byte:
//! ```text
//! [MAGIC:2][flags:1][sender_id:N][message:...]
//! flags: bit 0 = compressed, bits 1-2 = algorithm (0=gzip, 1=zstd)
//! ```
//!
//! # Example
//!
//! ```ignore
//! use memberlist_plumtree::{CompressionConfig, CompressionAlgorithm, PlumtreeConfig};
//!
//! let config = PlumtreeConfig::default()
//!     .with_compression(CompressionConfig {
//!         algorithm: CompressionAlgorithm::Zstd { level: 3 },
//!         min_payload_size: 256,
//!         enabled: true,
//!     });
//! ```

use bytes::Bytes;

/// Compression algorithm selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CompressionAlgorithm {
    /// No compression
    #[default]
    None,
    /// Gzip compression with specified level (1-9)
    Gzip {
        /// Compression level (1-9, higher = better compression, slower)
        level: u32,
    },
    /// Zstd compression with specified level (1-22, default 3)
    Zstd {
        /// Compression level (1-22, higher = better compression, slower)
        level: i32,
    },
}

impl CompressionAlgorithm {
    /// Get the algorithm ID for wire format (2 bits)
    pub fn wire_id(&self) -> u8 {
        match self {
            CompressionAlgorithm::None => 0,
            CompressionAlgorithm::Gzip { .. } => 1,
            CompressionAlgorithm::Zstd { .. } => 2,
        }
    }

    /// Create algorithm from wire ID
    pub fn from_wire_id(id: u8) -> Option<Self> {
        match id {
            0 => Some(CompressionAlgorithm::None),
            1 => Some(CompressionAlgorithm::Gzip { level: 6 }), // Default level for decompression
            2 => Some(CompressionAlgorithm::Zstd { level: 3 }), // Default level for decompression
            _ => None,
        }
    }
}

/// Configuration for message compression.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CompressionConfig {
    /// Whether compression is enabled
    pub enabled: bool,
    /// Compression algorithm to use
    pub algorithm: CompressionAlgorithm,
    /// Minimum payload size to trigger compression (bytes)
    /// Payloads smaller than this are sent uncompressed
    pub min_payload_size: usize,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            algorithm: CompressionAlgorithm::None,
            min_payload_size: 256,
        }
    }
}

impl CompressionConfig {
    /// Create a new compression config with Zstd (recommended)
    pub fn zstd(level: i32) -> Self {
        Self {
            enabled: true,
            algorithm: CompressionAlgorithm::Zstd { level },
            min_payload_size: 256,
        }
    }

    /// Create a new compression config with Gzip
    pub fn gzip(level: u32) -> Self {
        Self {
            enabled: true,
            algorithm: CompressionAlgorithm::Gzip { level },
            min_payload_size: 256,
        }
    }

    /// Set the minimum payload size for compression
    pub fn with_min_size(mut self, size: usize) -> Self {
        self.min_payload_size = size;
        self
    }

    /// Check if compression should be applied to a payload of given size
    pub fn should_compress(&self, payload_size: usize) -> bool {
        self.enabled
            && !matches!(self.algorithm, CompressionAlgorithm::None)
            && payload_size >= self.min_payload_size
    }
}

/// Compression flags byte layout for wire format.
///
/// This module provides constants and functions for encoding/decoding
/// compression metadata in the wire protocol.
#[allow(dead_code)]
pub mod flags {
    /// Bit 0: compression enabled
    pub const COMPRESSED: u8 = 0b0000_0001;
    /// Bits 1-2: algorithm (0=none, 1=gzip, 2=zstd)
    pub const ALGORITHM_MASK: u8 = 0b0000_0110;
    /// Bit shift for algorithm field
    pub const ALGORITHM_SHIFT: u8 = 1;

    /// Create flags byte from compression state and algorithm ID.
    ///
    /// # Arguments
    /// * `compressed` - Whether the payload is compressed
    /// * `algorithm_id` - Algorithm identifier (0=none, 1=gzip, 2=zstd)
    ///
    /// # Returns
    /// Encoded flags byte for wire format
    #[inline]
    pub fn encode(compressed: bool, algorithm_id: u8) -> u8 {
        let mut flags = 0u8;
        if compressed {
            flags |= COMPRESSED;
            flags |= (algorithm_id << ALGORITHM_SHIFT) & ALGORITHM_MASK;
        }
        flags
    }

    /// Decode flags byte into compression state and algorithm ID.
    ///
    /// # Arguments
    /// * `flags` - Encoded flags byte from wire format
    ///
    /// # Returns
    /// Tuple of (compressed, algorithm_id)
    #[inline]
    pub fn decode(flags: u8) -> (bool, u8) {
        let compressed = (flags & COMPRESSED) != 0;
        let algorithm_id = (flags & ALGORITHM_MASK) >> ALGORITHM_SHIFT;
        (compressed, algorithm_id)
    }
}

/// Compress data using the specified algorithm.
///
/// Returns the compressed data, or the original data if compression
/// would make it larger.
#[cfg(feature = "compression")]
pub fn compress(data: &[u8], algorithm: CompressionAlgorithm) -> Result<Bytes, CompressionError> {
    match algorithm {
        CompressionAlgorithm::None => Ok(Bytes::copy_from_slice(data)),
        CompressionAlgorithm::Gzip { level } => compress_gzip(data, level),
        CompressionAlgorithm::Zstd { level } => compress_zstd(data, level),
    }
}

/// Decompress data using the specified algorithm, capping the output size.
///
/// # Security
///
/// `max_output` is a hard bound on the number of decompressed bytes produced.
/// Decompression is streamed and aborted as soon as the bound is exceeded, so a
/// small hostile frame cannot be inflated into a huge allocation
/// (a "decompression bomb"). Callers handling network input must pass their
/// configured maximum message size; see `decompress_payload`.
#[cfg(feature = "compression")]
pub fn decompress(
    data: &[u8],
    algorithm: CompressionAlgorithm,
    max_output: usize,
) -> Result<Bytes, CompressionError> {
    match algorithm {
        CompressionAlgorithm::None => {
            if data.len() > max_output {
                return Err(CompressionError::OutputTooLarge(max_output));
            }
            Ok(Bytes::copy_from_slice(data))
        }
        CompressionAlgorithm::Gzip { .. } => decompress_gzip(data, max_output),
        CompressionAlgorithm::Zstd { .. } => decompress_zstd(data, max_output),
    }
}

/// Read a decoder to end, refusing to produce more than `max_output` bytes.
///
/// Reads through a `take(max_output + 1)` limit: if the extra byte
/// materializes, the stream wanted to expand beyond the cap and we bail out
/// without ever having allocated more than `max_output + 1` bytes.
#[cfg(feature = "compression")]
fn read_to_end_capped<R: std::io::Read>(
    reader: R,
    max_output: usize,
) -> Result<Vec<u8>, CompressionError> {
    use std::io::Read;

    // Cap the reader itself so a hostile stream cannot drive an unbounded
    // allocation, and reserve modestly rather than trusting the header.
    let mut limited = reader.take(max_output as u64 + 1);
    let mut out = Vec::with_capacity(std::cmp::min(max_output, 64 * 1024).saturating_add(1));
    limited
        .read_to_end(&mut out)
        .map_err(|e| CompressionError::DecompressFailed(e.to_string()))?;

    if out.len() > max_output {
        return Err(CompressionError::OutputTooLarge(max_output));
    }

    Ok(out)
}

#[cfg(feature = "compression")]
fn compress_gzip(data: &[u8], level: u32) -> Result<Bytes, CompressionError> {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::new(level));
    encoder
        .write_all(data)
        .map_err(|e| CompressionError::CompressFailed(e.to_string()))?;
    let compressed = encoder
        .finish()
        .map_err(|e| CompressionError::CompressFailed(e.to_string()))?;

    // Only use compressed if it's actually smaller
    if compressed.len() < data.len() {
        Ok(Bytes::from(compressed))
    } else {
        Ok(Bytes::copy_from_slice(data))
    }
}

#[cfg(feature = "compression")]
fn decompress_gzip(data: &[u8], max_output: usize) -> Result<Bytes, CompressionError> {
    use flate2::read::GzDecoder;

    let decompressed = read_to_end_capped(GzDecoder::new(data), max_output)?;
    Ok(Bytes::from(decompressed))
}

#[cfg(feature = "compression")]
fn compress_zstd(data: &[u8], level: i32) -> Result<Bytes, CompressionError> {
    let compressed = zstd::encode_all(data, level)
        .map_err(|e| CompressionError::CompressFailed(e.to_string()))?;

    // Only use compressed if it's actually smaller
    if compressed.len() < data.len() {
        Ok(Bytes::from(compressed))
    } else {
        Ok(Bytes::copy_from_slice(data))
    }
}

#[cfg(feature = "compression")]
fn decompress_zstd(data: &[u8], max_output: usize) -> Result<Bytes, CompressionError> {
    // `zstd::decode_all` allocates from the frame's declared content size and
    // has no output bound, so stream through a capped reader instead.
    let decoder = zstd::stream::read::Decoder::new(data)
        .map_err(|e| CompressionError::DecompressFailed(e.to_string()))?;
    let decompressed = read_to_end_capped(decoder, max_output)?;
    Ok(Bytes::from(decompressed))
}

// Stub implementations when compression feature is disabled.
// `compress` passes data through unchanged, so callers send it uncompressed.
// `decompress` must not do the same: see below.
#[cfg(not(feature = "compression"))]
#[allow(dead_code)]
pub fn compress(data: &[u8], _algorithm: CompressionAlgorithm) -> Result<Bytes, CompressionError> {
    Ok(Bytes::copy_from_slice(data))
}

#[cfg(not(feature = "compression"))]
#[allow(dead_code)]
pub fn decompress(
    data: &[u8],
    algorithm: CompressionAlgorithm,
    max_output: usize,
) -> Result<Bytes, CompressionError> {
    // A peer built with `compression` can send compressed payloads. Returning
    // them as-is would hand the application still-compressed bytes that it
    // cannot tell apart from a real message.
    if !matches!(algorithm, CompressionAlgorithm::None) {
        return Err(CompressionError::DecompressFailed(
            "payload is compressed but this build lacks the `compression` feature".to_string(),
        ));
    }
    if data.len() > max_output {
        return Err(CompressionError::OutputTooLarge(max_output));
    }
    Ok(Bytes::copy_from_slice(data))
}

/// Compression error types.
#[derive(Debug, Clone)]
pub enum CompressionError {
    /// Compression failed
    CompressFailed(String),
    /// Decompression failed
    DecompressFailed(String),
    /// Unknown algorithm
    UnknownAlgorithm(u8),
    /// Decompressed output exceeded the allowed limit (decompression bomb).
    ///
    /// Carries the limit that was exceeded, in bytes.
    OutputTooLarge(usize),
}

impl std::fmt::Display for CompressionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CompressionError::CompressFailed(e) => write!(f, "compression failed: {}", e),
            CompressionError::DecompressFailed(e) => write!(f, "decompression failed: {}", e),
            CompressionError::UnknownAlgorithm(id) => {
                write!(f, "unknown compression algorithm: {}", id)
            }
            CompressionError::OutputTooLarge(limit) => {
                write!(
                    f,
                    "decompressed output exceeds limit of {} bytes; refusing to expand further",
                    limit
                )
            }
        }
    }
}

impl std::error::Error for CompressionError {}

/// Compression statistics for monitoring.
#[derive(Debug, Default, Clone)]
pub struct CompressionStats {
    /// Total bytes before compression
    pub bytes_in: u64,
    /// Total bytes after compression
    pub bytes_out: u64,
    /// Number of messages compressed
    pub messages_compressed: u64,
    /// Number of messages skipped (too small or no benefit)
    pub messages_skipped: u64,
}

impl CompressionStats {
    /// Calculate compression ratio (1.0 = no compression, 0.5 = 50% reduction)
    pub fn ratio(&self) -> f64 {
        if self.bytes_in == 0 {
            1.0
        } else {
            self.bytes_out as f64 / self.bytes_in as f64
        }
    }

    /// Calculate bytes saved
    pub fn bytes_saved(&self) -> u64 {
        self.bytes_in.saturating_sub(self.bytes_out)
    }

    /// Record a compression operation
    pub fn record(&mut self, original_size: usize, compressed_size: usize) {
        self.bytes_in += original_size as u64;
        self.bytes_out += compressed_size as u64;
        if compressed_size < original_size {
            self.messages_compressed += 1;
        } else {
            self.messages_skipped += 1;
        }
    }

    /// Record a skipped compression (below threshold)
    pub fn record_skipped(&mut self, size: usize) {
        self.bytes_in += size as u64;
        self.bytes_out += size as u64;
        self.messages_skipped += 1;
    }
}

/// Compress a payload for broadcast.
///
/// If compression is enabled and the payload is large enough, compresses the data
/// and prepends a header byte indicating the compression algorithm.
///
/// # Wire Format
/// - Byte 0: flags (bit 0 = compressed, bits 1-2 = algorithm)
/// - Bytes 1..N: payload data (compressed or raw)
///
/// # Returns
/// - `(compressed_payload, Some((original_size, compressed_size)))` if compression was applied
/// - `(header + original_payload, None)` if compression was skipped
pub fn compress_payload(
    payload: &[u8],
    config: &CompressionConfig,
) -> (Bytes, Option<(usize, usize)>) {
    use bytes::BufMut;

    let original_size = payload.len();

    // Check if compression should be applied
    if !config.should_compress(original_size) {
        // No compression - prepend flags byte (0 = not compressed)
        let mut result = bytes::BytesMut::with_capacity(1 + original_size);
        result.put_u8(0); // flags: not compressed
        result.put_slice(payload);
        return (result.freeze(), None);
    }

    // Try to compress
    match compress(payload, config.algorithm) {
        Ok(compressed) => {
            let compressed_size = compressed.len();

            // Only use compression if it actually saves space
            if compressed_size < original_size {
                let flags = flags::encode(true, config.algorithm.wire_id());
                let mut result = bytes::BytesMut::with_capacity(1 + compressed_size);
                result.put_u8(flags);
                result.put_slice(&compressed);
                (result.freeze(), Some((original_size, compressed_size)))
            } else {
                // Compression didn't help, send uncompressed
                let mut result = bytes::BytesMut::with_capacity(1 + original_size);
                result.put_u8(0); // flags: not compressed
                result.put_slice(payload);
                (result.freeze(), None)
            }
        }
        Err(_) => {
            // Compression failed, send uncompressed
            let mut result = bytes::BytesMut::with_capacity(1 + original_size);
            result.put_u8(0); // flags: not compressed
            result.put_slice(payload);
            (result.freeze(), None)
        }
    }
}

/// Decompress a payload received from the network.
///
/// Checks the header byte and decompresses if needed.
///
/// # Arguments
/// - `payload`: The received payload with header byte
/// - `max_output`: Hard cap on decompressed size, in bytes. Frames that would
///   expand past this are rejected with [`CompressionError::OutputTooLarge`]
///   rather than allocated.
///
/// # Returns
/// - `Ok(decompressed_data)` on success
/// - `Err(CompressionError)` if decompression fails or exceeds `max_output`
///
/// # Security
///
/// This is the receive path for untrusted network input; `max_output` is what
/// stops a decompression bomb. Pass the transport's configured maximum message
/// size, never `usize::MAX`.
pub fn decompress_payload(payload: &[u8], max_output: usize) -> Result<Bytes, CompressionError> {
    if payload.is_empty() {
        return Ok(Bytes::new());
    }

    let flags_byte = payload[0];
    let data = &payload[1..];

    let (compressed, algorithm_id) = flags::decode(flags_byte);

    if !compressed {
        // Not compressed, return data as-is
        if data.len() > max_output {
            return Err(CompressionError::OutputTooLarge(max_output));
        }
        return Ok(Bytes::copy_from_slice(data));
    }

    // Decompress using the indicated algorithm
    let algorithm = CompressionAlgorithm::from_wire_id(algorithm_id)
        .ok_or(CompressionError::UnknownAlgorithm(algorithm_id))?;

    decompress(data, algorithm, max_output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compression_config_default() {
        let config = CompressionConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.min_payload_size, 256);
    }

    #[test]
    fn test_compression_config_zstd() {
        let config = CompressionConfig::zstd(3);
        assert!(config.enabled);
        assert!(matches!(
            config.algorithm,
            CompressionAlgorithm::Zstd { level: 3 }
        ));
    }

    #[test]
    fn test_compression_config_gzip() {
        let config = CompressionConfig::gzip(6);
        assert!(config.enabled);
        assert!(matches!(
            config.algorithm,
            CompressionAlgorithm::Gzip { level: 6 }
        ));
    }

    #[test]
    fn test_should_compress() {
        let config = CompressionConfig::zstd(3).with_min_size(100);

        assert!(!config.should_compress(50)); // Too small
        assert!(config.should_compress(100)); // Exactly threshold
        assert!(config.should_compress(1000)); // Large enough

        let disabled = CompressionConfig::default();
        assert!(!disabled.should_compress(1000)); // Disabled
    }

    #[test]
    fn test_flags_encode_decode() {
        // No compression
        let flags = flags::encode(false, 0);
        let (compressed, _algo) = flags::decode(flags);
        assert!(!compressed);

        // Gzip
        let flags = flags::encode(true, 1);
        let (compressed, algo) = flags::decode(flags);
        assert!(compressed);
        assert_eq!(algo, 1);

        // Zstd
        let flags = flags::encode(true, 2);
        let (compressed, algo) = flags::decode(flags);
        assert!(compressed);
        assert_eq!(algo, 2);
    }

    #[test]
    fn test_algorithm_wire_id() {
        assert_eq!(CompressionAlgorithm::None.wire_id(), 0);
        assert_eq!(CompressionAlgorithm::Gzip { level: 6 }.wire_id(), 1);
        assert_eq!(CompressionAlgorithm::Zstd { level: 3 }.wire_id(), 2);
    }

    #[test]
    fn test_algorithm_from_wire_id() {
        assert!(matches!(
            CompressionAlgorithm::from_wire_id(0),
            Some(CompressionAlgorithm::None)
        ));
        assert!(matches!(
            CompressionAlgorithm::from_wire_id(1),
            Some(CompressionAlgorithm::Gzip { .. })
        ));
        assert!(matches!(
            CompressionAlgorithm::from_wire_id(2),
            Some(CompressionAlgorithm::Zstd { .. })
        ));
        assert!(CompressionAlgorithm::from_wire_id(3).is_none());
    }

    #[cfg(feature = "compression")]
    #[test]
    fn test_gzip_roundtrip() {
        // Use a larger, repetitive payload that compresses well
        let original: Vec<u8> = (0..1000)
            .flat_map(|_| b"Hello, World! ".iter().copied())
            .collect();
        let compressed = compress(&original, CompressionAlgorithm::Gzip { level: 6 }).unwrap();

        // Should actually compress (smaller than original)
        assert!(compressed.len() < original.len(), "Data should compress");

        let decompressed = decompress(
            &compressed,
            CompressionAlgorithm::Gzip { level: 6 },
            1 << 20,
        )
        .unwrap();
        assert_eq!(original.as_slice(), decompressed.as_ref());
    }

    #[cfg(feature = "compression")]
    #[test]
    fn test_zstd_roundtrip() {
        // Use a larger, repetitive payload that compresses well
        let original: Vec<u8> = (0..1000)
            .flat_map(|_| b"Hello, World! ".iter().copied())
            .collect();
        let compressed = compress(&original, CompressionAlgorithm::Zstd { level: 3 }).unwrap();

        // Should actually compress (smaller than original)
        assert!(compressed.len() < original.len(), "Data should compress");

        let decompressed = decompress(
            &compressed,
            CompressionAlgorithm::Zstd { level: 3 },
            1 << 20,
        )
        .unwrap();
        assert_eq!(original.as_slice(), decompressed.as_ref());
    }

    #[cfg(feature = "compression")]
    #[test]
    fn test_compression_benefit() {
        // Create a large repetitive payload that compresses well
        let original: Vec<u8> = (0..1000).map(|i| (i % 10) as u8).collect();

        let compressed = compress(&original, CompressionAlgorithm::Zstd { level: 3 }).unwrap();

        // Should be significantly smaller
        assert!(
            compressed.len() < original.len(),
            "Compressed {} -> {} bytes",
            original.len(),
            compressed.len()
        );
    }

    #[test]
    fn test_compression_stats() {
        let mut stats = CompressionStats::default();

        stats.record(1000, 500); // 50% compression
        assert_eq!(stats.bytes_in, 1000);
        assert_eq!(stats.bytes_out, 500);
        assert_eq!(stats.messages_compressed, 1);
        assert_eq!(stats.bytes_saved(), 500);
        assert!((stats.ratio() - 0.5).abs() < 0.001);

        stats.record(100, 100); // No benefit
        assert_eq!(stats.messages_skipped, 1);
    }

    #[test]
    fn test_compress_decompress_payload_no_compression() {
        let config = CompressionConfig::default(); // disabled
        let original = b"Hello, world!";

        let (compressed, stats) = compress_payload(original, &config);
        assert!(stats.is_none(), "No compression stats when disabled");

        let decompressed = decompress_payload(&compressed, 1 << 20).unwrap();
        assert_eq!(decompressed.as_ref(), original);
    }

    #[cfg(feature = "compression")]
    #[test]
    fn test_compress_decompress_payload_zstd_end_to_end() {
        let config = CompressionConfig::zstd(3).with_min_size(10);

        // Create a payload large enough to trigger compression and benefit from it
        let original: Vec<u8> = (0..500)
            .flat_map(|_| b"repetitive data for compression test ".iter().copied())
            .collect();

        let (compressed, stats) = compress_payload(&original, &config);

        // Should have compression stats since payload exceeds min_size
        assert!(stats.is_some(), "Should compress data above threshold");
        let (orig_size, compressed_size) = stats.unwrap();
        assert_eq!(orig_size, original.len());
        assert!(
            compressed_size < original.len(),
            "Compressed size {} should be less than original {}",
            compressed_size,
            original.len()
        );

        // Decompress and verify round-trip
        let decompressed = decompress_payload(&compressed, 1 << 20).unwrap();
        assert_eq!(decompressed.as_ref(), original.as_slice());
    }

    #[cfg(feature = "compression")]
    #[test]
    fn test_compress_decompress_payload_gzip_end_to_end() {
        let config = CompressionConfig::gzip(6).with_min_size(10);

        let original: Vec<u8> = (0..500)
            .flat_map(|_| b"repetitive data for gzip test ".iter().copied())
            .collect();

        let (compressed, stats) = compress_payload(&original, &config);
        assert!(stats.is_some(), "Should compress data above threshold");

        let decompressed = decompress_payload(&compressed, 1 << 20).unwrap();
        assert_eq!(decompressed.as_ref(), original.as_slice());
    }

    #[cfg(feature = "compression")]
    #[test]
    fn test_compress_payload_below_threshold_skips_compression() {
        let config = CompressionConfig::zstd(3).with_min_size(1000);

        // Payload is below min_payload_size
        let original = b"small payload";

        let (compressed, stats) = compress_payload(original, &config);
        assert!(
            stats.is_none(),
            "Should skip compression for small payloads"
        );

        // Should still decompress correctly (passes through uncompressed)
        let decompressed = decompress_payload(&compressed, 1 << 20).unwrap();
        assert_eq!(decompressed.as_ref(), original.as_slice());
    }

    #[cfg(not(feature = "compression"))]
    #[test]
    fn test_compressed_payload_is_rejected_without_the_feature() {
        // zstd flags byte followed by bytes this build cannot decode.
        let payload = [flags::encode(true, 2), 0x28, 0xb5, 0x2f, 0xfd];
        assert!(decompress_payload(&payload, 1024).is_err());

        // Uncompressed payloads still pass.
        let raw = decompress_payload(&[0, b'h', b'i'], 1024).unwrap();
        assert_eq!(raw.as_ref(), b"hi");
    }
}
