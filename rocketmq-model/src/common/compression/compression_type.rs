// Copyright 2023 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::Read;
use std::io::Write;

use bytes::Buf;
use bytes::Bytes;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flate2::Compression;
use lz4rip::frame::BlockMode;
use lz4rip::frame::FrameDecoder;
use lz4rip::frame::FrameEncoder;
use lz4rip::frame::FrameInfo;
use rocketmq_error::Result;

use crate::common::sys_flag::message_sys_flag::MessageSysFlag;

/// Magic number that starts an LZ4 frame, as it appears on the wire.
const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4D, 0x18];

#[derive(Debug, PartialEq, Copy, Clone)]
pub enum CompressionType {
    LZ4,
    Zstd,
    Zlib,
}

impl CompressionType {
    pub fn try_of(name: &str) -> Result<Self> {
        let name = name.trim();
        if name.eq_ignore_ascii_case("LZ4") {
            Ok(Self::LZ4)
        } else if name.eq_ignore_ascii_case("ZSTD") {
            Ok(Self::Zstd)
        } else if name.eq_ignore_ascii_case("ZLIB") {
            Ok(Self::Zlib)
        } else {
            Err(crate::error::invalid_configuration("rocketmq.message.compressType"))
        }
    }

    pub fn of(name: &str) -> Result<Self> {
        Self::try_of(name)
    }

    pub fn try_find_by_value(value: i32) -> Result<Self> {
        match value {
            1 => Ok(Self::LZ4),
            2 => Ok(Self::Zstd),
            0 | 3 => Ok(Self::Zlib),
            _ => Err(crate::error::serialization_decode_failed(
                "compression",
                format!("unknown compression type value: {value}"),
            )),
        }
    }

    pub fn find_by_value(value: i32) -> Result<Self> {
        Self::try_find_by_value(value)
    }

    pub fn get_compression_flag(&self) -> i32 {
        match self {
            Self::LZ4 => MessageSysFlag::COMPRESSION_LZ4_TYPE,
            Self::Zstd => MessageSysFlag::COMPRESSION_ZSTD_TYPE,
            Self::Zlib => MessageSysFlag::COMPRESSION_ZLIB_TYPE,
        }
    }

    pub fn compression(&self, data: &[u8]) -> Result<Bytes> {
        self.try_compression(data)
    }

    pub fn try_compression(&self, data: &[u8]) -> Result<Bytes> {
        match self {
            CompressionType::LZ4 => {
                // Java RocketMQ reads and writes LZ4 frames (lz4-java
                // `LZ4FrameOutputStream`), which must use independent blocks.
                let frame_info = FrameInfo::new().block_mode(BlockMode::Independent);
                let mut encoder = FrameEncoder::with_frame_info(frame_info, Vec::new());
                encoder
                    .write_all(data)
                    .map_err(|error| crate::error::serialization_source("encode", "compression", error))?;
                let compressed = encoder
                    .finish()
                    .map_err(|error| crate::error::serialization_source("encode", "compression", error))?;
                Ok(Bytes::from(compressed))
            }
            CompressionType::Zstd => {
                let compressed = zstd::encode_all(data.reader(), 5)
                    .map_err(|error| crate::error::serialization_source("encode", "compression", error))?;
                Ok(Bytes::from(compressed))
            }
            CompressionType::Zlib => {
                let mut zlib_encoder = ZlibEncoder::new(Vec::new(), Compression::default());
                zlib_encoder
                    .write_all(data)
                    .map_err(|error| crate::error::serialization_source("encode", "compression", error))?;
                let result = zlib_encoder
                    .finish()
                    .map_err(|error| crate::error::serialization_source("encode", "compression", error))?;
                Ok(Bytes::from(result))
            }
        }
    }

    pub fn decompression(&self, data: &[u8]) -> Result<Bytes> {
        self.try_decompression(data)
    }

    pub fn try_decompression(&self, data: &[u8]) -> Result<Bytes> {
        match self {
            CompressionType::LZ4 => {
                if !data.starts_with(&LZ4_FRAME_MAGIC) {
                    return decompress_size_prepended_lz4(data).map(Bytes::from);
                }
                let mut decompressed = Vec::new();
                FrameDecoder::new(data)
                    .read_to_end(&mut decompressed)
                    .map_err(|error| crate::error::serialization_source("decode", "compression", error))?;
                Ok(Bytes::from(decompressed))
            }
            CompressionType::Zstd => {
                let compressed = zstd::decode_all(data.reader())
                    .map_err(|error| crate::error::serialization_source("decode", "compression", error))?;
                Ok(Bytes::from(compressed))
            }
            CompressionType::Zlib => {
                let mut zlib_encoder = ZlibDecoder::new(data.reader());
                let mut decompressed_data = Vec::new();
                zlib_encoder
                    .read_to_end(&mut decompressed_data)
                    .map_err(|error| crate::error::serialization_source("decode", "compression", error))?;
                Ok(Bytes::from(decompressed_data))
            }
        }
    }
}

/// Decodes an LZ4 body written by earlier rocketmq-rust versions: the
/// uncompressed size as a little-endian `u32`, then one raw LZ4 block.
fn decompress_size_prepended_lz4(data: &[u8]) -> Result<Vec<u8>> {
    let (size, block) = data
        .split_first_chunk::<4>()
        .ok_or_else(|| crate::error::serialization_decode_failed("compression", "lz4 body without size"))?;
    let size = u32::from_le_bytes(*size) as usize;
    let decompressed = lz4rip::block::decompress(block, size)
        .map_err(|error| crate::error::serialization_source("decode", "compression", error))?;
    if decompressed.len() != size {
        return Err(crate::error::serialization_decode_failed(
            "compression",
            "lz4 body shorter than its size",
        ));
    }
    Ok(decompressed)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn try_find_by_value_rejects_unknown_type() {
        let error = CompressionType::try_find_by_value(7).expect_err("unknown compression type should error");

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_SERIALIZATION_FAILED);
    }

    #[test]
    fn try_of_accepts_java_names_case_insensitive() {
        assert_eq!(
            CompressionType::try_of(" lz4 ").expect("LZ4 should parse"),
            CompressionType::LZ4
        );
        assert_eq!(
            CompressionType::try_of("zstd").expect("ZSTD should parse"),
            CompressionType::Zstd
        );
        assert_eq!(
            CompressionType::try_of("ZLIB").expect("ZLIB should parse"),
            CompressionType::Zlib
        );
    }

    #[test]
    fn try_of_rejects_unknown_name_without_panic() {
        let error = CompressionType::try_of("snappy").expect_err("unknown compression name should error");

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_CONFIGURATION_INVALID);
    }

    #[test]
    fn legacy_entrypoints_return_typed_errors_without_panic() {
        let name_error = CompressionType::of("snappy").expect_err("unknown compression name should error");
        assert_eq!(name_error.descriptor(), &rocketmq_error::CORE_CONFIGURATION_INVALID);

        let value_error = CompressionType::find_by_value(7).expect_err("unknown compression value should error");
        assert_eq!(value_error.descriptor(), &rocketmq_error::CORE_SERIALIZATION_FAILED);

        let body_error = CompressionType::Zstd
            .decompression(b"not-zstd")
            .expect_err("invalid compressed body should error");
        assert_eq!(body_error.descriptor(), &rocketmq_error::CORE_SERIALIZATION_FAILED);
        assert!(std::error::Error::source(&body_error).is_some());
    }

    #[test]
    fn try_decompression_rejects_invalid_lz4_payload() {
        let error = CompressionType::LZ4
            .try_decompression(b"not-lz4")
            .expect_err("invalid lz4 body should error");

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_SERIALIZATION_FAILED);
        assert!(std::error::Error::source(&error).is_some());
    }

    #[test]
    fn try_compression_round_trips_supported_types() {
        let body = Bytes::from_static(b"rocketmq compression round trip");

        for compression_type in [CompressionType::LZ4, CompressionType::Zstd, CompressionType::Zlib] {
            let compressed = compression_type
                .try_compression(&body)
                .expect("supported compressor should compress");
            let decompressed = compression_type
                .try_decompression(&compressed)
                .expect("supported compressor should decompress");

            assert_eq!(decompressed, body);
        }
    }

    /// `ORDER_JSON` three times, as Java RocketMQ writes it: lz4-java 1.10.3
    /// `LZ4FrameOutputStream` with its defaults (4 MB blocks, independent).
    const JAVA_LZ4_BODY: &[u8] = &[
        0x04, 0x22, 0x4d, 0x18, 0x60, 0x70, 0x73, 0x61, 0x00, 0x00, 0x00, 0xf1, 0x09, 0x7b, 0x22, 0x6f, 0x72, 0x64,
        0x65, 0x72, 0x49, 0x64, 0x22, 0x3a, 0x22, 0x4f, 0x52, 0x44, 0x32, 0x30, 0x32, 0x36, 0x31, 0x31, 0x32, 0x37,
        0x30, 0x01, 0x00, 0xff, 0x2b, 0x35, 0x22, 0x2c, 0x22, 0x73, 0x74, 0x61, 0x74, 0x75, 0x73, 0x22, 0x3a, 0x22,
        0x50, 0x41, 0x49, 0x44, 0x22, 0x2c, 0x22, 0x69, 0x74, 0x65, 0x6d, 0x73, 0x22, 0x3a, 0x5b, 0x7b, 0x22, 0x73,
        0x6b, 0x75, 0x22, 0x3a, 0x22, 0x53, 0x4b, 0x55, 0x2d, 0x33, 0x32, 0x31, 0x31, 0x38, 0x34, 0x22, 0x2c, 0x22,
        0x71, 0x74, 0x79, 0x22, 0x3a, 0x32, 0x7d, 0x5d, 0x7d, 0x57, 0x00, 0x96, 0x50, 0x3a, 0x32, 0x7d, 0x5d, 0x7d,
        0x00, 0x00, 0x00, 0x00,
    ];

    /// The same body as earlier rocketmq-rust versions wrote it:
    /// `lz4_flex::block::compress_prepend_size`.
    const SIZE_PREPENDED_LZ4_BODY: &[u8] = &[
        0x05, 0x01, 0x00, 0x00, 0xf1, 0x09, 0x7b, 0x22, 0x6f, 0x72, 0x64, 0x65, 0x72, 0x49, 0x64, 0x22, 0x3a, 0x22,
        0x4f, 0x52, 0x44, 0x32, 0x30, 0x32, 0x36, 0x31, 0x31, 0x32, 0x37, 0x30, 0x01, 0x00, 0xff, 0x2b, 0x35, 0x22,
        0x2c, 0x22, 0x73, 0x74, 0x61, 0x74, 0x75, 0x73, 0x22, 0x3a, 0x22, 0x50, 0x41, 0x49, 0x44, 0x22, 0x2c, 0x22,
        0x69, 0x74, 0x65, 0x6d, 0x73, 0x22, 0x3a, 0x5b, 0x7b, 0x22, 0x73, 0x6b, 0x75, 0x22, 0x3a, 0x22, 0x53, 0x4b,
        0x55, 0x2d, 0x33, 0x32, 0x31, 0x31, 0x38, 0x34, 0x22, 0x2c, 0x22, 0x71, 0x74, 0x79, 0x22, 0x3a, 0x32, 0x7d,
        0x5d, 0x7d, 0x57, 0x00, 0x95, 0x60, 0x22, 0x3a, 0x32, 0x7d, 0x5d, 0x7d,
    ];

    const ORDER_JSON: &[u8] =
        br#"{"orderId":"ORD202611270000005","status":"PAID","items":[{"sku":"SKU-321184","qty":2}]}"#;

    #[test]
    fn lz4_decompresses_java_frames() {
        let decompressed = CompressionType::LZ4
            .try_decompression(JAVA_LZ4_BODY)
            .expect("Java LZ4 frame should decompress");

        assert_eq!(decompressed, ORDER_JSON.repeat(3));
    }

    #[test]
    fn lz4_decompresses_size_prepended_bodies() {
        let decompressed = CompressionType::LZ4
            .try_decompression(SIZE_PREPENDED_LZ4_BODY)
            .expect("size-prepended LZ4 body should decompress");

        assert_eq!(decompressed, ORDER_JSON.repeat(3));
    }

    #[test]
    fn lz4_rejects_size_prepended_body_with_wrong_size() {
        let mut body = SIZE_PREPENDED_LZ4_BODY.to_vec();
        body[0] += 1;
        let error = CompressionType::LZ4
            .try_decompression(&body)
            .expect_err("declared size larger than the body should error");

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_SERIALIZATION_FAILED);
    }

    #[test]
    fn lz4_compresses_frames_java_can_read() {
        let compressed = CompressionType::LZ4
            .try_compression(&ORDER_JSON.repeat(3))
            .expect("LZ4 should compress");

        assert_eq!(compressed[..4], LZ4_FRAME_MAGIC);
        // FLG: frame version 01 and independent blocks; lz4-java rejects linked blocks.
        assert_eq!(compressed[4] & 0xE0, 0x60);
    }
}
