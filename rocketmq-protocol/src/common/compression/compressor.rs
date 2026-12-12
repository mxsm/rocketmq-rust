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

use bytes::Bytes;

pub trait Compressor {
    /// Compresses `src` and returns the encoded bytes.
    ///
    /// # Arguments
    ///
    /// * `src` - Bytes ready to compress.
    /// * `level` - Requested compression level. The built-in LZ4, Zlib, and Zstd
    ///   compressors ignore this argument and use their own encoder settings.
    ///
    /// # Errors
    ///
    /// Returns a [`rocketmq_error::Error`] if the encoder cannot compress `src`.
    fn compress(&self, src: &[u8], level: i32) -> rocketmq_error::Result<Bytes>;

    /// Decompresses `src` and returns the decoded bytes.
    ///
    /// # Arguments
    ///
    /// * `src` - Bytes ready to decompress.
    ///
    /// # Errors
    ///
    /// Returns a [`rocketmq_error::Error`] if the decoder cannot decompress `src`.
    fn decompress(&self, src: &[u8]) -> rocketmq_error::Result<Bytes>;
}
