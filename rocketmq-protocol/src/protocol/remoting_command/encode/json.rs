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

use bytes::BufMut;
use bytes::BytesMut;

use super::super::RemotingCommand;
use super::super::SerializeType;
use crate::protocol::command_custom_header::HeaderMap;
use crate::protocol::header_codec::write_json_string;
use crate::protocol::LanguageCode;

#[inline]
fn write_json_i32(out: &mut BytesMut, value: i32) {
    let mut buffer = itoa::Buffer::new();
    out.extend_from_slice(buffer.format(value).as_bytes());
}

/// Appends `fields` to the JSON object the header encoder wrote at `fields_start`.
fn append_json_fields(dst: &mut BytesMut, fields_start: usize, fields: &HeaderMap) -> rocketmq_error::Result<()> {
    if dst.len() < fields_start + 2 || dst.last() != Some(&b'}') {
        return Err(crate::error::serialization_encode_failed(
            "remoting-command",
            "direct JSON header did not end with a closing brace",
        ));
    }
    dst.truncate(dst.len() - 1);
    let mut needs_separator = dst.len() > fields_start + 1;
    for (key, value) in fields {
        if needs_separator {
            dst.extend_from_slice(b",");
        }
        needs_separator = true;
        write_json_string(dst, key.as_str());
        dst.extend_from_slice(b":");
        write_json_string(dst, value.as_str());
    }
    dst.extend_from_slice(b"}");
    Ok(())
}

#[inline]
const fn language_name(language: LanguageCode) -> &'static str {
    match language {
        LanguageCode::JAVA => "JAVA",
        LanguageCode::CPP => "CPP",
        LanguageCode::DOTNET => "DOTNET",
        LanguageCode::PYTHON => "PYTHON",
        LanguageCode::DELPHI => "DELPHI",
        LanguageCode::ERLANG => "ERLANG",
        LanguageCode::RUBY => "RUBY",
        LanguageCode::OTHER => "OTHER",
        LanguageCode::HTTP => "HTTP",
        LanguageCode::GO => "GO",
        LanguageCode::PHP => "PHP",
        LanguageCode::OMS => "OMS",
        LanguageCode::RUST => "RUST",
        LanguageCode::NODE_JS => "NODE_JS",
    }
}

impl RemotingCommand {
    /// Writes the frame prefix and JSON header into `dst`. The direct path
    /// reserves 1 KiB up front and lets the buffer grow as needed. The fallback
    /// path reserves eight prefix bytes plus an estimate of the header size.
    #[inline]
    pub(super) fn fast_encode_json(&mut self, dst: &mut BytesMut, body_length: usize) -> rocketmq_error::Result<()> {
        let direct_extra_fields = self
            .command_custom_header_ref()
            .filter(|header| header.supports_direct_json_fields())
            .and_then(|header| self.direct_header_extra_fields(header));
        if let Some(extra_fields) = direct_extra_fields {
            return self.fast_encode_json_direct(dst, body_length, extra_fields);
        }

        self.try_make_custom_header_to_net()
            .map_err(crate::protocol::header_codec::into_error)?;

        let estimated_header_size = self.estimate_json_header_size();
        let begin_index = dst.len();

        dst.reserve(8 + estimated_header_size);
        dst.put_i64(0);
        let header_index = dst.len();

        #[cfg(feature = "simd")]
        let encode_result = simd_json::to_writer((&mut *dst).writer(), self);

        #[cfg(not(feature = "simd"))]
        let encode_result = serde_json::to_writer((&mut *dst).writer(), self);

        encode_result.map_err(|source| crate::error::serialization_source("encode", "remoting-command", source))?;
        let header_length = dst.len() - header_index;
        let (total_length, marked_header_length) =
            Self::checked_frame_lengths(header_length, body_length, SerializeType::JSON)?;

        dst[begin_index..begin_index + 4].copy_from_slice(&total_length.to_be_bytes());
        dst[begin_index + 4..begin_index + 8].copy_from_slice(&marked_header_length.to_be_bytes());
        Ok(())
    }

    #[inline]
    fn fast_encode_json_direct(
        &self,
        dst: &mut BytesMut,
        body_length: usize,
        extra_fields: Option<&HeaderMap>,
    ) -> rocketmq_error::Result<()> {
        let header = self.command_custom_header_ref().ok_or_else(|| {
            crate::error::serialization_encode_failed(
                "remoting-command",
                "direct JSON header capability was selected without a custom header",
            )
        })?;
        let begin_index = dst.len();

        // Avoid a full preflight walk over every typed field. A single 1 KiB
        // allocation covers normal request headers and lets unusually large
        // values fall back to BytesMut's regular growth policy.
        dst.reserve(1024);
        dst.put_i64(0);
        let header_index = dst.len();

        dst.extend_from_slice(b"{\"code\":");
        write_json_i32(dst, self.code);
        dst.extend_from_slice(b",\"language\":");
        write_json_string(dst, language_name(self.language));
        dst.extend_from_slice(b",\"version\":");
        write_json_i32(dst, self.version);
        dst.extend_from_slice(b",\"opaque\":");
        write_json_i32(dst, self.opaque);
        dst.extend_from_slice(b",\"flag\":");
        write_json_i32(dst, self.flag);
        dst.extend_from_slice(b",\"remark\":");
        if let Some(remark) = &self.remark {
            write_json_string(dst, remark.as_str());
        } else {
            dst.extend_from_slice(b"null");
        }
        dst.extend_from_slice(b",\"extFields\":");
        let fields_start = dst.len();
        header
            .encode_direct_json_fields(dst)
            .map_err(crate::protocol::header_codec::into_error)?;
        if let Some(extra_fields) = extra_fields {
            append_json_fields(dst, fields_start, extra_fields)?;
        }
        dst.extend_from_slice(b",\"serializeTypeCurrentRPC\":\"JSON\"}");

        let header_length = dst.len() - header_index;
        let (total_length, marked_header_length) =
            Self::checked_frame_lengths(header_length, body_length, SerializeType::JSON)?;
        dst[begin_index..begin_index + 4].copy_from_slice(&total_length.to_be_bytes());
        dst[begin_index + 4..begin_index + 8].copy_from_slice(&marked_header_length.to_be_bytes());
        Ok(())
    }

    /// Estimate JSON header size to reduce buffer reallocations
    /// This is an approximation based on typical field sizes
    #[inline]
    fn estimate_json_header_size(&self) -> usize {
        let mut size = 100; // Base JSON overhead

        if let Some(ref remark) = self.remark {
            size += remark.len() + 20; // "remark":"..." + quotes
        }

        if let Some(ext) = self.ext_fields.as_map() {
            // Approximate: each entry adds ~30 bytes overhead + key/value lengths
            size += ext.iter().map(|(k, v)| k.len() + v.len() + 30).sum::<usize>();
        }

        size
    }
}
