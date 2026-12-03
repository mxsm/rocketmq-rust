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

use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::message::frame::{FrameView, ReadPolicy};
use rocketmq_store::get_status_to_api;
use rocketmq_store::GetMessageResult;
use rocketmq_store_api::DecodedReadResult;
use rocketmq_store_api::GetStatus;
use tracing::error;

use crate::broker_error::BrokerResult;

enum DecodeFailurePolicy {
    SkipRecord,
    FailRead,
}

/// Decodes a backend store result into the owned store-api read boundary.
///
/// The backend lease remains local to this capability and is released after every selected
/// record has been decoded. Consumers only receive owned model messages and canonical store
/// navigation metadata.
pub(crate) fn decode_read_result(
    result: GetMessageResult,
    decompress_body: bool,
) -> Option<DecodedReadResult<StoredMessage>> {
    decode_store_records(
        result,
        ReadPolicy {
            decompress_body,
            ..Default::default()
        },
        DecodeFailurePolicy::SkipRecord,
    )
    .ok()
}

pub(crate) fn decode_transaction_read_result(
    result: GetMessageResult,
) -> BrokerResult<DecodedReadResult<StoredMessage>> {
    decode_store_records(result, ReadPolicy::default(), DecodeFailurePolicy::FailRead)
}

fn decode_store_records(
    result: GetMessageResult,
    policy: ReadPolicy,
    failure_policy: DecodeFailurePolicy,
) -> BrokerResult<DecodedReadResult<StoredMessage>> {
    let status = result
        .status()
        .map(get_status_to_api)
        .ok_or_else(crate::broker_error::storage_read_failed)?;
    let navigation = (result.next_begin_offset(), result.min_offset(), result.max_offset());
    let records = if status == GetStatus::Found {
        let records = result.message_mapped_vec();
        let mut decoded = Vec::with_capacity(records.len());
        for (index, selected) in records.into_iter().enumerate() {
            let offset = selected.start_offset();
            let bytes = selected
                .try_into_owner_bytes()
                .map_err(crate::broker_error::storage_read_source)?;
            let record = FrameView::parse(&bytes).and_then(|frame| {
                if usize::try_from(frame.meta().store_size).ok() != Some(bytes.len()) {
                    return Err(rocketmq_protocol::message::frame::FrameError::InvalidSize);
                }
                frame.materialize(policy)
            });
            match record {
                Ok(message) => decoded.push(message),
                Err(error) => {
                    error!(index, start_offset = offset, "failed to decode selected store record");
                    if matches!(failure_policy, DecodeFailurePolicy::FailRead) {
                        return Err(crate::broker_error::storage_read_source(error));
                    }
                }
            }
        }
        Some(decoded)
    } else {
        None
    };
    Ok(DecodedReadResult::new(
        status,
        navigation.0,
        navigation.1,
        navigation.2,
        records,
    ))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rocketmq_store::GetMessageStatus;
    use rocketmq_store::SelectMappedBufferResult;

    use super::*;

    #[test]
    fn transaction_decode_preserves_empty_navigation_but_rejects_missing_status() {
        let error = decode_transaction_read_result(GetMessageResult::new()).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_READ_FAILED);

        let mut empty = GetMessageResult::new();
        empty.set_status(Some(GetMessageStatus::NoMessageInQueue));
        empty.set_next_begin_offset(7);
        empty.set_min_offset(7);
        empty.set_max_offset(7);
        let decoded = decode_transaction_read_result(empty).unwrap();
        assert_eq!(decoded.status(), GetStatus::NoMessageInQueue);
        assert_eq!(decoded.next_begin_offset(), 7);
        assert!(decoded.records().is_none());
    }

    #[test]
    fn transaction_decode_does_not_advance_past_a_corrupt_selected_record() {
        let mut result = GetMessageResult::new();
        result.set_status(Some(GetMessageStatus::Found));
        result.set_next_begin_offset(8);
        result.add_message(
            SelectMappedBufferResult::from_bytes(0, Bytes::from_static(b"truncated")).unwrap(),
            7,
            1,
        );
        let error = decode_transaction_read_result(result).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_READ_FAILED);
    }
}
