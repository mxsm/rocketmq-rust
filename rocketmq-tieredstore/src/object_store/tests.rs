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

use super::*;

const REFERENCE: &[u8] = include_bytes!("../../tests/fixtures/object-store/reference.v1");
const MANIFEST: &[u8] = include_bytes!("../../tests/fixtures/object-store/manifest.v1");
const CHECKPOINT: &[u8] = include_bytes!("../../tests/fixtures/object-store/checkpoint.v1");
const CURRENT: &[u8] = include_bytes!("../../tests/fixtures/object-store/current.v1");

fn queue() -> QueueId {
    QueueId::new("east", "broker-a", 42, 1).unwrap()
}

#[test]
fn v1_golden_bytes_and_hashes_are_stable_across_the_entire_chain() {
    let current = CurrentV1::decode(CURRENT).unwrap();
    assert_eq!(current.encode().unwrap(), CURRENT);
    let checkpoint = current.resolve(queue(), CHECKPOINT).unwrap();
    assert_eq!(checkpoint.encode().unwrap(), CHECKPOINT);
    assert_eq!(checkpoint.profile, Profile::default());
    assert_eq!(current, CurrentV1::for_checkpoint(&checkpoint).unwrap());
    let manifest = checkpoint.resolve_manifest(&checkpoint.manifests[0], MANIFEST).unwrap();
    assert_eq!(manifest.encode().unwrap(), MANIFEST);
    assert_eq!(manifest.reference().unwrap(), checkpoint.manifests[0]);
    let reference = ObjectRef::decode(REFERENCE).unwrap();
    assert_eq!(reference, manifest.chunks[0].commit_log);
    assert_eq!(reference.encode().unwrap(), REFERENCE);
    assert_eq!(
        reference.sha256.to_string(),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(reference.verify(b"abc"), Ok(()));
    assert_eq!(reference.verify(b"abd"), Err(FormatError::Conflict));
}

#[test]
fn only_referenced_bytes_of_the_right_queue_epoch_and_generation_are_visible() {
    let current = CurrentV1::decode(CURRENT).unwrap();
    let mut snapshot = current.resolve(queue(), CHECKPOINT).unwrap();
    let reference = snapshot.manifests[0];
    let mut other = snapshot.clone();
    other.created_at_ms += 1;
    // An uploaded but unpublished newer checkpoint must not win, even if a listing contains it.
    assert_eq!(
        current.resolve(queue(), &other.encode().unwrap()),
        Err(FormatError::WrongObject)
    );
    let recreated = QueueId {
        topic_id: 43,
        ..queue()
    };
    assert_eq!(current.resolve(recreated, CHECKPOINT), Err(FormatError::WrongObject));
    assert_ne!(current.queue.current_key(), recreated.current_key());
    assert_ne!(reference.key(queue(), 1), reference.key(queue(), 2));
    assert_ne!(reference.key(queue(), 1), reference.key(recreated, 1));
    assert!(!reference.key(queue(), 1).contains("broker-a"));
    assert!(QueueId::new("", "broker-a", 42, 1).is_err());
    assert!(QueueId::new("east", "broker-a", 0, 1).is_err());
    assert!(QueueId::new("east", "broker-a", 1, -1).is_err());
    snapshot.source_epoch += 1;
    assert_eq!(
        snapshot.resolve_manifest(&reference, MANIFEST),
        Err(FormatError::WrongObject)
    );
    snapshot.manifests.clear();
    snapshot.min_queue_offset = snapshot.visible_queue_offset;
    assert_eq!(
        snapshot.resolve_manifest(&reference, MANIFEST),
        Err(FormatError::WrongObject)
    );
    assert_eq!(check_publication_support(true, true), Ok(()));
    for (create, replace) in [(false, false), (false, true), (true, false)] {
        assert_eq!(
            check_publication_support(create, replace),
            Err(FormatError::ConditionalWriteRequired)
        );
    }
}

#[test]
fn out_of_bounds_overlapping_or_missing_data_cannot_be_published() {
    let mut manifest = ChunkManifestV1::decode(MANIFEST).unwrap();
    let mut duplicate = manifest.chunks[0].clone();
    duplicate.commit_log.sha256 = Digest::of(b"xyz");
    manifest.chunks.push(duplicate);
    assert_eq!(manifest.encode(), Err(FormatError::InvalidRange));
    manifest.chunks[1].consume_queue.start = 11;
    manifest.chunks[1].consume_queue.end = 12;
    assert_eq!(manifest.encode(), Err(FormatError::InvalidRange));
    assert!(ObjectRef::new(ObjectKind::ConsumeQueue, 0, u64::MAX, &[0; 20]).is_err());
    assert!(ObjectRef::new(ObjectKind::CommitLog, 10, 11, b"").is_err());
    let mut snapshot = QueueCheckpointV1::decode(CHECKPOINT).unwrap();
    snapshot.visible_queue_offset += 1;
    assert_eq!(snapshot.encode(), Err(FormatError::InvalidRange));
    snapshot.visible_queue_offset -= 1;
    snapshot.index_visible_queue_offset = 12;
    assert_eq!(snapshot.encode(), Err(FormatError::InvalidRange));
}

#[test]
fn rejects_corruption_unknown_versions_and_oversized_documents_before_decoding() {
    macro_rules! check {
        ($ty:ident, $golden:expr) => {{
            let mut bytes = $golden.to_vec();
            for len in 0..bytes.len() {
                assert!($ty::decode(&bytes[..len]).is_err());
            }
            bytes[3] = b'2';
            assert_eq!($ty::decode(&bytes), Err(FormatError::WrongVersion));
            bytes[3] = b'1';
            bytes[36] ^= 1;
            assert_eq!($ty::decode(&bytes), Err(FormatError::DigestMismatch));
            assert_eq!($ty::decode(&vec![0; $ty::MAX_BYTES + 1]), Err(FormatError::TooLarge));
        }};
    }
    check!(ObjectRef, REFERENCE);
    check!(ChunkManifestV1, MANIFEST);
    check!(QueueCheckpointV1, CHECKPOINT);
    check!(CurrentV1, CURRENT);
}

#[test]
fn authenticates_unknown_fields_before_ignoring_them() {
    let mut extended = CHECKPOINT[..CHECKPOINT.len() - 1].to_vec();
    extended.extend_from_slice(br#","optional":{"unknown":[1,2]}}"#);
    let hash = Digest::of(&extended[36..]);
    extended[4..36].copy_from_slice(hash.as_bytes());
    assert_eq!(
        QueueCheckpointV1::decode(&extended).unwrap(),
        QueueCheckpointV1::decode(CHECKPOINT).unwrap()
    );
    let current = CurrentV1::decode(CURRENT).unwrap();
    assert_eq!(current.resolve(queue(), &extended), Err(FormatError::WrongObject));
}
