// Copyright 2026 The RocketMQ Rust Authors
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

use aes_gcm::aead::Aead;
use aes_gcm::aead::Generate;
use aes_gcm::aead::KeyInit;
use aes_gcm::aead::Nonce;
use aes_gcm::aead::Payload;
use aes_gcm::Aes256Gcm;
use sha2::Digest;
use sha2::Sha256;

use crate::AuthFailureKind;
use crate::AuthOperation;
use crate::AuthServiceError;
use crate::AuthServiceResult;

// Each remoting body carries a versioned direction label, a nonce, ciphertext and the GCM tag.
const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;

struct Frame {
    label: &'static [u8],
    max_body: usize,
}

const REQUEST: Frame = Frame {
    label: b"RMQ-AUTH-REQ-1",
    max_body: 8 * 1024,
};
const RESPONSE: Frame = Frame {
    label: b"RMQ-AUTH-RSP-1",
    max_body: 8 * 1024 * 1024,
};
const RECOVERY: Frame = Frame {
    label: b"RMQ-AUTH-RECOVERY-1",
    max_body: 8 * 1024,
};

/// Protects broker authentication metadata exchanged within one replica group.
///
/// Use an independent, randomly generated key per group. A valid frame identifies a group
/// key holder. The broker must still validate membership, leadership, epoch and freshness.
/// This channel retains no replay history.
#[derive(Clone)]
pub struct AuthReplicaChannel {
    cipher: Aes256Gcm,
}

impl AuthReplicaChannel {
    /// Creates a channel using a raw AES-256 key.
    ///
    /// # Errors
    /// Returns a configuration error if the key length differs from 32 bytes.
    pub fn new(key: &[u8]) -> AuthServiceResult<Self> {
        let cipher = Aes256Gcm::new_from_slice(key)
            .map_err(|_| AuthServiceError::new(AuthOperation::Initialize, AuthFailureKind::InvalidConfiguration))?;
        Ok(Self { cipher })
    }

    /// Seals a fresh poll. Retain the returned bytes until opening the corresponding response.
    ///
    /// # Errors
    /// Fails for bodies over 8 KiB or if encryption or nonce generation fails.
    pub fn seal_request(&self, body: &[u8]) -> AuthServiceResult<Vec<u8>> {
        self.seal(&REQUEST, body, REQUEST.label)
    }

    /// Authenticates a sealed poll before returning its body.
    ///
    /// # Errors
    /// Rejects malformed, oversized or unauthenticated frames.
    pub fn open_request(&self, request: &[u8]) -> AuthServiceResult<Vec<u8>> {
        self.open(&REQUEST, request, REQUEST.label)
    }

    /// Seals a response bound to the exact sealed request received from the replica.
    ///
    /// # Errors
    /// Fails for an invalid request, bodies over 8 MiB or if encryption or nonce generation fails.
    pub fn seal_response(&self, request: &[u8], body: &[u8]) -> AuthServiceResult<Vec<u8>> {
        self.seal(&RESPONSE, body, &self.response_aad(request)?)
    }

    /// Opens a response for the original sealed poll. Consume at most one response per poll.
    ///
    /// # Errors
    /// Rejects invalid frames and responses bound to another poll.
    pub fn open_response(&self, request: &[u8], response: &[u8]) -> AuthServiceResult<Vec<u8>> {
        self.open(&RESPONSE, response, &self.response_aad(request)?)
    }

    /// Seals local election evidence against a durable authentication snapshot.
    /// The record contains neither a copy of the snapshot nor a public digest of it.
    ///
    /// # Errors
    /// Fails for evidence over 8 KiB or if encryption or nonce generation fails.
    pub fn seal_local_recovery(&self, evidence: &[u8], snapshot: &[u8]) -> AuthServiceResult<Vec<u8>> {
        let digest = Sha256::digest(snapshot);
        self.seal(&RECOVERY, evidence, &[RECOVERY.label, &digest[..]].concat())
    }

    /// Authenticates a local record against the reloaded snapshot. The caller must
    /// independently check identity, term and membership against the Controller.
    ///
    /// # Errors
    /// Rejects invalid records, network frames and records for other snapshots.
    pub fn open_local_recovery(&self, record: &[u8], snapshot: &[u8]) -> AuthServiceResult<Vec<u8>> {
        let digest = Sha256::digest(snapshot);
        self.open(&RECOVERY, record, &[RECOVERY.label, &digest[..]].concat())
    }

    fn response_aad(&self, request: &[u8]) -> AuthServiceResult<Vec<u8>> {
        // Validate the request and its length before copying any peer-supplied bytes.
        self.open_request(request)?;
        Ok([RESPONSE.label, request].concat())
    }

    fn seal(&self, frame: &Frame, body: &[u8], aad: &[u8]) -> AuthServiceResult<Vec<u8>> {
        if body.len() > frame.max_body {
            return Err(AuthServiceError::new(
                AuthOperation::EncodeMetadata,
                AuthFailureKind::InvalidInput,
            ));
        }
        let nonce = Nonce::<Aes256Gcm>::try_generate()
            .map_err(|_| AuthServiceError::new(AuthOperation::EncodeMetadata, AuthFailureKind::Unavailable))?;
        let ciphertext = self
            .cipher
            .encrypt(&nonce, Payload { msg: body, aad })
            .map_err(|_| AuthServiceError::new(AuthOperation::EncodeMetadata, AuthFailureKind::Internal))?;
        Ok([frame.label, &nonce, &ciphertext].concat())
    }

    fn open(&self, frame: &Frame, envelope: &[u8], aad: &[u8]) -> AuthServiceResult<Vec<u8>> {
        let payload = envelope.strip_prefix(frame.label).ok_or_else(invalid_frame)?;
        if !(NONCE_LEN + TAG_LEN..=NONCE_LEN + TAG_LEN + frame.max_body).contains(&payload.len()) {
            return Err(invalid_frame());
        }
        let (nonce, msg) = payload.split_at(NONCE_LEN);
        let nonce = Nonce::<Aes256Gcm>::try_from(nonce).map_err(|_| invalid_frame())?;
        self.cipher
            .decrypt(&nonce, Payload { msg, aad })
            .map_err(|_| invalid_frame())
    }
}

fn invalid_frame() -> AuthServiceError {
    AuthServiceError::new(AuthOperation::DecodeMetadata, AuthFailureKind::InvalidData)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_invalid(result: AuthServiceResult<Vec<u8>>) {
        let error = result.unwrap_err();
        assert_eq!(error.kind(), AuthFailureKind::InvalidData);
        assert_eq!(error.operation(), AuthOperation::DecodeMetadata);
        assert!(!error.source_present());
        assert!(!format!("{error:?} {error}").contains("sensitive"));
    }

    #[test]
    fn local_recovery_requires_the_same_group_and_snapshot_and_is_not_a_poll() {
        let channel = AuthReplicaChannel::new(&[1; 32]).unwrap();
        let snapshot = b"sensitive snapshot";
        let mut record = channel.seal_local_recovery(b"term", snapshot).unwrap();
        assert_eq!(channel.open_local_recovery(&record, snapshot).unwrap(), b"term");
        assert_invalid(channel.open_local_recovery(&record, b"another snapshot"));
        assert_invalid(
            AuthReplicaChannel::new(&[2; 32])
                .unwrap()
                .open_local_recovery(&record, snapshot),
        );
        assert_invalid(channel.open_request(&record));
        assert_invalid(channel.open_local_recovery(&channel.seal_request(b"term").unwrap(), snapshot));
        *record.last_mut().unwrap() ^= 1;
        assert_invalid(channel.open_local_recovery(&record, snapshot));
    }

    #[test]
    fn responses_are_bound_to_one_poll_even_when_poll_bodies_match() {
        let follower = AuthReplicaChannel::new(&[1; 32]).unwrap();
        let leader = AuthReplicaChannel::new(&[1; 32]).unwrap();
        let request = follower.seal_request(b"poll").unwrap();
        let next = follower.seal_request(b"poll").unwrap();
        assert_ne!(request, next);
        assert_eq!(leader.open_request(&request).unwrap(), b"poll");
        let snapshot = b"sensitive snapshot";
        let response = leader.seal_response(&request, snapshot).unwrap();
        assert_ne!(response, leader.seal_response(&request, snapshot).unwrap());
        assert!(!response.windows(snapshot.len()).any(|window| window == snapshot));
        assert_eq!(follower.open_response(&request, &response).unwrap(), snapshot);
        assert_invalid(follower.open_response(&next, &response));
        assert_invalid(follower.open_response(&request, &request));
        assert_invalid(leader.open_request(&response));
        let mut reflected = response;
        reflected[..REQUEST.label.len()].copy_from_slice(REQUEST.label);
        assert_invalid(leader.open_request(&reflected));
    }

    #[test]
    fn rejects_invalid_key_lengths_and_frames_from_other_groups() {
        for length in [0, 16, 24, 31, 33, 64] {
            let error = AuthReplicaChannel::new(&vec![1; length]).err().unwrap();
            assert_eq!(error.kind(), AuthFailureKind::InvalidConfiguration);
            assert!(!error.source_present());
        }
        let local = AuthReplicaChannel::new(&[1; 32]).unwrap();
        let other = AuthReplicaChannel::new(&[2; 32]).unwrap();
        let request = local.seal_request(b"sensitive poll").unwrap();
        let response = local.seal_response(&request, b"sensitive snapshot").unwrap();
        assert_invalid(other.open_request(&request));
        assert_invalid(other.seal_response(&request, b"snapshot"));
        assert_invalid(other.open_response(&request, &response));
    }

    #[test]
    fn rejects_truncated_modified_and_extended_frames() {
        let channel = AuthReplicaChannel::new(&[3; 32]).unwrap();
        let request = channel.seal_request(b"sensitive poll").unwrap();
        let response = channel.seal_response(&request, b"sensitive snapshot").unwrap();
        for frame in [&request, &response] {
            let open = |bytes: &[u8]| {
                if frame == &request {
                    channel.open_request(bytes)
                } else {
                    channel.open_response(&request, bytes)
                }
            };
            for index in 0..frame.len() {
                assert_invalid(open(&frame[..index]));
                let mut modified = frame.clone();
                modified[index] ^= 1;
                assert_invalid(open(&modified));
            }
            let mut extended = frame.clone();
            extended.push(0);
            assert_invalid(open(&extended));
        }
    }

    #[test]
    fn enforces_limits_in_both_directions() {
        let channel = AuthReplicaChannel::new(&[4; 32]).unwrap();
        let request = channel.seal_request(&vec![0; REQUEST.max_body]).unwrap();
        assert_eq!(channel.open_request(&request).unwrap().len(), REQUEST.max_body);
        let oversized = vec![0; RESPONSE.max_body + 1];
        assert!(channel.seal_request(&oversized[..=REQUEST.max_body]).is_err());
        assert!(channel.seal_response(&request, &oversized).is_err());
        for frame in [&REQUEST, &RESPONSE] {
            let mut input = frame.label.to_vec();
            input.resize(frame.label.len() + NONCE_LEN + TAG_LEN + frame.max_body + 1, 0);
            if frame.label == REQUEST.label {
                assert_invalid(channel.open_request(&input));
            } else {
                assert_invalid(channel.open_response(&request, &input));
            }
        }
    }
}
