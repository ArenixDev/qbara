#[cfg(feature = "signing")]
use std::collections::HashMap;
#[cfg(feature = "signing")]
use std::collections::VecDeque;
#[cfg(feature = "signing")]
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "signing")]
use ed25519_dalek::{Signer, Verifier, VerifyingKey};

#[cfg(feature = "signing")]
use crate::error::BridgeError;
#[cfg(feature = "signing")]
use crate::types::Attestation;

/// A signed wire envelope wrapping codec-encoded event bytes with an ed25519
/// signature, signer identity, timestamp, sequence number, and attestation level.
#[cfg(feature = "signing")]
pub(crate) struct SignedEnvelope {
    pub payload: Vec<u8>,
    pub signature: Vec<u8>,
    pub signer_id: [u8; 32],
    pub timestamp: u64,
    pub sequence: u64,
    pub attestation: Attestation,
}

/// Sign a payload and produce a `SignedEnvelope`.
///
/// The signed message is the concatenation of:
///   payload bytes
///   + sequence (8 bytes LE)
///   + timestamp (8 bytes LE)
///   + attestation_tag (1 byte) + optional attestation data
///     (length-prefixed, 4-byte LE u32 + N bytes — 0 length for the
///     no-data variants Originated / Processed / Forwarded; the
///     evidence bytes for HardwareAttested).
///
/// Including the attestation in the signed message closes finding
/// F-V03-2 (Experiment 004): without it, an MITM could mutate the
/// attestation tag on the wire (e.g. Forwarded → Originated) without
/// invalidating the signature.
#[cfg(feature = "signing")]
pub(crate) fn sign_envelope(
    payload: Vec<u8>,
    signing_key: &ed25519_dalek::SigningKey,
    sequence: u64,
    attestation: Attestation,
) -> SignedEnvelope {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX epoch")
        .as_millis() as u64;

    let message = build_signing_message(&payload, sequence, timestamp, &attestation);
    let signature = signing_key.sign(&message);

    SignedEnvelope {
        payload,
        signature: signature.to_bytes().to_vec(),
        signer_id: signing_key.verifying_key().to_bytes(),
        timestamp,
        sequence,
        attestation,
    }
}

/// Verify a `SignedEnvelope` against a set of trusted public keys.
///
/// Reconstructs the signed message from payload + sequence + timestamp
/// + attestation, then verifies the ed25519 signature using the public
/// key identified by `signer_id`. Returns `BridgeError::SignatureInvalid`
/// if the signer is unknown, the signature does not match, or any of
/// the signed fields (including attestation) was mutated after signing.
#[cfg(feature = "signing")]
pub(crate) fn verify_envelope(
    envelope: &SignedEnvelope,
    trusted_keys: &HashMap<[u8; 32], VerifyingKey>,
) -> Result<(), BridgeError> {
    let verifying_key = trusted_keys
        .get(&envelope.signer_id)
        .ok_or(BridgeError::SignatureInvalid)?;

    let message = build_signing_message(
        &envelope.payload,
        envelope.sequence,
        envelope.timestamp,
        &envelope.attestation,
    );

    let sig_bytes: [u8; 64] = envelope
        .signature
        .as_slice()
        .try_into()
        .map_err(|_| BridgeError::SignatureInvalid)?;
    let signature = ed25519_dalek::Signature::from_bytes(&sig_bytes);

    verifying_key
        .verify(&message, &signature)
        .map_err(|_| BridgeError::SignatureInvalid)
}

/// Build the message bytes that are signed/verified.
/// Layout: payload | sequence LE | timestamp LE | attestation_tag(1)
/// | attestation_data_len LE | attestation_data.
///
/// The attestation tag bytes match the wire-format tags used by
/// `serialize_attestation`: 0 = Originated, 1 = Processed,
/// 2 = Forwarded, 3 = HardwareAttested (with evidence bytes).
#[cfg(feature = "signing")]
fn build_signing_message(
    payload: &[u8],
    sequence: u64,
    timestamp: u64,
    attestation: &Attestation,
) -> Vec<u8> {
    let (tag, data): (u8, &[u8]) = match attestation {
        Attestation::Originated => (0, &[]),
        Attestation::Processed => (1, &[]),
        Attestation::Forwarded => (2, &[]),
        Attestation::HardwareAttested(evidence) => (3, evidence.as_slice()),
    };
    let mut message = Vec::with_capacity(payload.len() + 16 + 5 + data.len());
    message.extend_from_slice(payload);
    message.extend_from_slice(&sequence.to_le_bytes());
    message.extend_from_slice(&timestamp.to_le_bytes());
    message.push(tag);
    message.extend_from_slice(&(data.len() as u32).to_le_bytes());
    message.extend_from_slice(data);
    message
}

// ── Binary serialization for SignedEnvelope ──────────────────
//
// Format: length-prefixed fields, all lengths as 4-byte LE u32.
//
//   [payload_len:4][payload:N]
//   [signature_len:4][signature:N]
//   [signer_id:32]
//   [timestamp:8]
//   [sequence:8]
//   [attestation_tag:1][attestation_data_len:4][attestation_data:N]
//
// Attestation tags:
//   0 = Originated
//   1 = Processed
//   2 = Forwarded
//   3 = HardwareAttested (followed by evidence bytes)

#[cfg(feature = "signing")]
pub(crate) fn serialize_signed(envelope: &SignedEnvelope) -> Vec<u8> {
    let mut buf = Vec::new();

    // payload
    write_length_prefixed(&mut buf, &envelope.payload);
    // signature
    write_length_prefixed(&mut buf, &envelope.signature);
    // signer_id (fixed 32 bytes)
    buf.extend_from_slice(&envelope.signer_id);
    // timestamp
    buf.extend_from_slice(&envelope.timestamp.to_le_bytes());
    // sequence
    buf.extend_from_slice(&envelope.sequence.to_le_bytes());
    // attestation
    serialize_attestation(&mut buf, &envelope.attestation);

    buf
}

#[cfg(feature = "signing")]
pub(crate) fn deserialize_signed(bytes: &[u8]) -> Result<SignedEnvelope, BridgeError> {
    let mut cursor = 0;

    let payload = read_length_prefixed(bytes, &mut cursor)?;
    let signature = read_length_prefixed(bytes, &mut cursor)?;

    if cursor + 32 > bytes.len() {
        return Err(BridgeError::Transport(
            "signed envelope too short for signer_id".into(),
        ));
    }
    let mut signer_id = [0u8; 32];
    signer_id.copy_from_slice(&bytes[cursor..cursor + 32]);
    cursor += 32;

    if cursor + 8 > bytes.len() {
        return Err(BridgeError::Transport(
            "signed envelope too short for timestamp".into(),
        ));
    }
    let timestamp = u64::from_le_bytes(
        bytes[cursor..cursor + 8]
            .try_into()
            .map_err(|_| BridgeError::Transport("invalid timestamp bytes".into()))?,
    );
    cursor += 8;

    if cursor + 8 > bytes.len() {
        return Err(BridgeError::Transport(
            "signed envelope too short for sequence".into(),
        ));
    }
    let sequence = u64::from_le_bytes(
        bytes[cursor..cursor + 8]
            .try_into()
            .map_err(|_| BridgeError::Transport("invalid sequence bytes".into()))?,
    );
    cursor += 8;

    let attestation = deserialize_attestation(bytes, &mut cursor)?;

    Ok(SignedEnvelope {
        payload,
        signature,
        signer_id,
        timestamp,
        sequence,
        attestation,
    })
}

#[cfg(feature = "signing")]
fn write_length_prefixed(buf: &mut Vec<u8>, data: &[u8]) {
    let len = data.len() as u32;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(data);
}

#[cfg(feature = "signing")]
fn read_length_prefixed(bytes: &[u8], cursor: &mut usize) -> Result<Vec<u8>, BridgeError> {
    if *cursor + 4 > bytes.len() {
        return Err(BridgeError::Transport(
            "signed envelope truncated at length prefix".into(),
        ));
    }
    let len = u32::from_le_bytes(
        bytes[*cursor..*cursor + 4]
            .try_into()
            .map_err(|_| BridgeError::Transport("invalid length prefix".into()))?,
    ) as usize;
    *cursor += 4;

    if *cursor + len > bytes.len() {
        return Err(BridgeError::Transport(
            "signed envelope truncated at field data".into(),
        ));
    }
    let data = bytes[*cursor..*cursor + len].to_vec();
    *cursor += len;
    Ok(data)
}

#[cfg(feature = "signing")]
fn serialize_attestation(buf: &mut Vec<u8>, attestation: &Attestation) {
    match attestation {
        Attestation::Originated => {
            buf.push(0);
            buf.extend_from_slice(&0u32.to_le_bytes());
        }
        Attestation::Processed => {
            buf.push(1);
            buf.extend_from_slice(&0u32.to_le_bytes());
        }
        Attestation::Forwarded => {
            buf.push(2);
            buf.extend_from_slice(&0u32.to_le_bytes());
        }
        Attestation::HardwareAttested(evidence) => {
            buf.push(3);
            write_length_prefixed_inline(buf, evidence);
        }
    }
}

#[cfg(feature = "signing")]
fn write_length_prefixed_inline(buf: &mut Vec<u8>, data: &[u8]) {
    let len = data.len() as u32;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(data);
}

#[cfg(feature = "signing")]
fn deserialize_attestation(bytes: &[u8], cursor: &mut usize) -> Result<Attestation, BridgeError> {
    if *cursor >= bytes.len() {
        return Err(BridgeError::Transport(
            "signed envelope missing attestation tag".into(),
        ));
    }
    let tag = bytes[*cursor];
    *cursor += 1;

    // Read data length (always present, 0 for tagless variants)
    if *cursor + 4 > bytes.len() {
        return Err(BridgeError::Transport(
            "signed envelope missing attestation data length".into(),
        ));
    }
    let data_len = u32::from_le_bytes(
        bytes[*cursor..*cursor + 4]
            .try_into()
            .map_err(|_| BridgeError::Transport("invalid attestation data length".into()))?,
    ) as usize;
    *cursor += 4;

    match tag {
        0 => {
            *cursor += data_len;
            Ok(Attestation::Originated)
        }
        1 => {
            *cursor += data_len;
            Ok(Attestation::Processed)
        }
        2 => {
            *cursor += data_len;
            Ok(Attestation::Forwarded)
        }
        3 => {
            if *cursor + data_len > bytes.len() {
                return Err(BridgeError::Transport(
                    "signed envelope truncated at attestation evidence".into(),
                ));
            }
            let evidence = bytes[*cursor..*cursor + data_len].to_vec();
            *cursor += data_len;
            Ok(Attestation::HardwareAttested(evidence))
        }
        _ => Err(BridgeError::Transport(
            format!("unknown attestation tag: {tag}").into(),
        )),
    }
}

// ── Replay Tracker ──────────────────────────────────────────

/// Sliding-window replay detector. Tracks recently seen sequence numbers
/// and rejects duplicates within the window.
#[cfg(feature = "signing")]
pub(crate) struct ReplayTracker {
    window_size: usize,
    seen: VecDeque<u64>,
}

#[cfg(feature = "signing")]
impl ReplayTracker {
    pub fn new(window_size: usize) -> Self {
        Self {
            window_size,
            seen: VecDeque::with_capacity(window_size),
        }
    }

    /// Check whether `sequence` is a replay. Returns `true` if the sequence
    /// number has not been seen before (i.e., it is fresh). Returns `false`
    /// if it is a duplicate within the current window.
    ///
    /// Fresh sequence numbers are recorded. When the window is full, the
    /// oldest entry is evicted to make room.
    pub fn check_and_record(&mut self, sequence: u64) -> bool {
        if self.seen.contains(&sequence) {
            return false;
        }
        if self.seen.len() >= self.window_size {
            self.seen.pop_front();
        }
        self.seen.push_back(sequence);
        true
    }
}

// ── Mode 2 (adversarial) tests for signing forgery ──────────
//
// These run in-crate so they can call the `pub(crate)` signing
// API directly. External tests cannot reach this surface; the
// integration test in `tests/mode2_v03_bridge_adversarial.rs`
// references this module by name in its docstring.

#[cfg(all(test, feature = "signing"))]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;

    /// Deterministic key builder. Caller picks the seed so two
    /// keys can be made distinct without any RNG dependency.
    fn keypair_from_seed(seed: u8) -> SigningKey {
        SigningKey::from_bytes(&[seed; 32])
    }

    fn trusted_set(keys: &[&SigningKey]) -> HashMap<[u8; 32], VerifyingKey> {
        let mut map = HashMap::new();
        for key in keys {
            let vk = key.verifying_key();
            map.insert(vk.to_bytes(), vk);
        }
        map
    }

    /// M2-C variant: payload tampered after signing → verification
    /// must fail. This is the headline guarantee that distinguishes
    /// real ed25519 signing from the placeholder XOR scheme that
    /// previously accepted forged envelopes.
    #[test]
    fn tampered_payload_fails_verification() {
        let signer = keypair_from_seed(0x11);
        let trusted = trusted_set(&[&signer]);

        let signed = sign_envelope(
            b"clean-event-bytes".to_vec(),
            &signer,
            1,
            Attestation::Originated,
        );
        let mut wire = serialize_signed(&signed);

        // Mutate one byte mid-buffer. Wire format starts with a
        // payload length prefix; flipping a byte inside the
        // payload area breaks the signature.
        let target = 8;
        assert!(wire.len() > target);
        wire[target] ^= 0xFF;

        let parsed = deserialize_signed(&wire).expect("still parses");
        assert!(
            matches!(
                verify_envelope(&parsed, &trusted),
                Err(BridgeError::SignatureInvalid)
            ),
            "tampered payload must yield SignatureInvalid"
        );
    }

    /// M2-C variant: signature is from a key NOT in the trusted
    /// set. Verification must reject. Confirms the trust boundary
    /// is exactly the trusted_keys map; key rotation works by
    /// removing the old key from this map.
    #[test]
    fn untrusted_signer_fails_verification() {
        let signer = keypair_from_seed(0x22);
        let other = keypair_from_seed(0x33);

        // Trusted set has `other` but NOT `signer`.
        let trusted = trusted_set(&[&other]);

        let signed = sign_envelope(
            b"clean-event-bytes".to_vec(),
            &signer,
            1,
            Attestation::Originated,
        );
        assert!(
            matches!(
                verify_envelope(&signed, &trusted),
                Err(BridgeError::SignatureInvalid)
            ),
            "envelope from an untrusted signer must yield SignatureInvalid"
        );
    }

    /// M2-C variant: signature bytes themselves are flipped (not
    /// the payload). Confirms verification doesn't have a
    /// "default-accept on unparseable signature" failure mode.
    #[test]
    fn tampered_signature_fails_verification() {
        let signer = keypair_from_seed(0x44);
        let trusted = trusted_set(&[&signer]);

        let mut signed = sign_envelope(
            b"clean-event-bytes".to_vec(),
            &signer,
            1,
            Attestation::Originated,
        );
        // Flip the first signature byte. ed25519 signatures are 64
        // bytes; any change should invalidate.
        signed.signature[0] ^= 0x55;

        assert!(
            matches!(
                verify_envelope(&signed, &trusted),
                Err(BridgeError::SignatureInvalid)
            ),
            "tampered signature must yield SignatureInvalid"
        );
    }

    /// Round-trip happy path, kept here for adversarial-test
    /// completeness: the same envelope must verify under the
    /// trusted set that includes the signer.
    #[test]
    fn untampered_envelope_verifies() {
        let signer = keypair_from_seed(0x55);
        let trusted = trusted_set(&[&signer]);

        let signed = sign_envelope(
            b"clean-event-bytes".to_vec(),
            &signer,
            1,
            Attestation::Originated,
        );
        let wire = serialize_signed(&signed);
        let parsed = deserialize_signed(&wire).expect("parses");
        assert!(verify_envelope(&parsed, &trusted).is_ok());
    }

    /// M2-C variant 4: tampering with the `attestation` field after
    /// signing. Per Chain 6 / Chain 17, the attestation tag
    /// (Originated / Processed / Forwarded / HardwareAttested) is
    /// derived by the sender from `(origin, processor_touched)`. A
    /// receiver presented with a signed envelope whose attestation
    /// is mutated mid-flight rejects with `SignatureInvalid` because
    /// `build_signing_message` covers the attestation tag (and any
    /// HardwareAttested evidence bytes) as part of the signed
    /// message. This closed finding F-V03-2 (Experiment 004).
    #[test]
    fn tampered_attestation_fails_verification() {
        let signer = keypair_from_seed(0x66);
        let trusted = trusted_set(&[&signer]);

        // Sender signs as Originated.
        let mut signed = sign_envelope(
            b"clean-event-bytes".to_vec(),
            &signer,
            1,
            Attestation::Originated,
        );
        // Adversary mutates the attestation field on the wire.
        signed.attestation = Attestation::Processed;

        assert!(
            matches!(
                verify_envelope(&signed, &trusted),
                Err(BridgeError::SignatureInvalid)
            ),
            "F-V03-2 fix: tampering with the attestation field must \
             yield SignatureInvalid (the field is now part of the \
             signed message)."
        );
    }

    /// Companion to the F-V03-2 fix: HardwareAttested evidence is
    /// also covered by the signed message.
    #[test]
    fn tampered_hardware_attestation_evidence_fails_verification() {
        let signer = keypair_from_seed(0x77);
        let trusted = trusted_set(&[&signer]);

        let mut signed = sign_envelope(
            b"clean-event-bytes".to_vec(),
            &signer,
            1,
            Attestation::HardwareAttested(b"original-tee-evidence".to_vec()),
        );
        // Mutate the evidence bytes.
        if let Attestation::HardwareAttested(ref mut bytes) = signed.attestation {
            bytes[0] ^= 0xFF;
        }

        assert!(
            matches!(
                verify_envelope(&signed, &trusted),
                Err(BridgeError::SignatureInvalid)
            ),
            "F-V03-2 fix: tampering with HardwareAttested evidence \
             bytes must yield SignatureInvalid"
        );
    }
}
