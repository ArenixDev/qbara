#[cfg(feature = "signing")]
use std::collections::HashMap;
#[cfg(feature = "signing")]
use std::time::Duration;

#[cfg(feature = "signing")]
use ed25519_dalek::{Signer, Verifier, VerifyingKey};

#[cfg(feature = "signing")]
use crate::error::BridgeError;
#[cfg(feature = "signing")]
use crate::traits::BridgeTransport;

/// Timeout for each handshake step.
#[cfg(feature = "signing")]
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Generate a 32-byte challenge that is unique per handshake attempt.
///
/// Uses a combination of high-resolution system time, thread identity, and
/// a monotonic counter to produce a value that will not repeat. This is not
/// cryptographically random, but the security property we need is replay
/// prevention (the verifier checks a signature over *this specific* challenge),
/// not unpredictability.
#[cfg(feature = "signing")]
fn generate_challenge() -> [u8; 32] {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX epoch")
        .as_nanos();

    let counter_val = COUNTER.fetch_add(1, Ordering::Relaxed);
    let thread_id_hash = {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        std::thread::current().id().hash(&mut hasher);
        hasher.finish()
    };

    // Mix all entropy sources into 32 bytes via simple concatenation and
    // spreading. We use the nanos (16 bytes as u128 LE), the counter (8 bytes),
    // and the thread id hash (8 bytes) = exactly 32 bytes.
    let mut challenge = [0u8; 32];
    challenge[0..16].copy_from_slice(&nanos.to_le_bytes());
    challenge[16..24].copy_from_slice(&counter_val.to_le_bytes());
    challenge[24..32].copy_from_slice(&thread_id_hash.to_le_bytes());
    challenge
}

/// Execute a mutual-authentication handshake over a bridge transport.
///
/// Protocol:
/// 1. Generate a 32-byte challenge.
/// 2. Sign the challenge with our signing key.
/// 3. Send: our public key (32 bytes) + challenge (32 bytes) + signature (64 bytes) = 128 bytes.
/// 4. Receive their message: their public key (32) + their challenge (32) + their signature of
///    our challenge (64) = 128 bytes. (Note: the received signature is over *their* challenge,
///    proving they hold the private key. We then sign *their* challenge to prove we hold ours.)
/// 5. Verify their public key is in our trusted set.
/// 6. Verify their signature of their challenge (proves they hold the key).
/// 7. Sign their challenge, send back our signature (64 bytes).
/// 8. Receive their signature of our challenge (64 bytes), verify it.
///
/// Both sides run this concurrently. The wire messages interleave:
///   A sends (pubkey + challenge_a + sig(challenge_a))
///   B sends (pubkey + challenge_b + sig(challenge_b))
///   A receives B's message, verifies, signs challenge_b, sends sig(challenge_b)
///   B receives A's message, verifies, signs challenge_a, sends sig(challenge_a)
///   A receives B's sig(challenge_a), verifies
///   B receives A's sig(challenge_b), verifies
#[cfg(feature = "signing")]
pub(crate) fn execute_mutual_auth(
    transport: &dyn BridgeTransport,
    signing_key: &ed25519_dalek::SigningKey,
    trusted_keys: &HashMap<[u8; 32], VerifyingKey>,
) -> Result<(), BridgeError> {
    let our_pubkey = signing_key.verifying_key();
    let our_pubkey_bytes = our_pubkey.to_bytes();

    // Step 1: Generate our challenge
    let our_challenge = generate_challenge();

    // Step 2: Sign our own challenge (proves we hold the key associated with our pubkey)
    let our_sig = signing_key.sign(&our_challenge);

    // Step 3: Send our public key + challenge + signature
    let mut outbound = Vec::with_capacity(128);
    outbound.extend_from_slice(&our_pubkey_bytes);
    outbound.extend_from_slice(&our_challenge);
    outbound.extend_from_slice(&our_sig.to_bytes());

    transport
        .send(&outbound, HANDSHAKE_TIMEOUT)
        .map_err(BridgeError::Transport)?;

    // Step 4: Receive their intro message
    let their_intro = transport
        .recv(HANDSHAKE_TIMEOUT)
        .map_err(BridgeError::Transport)?;

    if their_intro.len() != 128 {
        return Err(BridgeError::SignatureInvalid);
    }

    let mut their_pubkey_bytes = [0u8; 32];
    their_pubkey_bytes.copy_from_slice(&their_intro[0..32]);

    let mut their_challenge = [0u8; 32];
    their_challenge.copy_from_slice(&their_intro[32..64]);

    let their_sig_bytes: [u8; 64] = their_intro[64..128]
        .try_into()
        .map_err(|_| BridgeError::SignatureInvalid)?;
    let their_self_sig = ed25519_dalek::Signature::from_bytes(&their_sig_bytes);

    // Step 5: Verify their public key is trusted
    let their_verifying_key = trusted_keys
        .get(&their_pubkey_bytes)
        .ok_or(BridgeError::SignatureInvalid)?;

    // Step 6: Verify they signed their own challenge (proves key ownership)
    their_verifying_key
        .verify(&their_challenge, &their_self_sig)
        .map_err(|_| BridgeError::SignatureInvalid)?;

    // Step 7: Sign their challenge, send it back
    let our_sig_of_their_challenge = signing_key.sign(&their_challenge);
    transport
        .send(&our_sig_of_their_challenge.to_bytes(), HANDSHAKE_TIMEOUT)
        .map_err(BridgeError::Transport)?;

    // Step 8: Receive their signature of our challenge, verify
    let their_sig_of_our_challenge_bytes = transport
        .recv(HANDSHAKE_TIMEOUT)
        .map_err(BridgeError::Transport)?;

    if their_sig_of_our_challenge_bytes.len() != 64 {
        return Err(BridgeError::SignatureInvalid);
    }

    let their_sig_of_our_challenge_arr: [u8; 64] = their_sig_of_our_challenge_bytes
        .as_slice()
        .try_into()
        .map_err(|_| BridgeError::SignatureInvalid)?;
    let their_sig_of_our_challenge =
        ed25519_dalek::Signature::from_bytes(&their_sig_of_our_challenge_arr);

    their_verifying_key
        .verify(&our_challenge, &their_sig_of_our_challenge)
        .map_err(|_| BridgeError::SignatureInvalid)?;

    Ok(())
}
