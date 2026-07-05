#[cfg(feature = "signing")]
use crate::traits::TeeProvider;
#[cfg(feature = "signing")]
use crate::types::Attestation;

/// Attempt to upgrade the base attestation level to `HardwareAttested` using
/// the provided TEE provider.
///
/// If `tee_provider` is `Some` and its `attest()` call succeeds, the returned
/// attestation is `Attestation::HardwareAttested` carrying the evidence bytes.
/// Otherwise the base attestation is returned unchanged.
#[cfg(feature = "signing")]
pub(crate) fn get_attestation_with_tee(
    base_attestation: Attestation,
    tee_provider: Option<&dyn TeeProvider>,
) -> Attestation {
    match tee_provider {
        Some(provider) => match provider.attest() {
            Ok(evidence) => Attestation::HardwareAttested(evidence),
            Err(_) => base_attestation,
        },
        None => base_attestation,
    }
}
