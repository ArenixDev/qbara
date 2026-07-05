//! Seed module: `SeedForge` for building seed files and `verify_seed` for
//! validating them during `.build()`.

#[cfg(any(feature = "persistence", feature = "encryption"))]
pub mod forge;

#[cfg(any(feature = "persistence", feature = "encryption"))]
pub(crate) mod verify;
