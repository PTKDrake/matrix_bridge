//! A small client over `matrix-sdk` for encrypted chat apps.
//!
//! It owns the Matrix session, the encrypted store and the identity of the device. It knows nothing about the
//! app around it: where credentials come from, what a device is called and what the screens say are the app's.

#[cfg(target_os = "android")]
mod android;
pub mod api;
mod client;
mod error;
mod frb_generated;
mod history;
mod verification;

pub use client::{BridgeClient, ClientConfig, DeviceTrust, IdentityReset, Message, Session};
pub use error::{BridgeError, Result};
pub use history::SignedToDevice;
pub use matrix_sdk;
pub use verification::{IncomingVerification, QrFlow, VerificationFlow};
