//! Test fixtures shared by the unit tests: random User pubkeys, the Stream events of one,
//! and the Protocol violation of a Cursor that does not move forward.

use pubky::{Keypair, PubkyResource, PublicKey};

use crate::{EventType, ProtocolViolation, StreamEvent};

/// A random pubkey, for a User pubkey or a Homeserver pubkey.
pub(crate) fn key() -> PublicKey {
    Keypair::random().public_key()
}

/// An Event of `user_pubkey`'s at `cursor`.
pub(crate) fn event(user_pubkey: &PublicKey, cursor: u64) -> StreamEvent {
    let resource = PubkyResource::new(user_pubkey.clone(), "/pub/app/item").expect("valid path");
    StreamEvent::new(EventType::Put, &resource, cursor)
}

/// The `CursorNotAdvanced` a Protocol check reports for `got` after `requested`: with the
/// User pubkey of an Event stream, or `None` for an Events feed.
pub(crate) fn not_advanced(
    user_pubkey: Option<&PublicKey>,
    requested: u64,
    got: u64,
) -> ProtocolViolation {
    ProtocolViolation::CursorNotAdvanced {
        user_pubkey: user_pubkey.cloned(),
        requested,
        got,
    }
}
