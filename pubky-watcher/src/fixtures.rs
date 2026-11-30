//! Test fixtures shared by the unit tests: random User pubkeys, the Stream events of one,
//! the Protocol violation of a Cursor that does not advance, a leaked value, and a check of
//! the captured logs.

use pubky::{EventCursor, Keypair, PubkyResource, PublicKey};

use crate::{EventType, ProtocolViolation, StreamEvent};

/// `value`, kept for the rest of the test run: a fake reader or Handler a Consumer takes by
/// value that the test still looks at afterwards.
pub(crate) fn leak<T>(value: T) -> &'static T {
    Box::leak(Box::new(value))
}

/// A random pubkey, for a User pubkey or a Homeserver pubkey.
pub(crate) fn key() -> PublicKey {
    Keypair::random().public_key()
}

/// An Event of `user_pubkey`'s at `cursor`.
pub(crate) fn event(user_pubkey: &PublicKey, cursor: u64) -> StreamEvent {
    let resource = PubkyResource::new(user_pubkey.clone(), "/pub/app/item").expect("valid path");
    StreamEvent::new(EventType::Put, &resource, EventCursor::new(cursor))
}

/// The `CursorNotAdvanced` a Protocol check reports for `got` after `previous`: with the
/// User pubkey of an Event stream, or `None` for an Events feed.
pub(crate) fn not_advanced(
    user_pubkey: Option<&PublicKey>,
    previous: u64,
    got: u64,
) -> ProtocolViolation {
    ProtocolViolation::CursorNotAdvanced {
        user_pubkey: user_pubkey.cloned(),
        previous: EventCursor::new(previous),
        got: EventCursor::new(got),
    }
}

/// Checks that one `ERROR` line of the captured logs contains every one of `texts` (its
/// message, a `field=value`), for `logs_assert`: the `Err` says that none does.
pub(crate) fn an_error_line_contains(lines: &[&str], texts: &[&str]) -> Result<(), String> {
    lines
        .iter()
        .any(|line| line.contains(" ERROR ") && texts.iter().all(|text| line.contains(text)))
        .then_some(())
        .ok_or(format!("no error line contains all of {texts:?}"))
}
