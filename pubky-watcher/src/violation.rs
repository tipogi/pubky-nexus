//! The [`ProtocolViolation`] every Protocol check reports. The Protocol checks themselves are
//! in [`protocol`](crate::protocol).

use pubky::{EventCursor, PublicKey};
use thiserror::Error;

#[cfg(doc)]
use crate::protocol::{
    check_stream_cursors, check_stream_limit, check_stream_user_pubkey, FeedBatch,
};
#[cfg(doc)]
use crate::{StopReason, StreamEvent, WatcherError};

/// A Protocol violation: an answer from a Homeserver that breaks the rules of its Events
/// feed or Event stream, as a Protocol check finds it. The Protocol checks are
/// [`FeedBatch::closing_cursor`], [`check_stream_limit`], [`check_stream_cursors`] and
/// [`check_stream_user_pubkey`]; each stops nothing: the caller decides what follows.
///
/// The Consumers handle none of the answer's Events and stop: see [`WatcherError::Protocol`]
/// and [`StopReason::Protocol`].
///
/// A `ProtocolViolation` is about 392 bytes, for the User pubkeys it carries. Clippy's
/// `result_large_err` warns on a function that returns a `Result` whose error is over 128
/// bytes, so a function of your own that returns it, such as one that runs several Protocol
/// checks in a row, needs `#[allow(clippy::result_large_err)]`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ProtocolViolation {
    /// An Events feed's Batch had Events but no `cursor:` line.
    /// Found by [`FeedBatch::closing_cursor`].
    #[error("the events feed sent events without a cursor line")]
    MissingCursor,
    /// The Cursor closing an Events feed's Batch is not a number.
    /// Found by [`FeedBatch::closing_cursor`].
    #[error("the events feed sent a cursor that is no number: {raw:?}")]
    MalformedCursor {
        /// The Cursor as the Homeserver sent it, cut to its first 4 KiB.
        /// Without its [`CURSOR_PREFIX`](crate::protocol::CURSOR_PREFIX).
        raw: String,
    },
    /// Events came with a Cursor that does not advance: it holds or goes back from the one it
    /// had to advance past, the one the Batch was read from or, on an Event stream, the
    /// previous Event's.
    /// Found by [`FeedBatch::closing_cursor`] and [`check_stream_cursors`].
    #[error("{}", cursor_not_advanced(.user_pubkey.as_ref(), *.previous, *.got))]
    CursorNotAdvanced {
        /// The User pubkey whose Event stream it was, from [`check_stream_cursors`]; `None`
        /// from [`FeedBatch::closing_cursor`].
        user_pubkey: Option<PublicKey>,
        /// The Cursor `got` had to advance past: the one the Batch was read from, or on an
        /// Event stream, the previous Event's after the first Event.
        previous: EventCursor,
        /// The Cursor the Homeserver sent.
        /// The Batch's Cursor on an Events feed, the Event's on an Event stream.
        got: EventCursor,
    },
    /// An Events feed's Batch had no Events but moved the Cursor, which would skip whatever
    /// lies between.
    /// Found by [`FeedBatch::closing_cursor`].
    #[error("the events feed sent no events but moved the cursor from {requested} to {got}")]
    CursorMovedWithoutEvents {
        /// The Cursor the Batch was read from.
        requested: EventCursor,
        /// The Cursor the Homeserver sent.
        /// The Batch's cursor line ([`FeedBatch::cursor`]).
        got: EventCursor,
    },
    /// An Event stream's Batch held more Events than were asked for.
    /// Found by [`check_stream_limit`].
    #[error(
        "the event stream of {} sent {got} events, more than the {limit} requested",
        .user_pubkey.z32()
    )]
    TooManyEvents {
        /// The User pubkey whose Event stream it was.
        user_pubkey: PublicKey,
        /// The Events the Batch held.
        got: usize,
        /// The Events asked for: the `limit` given to [`check_stream_limit`].
        limit: u16,
    },
    /// A User pubkey's Event stream held an Event of another User pubkey.
    /// Found by [`check_stream_user_pubkey`].
    #[error(
        "the event stream of {} sent an event of {}",
        .user_pubkey.z32(),
        .got.z32()
    )]
    UnexpectedUserPubkey {
        /// The User pubkey whose Event stream was read.
        user_pubkey: PublicKey,
        /// The User pubkey the Event carries ([`StreamEvent::user_pubkey`]).
        got: PublicKey,
    },
}

fn cursor_not_advanced(
    user_pubkey: Option<&PublicKey>,
    previous: EventCursor,
    got: EventCursor,
) -> String {
    match user_pubkey {
        None => format!(
            "the events feed sent events with cursor {got}, which does not advance past {previous}"
        ),
        Some(user_pubkey) => format!(
            "the event stream of {} sent cursor {got}, which does not advance past {previous}",
            user_pubkey.z32()
        ),
    }
}

#[cfg(test)]
mod tests {
    use pubky::EventCursor;

    use super::ProtocolViolation;
    use crate::fixtures::{key, not_advanced};

    /// The message of a Protocol violation prints each Cursor as a plain number.
    #[test]
    fn messages_print_cursors_as_plain_numbers() {
        let alice = key();

        assert_eq!(
            not_advanced(None, 10, 3).to_string(),
            "the events feed sent events with cursor 3, which does not advance past 10"
        );
        assert_eq!(
            not_advanced(Some(&alice), 10, 3).to_string(),
            format!(
                "the event stream of {} sent cursor 3, which does not advance past 10",
                alice.z32()
            )
        );
        assert_eq!(
            ProtocolViolation::CursorMovedWithoutEvents {
                requested: EventCursor::new(10),
                got: EventCursor::new(11),
            }
            .to_string(),
            "the events feed sent no events but moved the cursor from 10 to 11"
        );
    }
}
