//! The Protocol checks of an Event stream (`/events-stream`), and the [`ProtocolViolation`]
//! every Protocol check reports. The Events feed's is [`FeedBatch::closing_cursor`].
//!
//! Use them when you read an Event stream yourself, through
//! [`StreamReader`](crate::StreamReader) in your own [`Run`](crate::Run). A Stream consumer
//! ([`Watcher::stream`](crate::Watcher::stream)) calls them for you.

#![allow(
    clippy::result_large_err,
    reason = "`ProtocolViolation` is about 392 bytes, for the User pubkeys it carries, and its fields stay unboxed"
)]

use pubky::{EventCursor, PublicKey};
use thiserror::Error;

use crate::StreamEvent;
#[cfg(doc)]
use crate::{FeedBatch, StopReason, WatcherError};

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
        /// Without its [`CURSOR_PREFIX`](crate::CURSOR_PREFIX).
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

/// A Protocol check of an Event stream's Batch: every Event's Cursor advances past the one
/// before it, starting from `requested`, the Cursor the Batch of `user_pubkey`'s Event stream
/// was read from. A Cursor that does not advance would let a Homeserver send the user's
/// Events again or out of order.
///
/// It reads the Cursors only, not whose Events they are: that is
/// [`check_stream_user_pubkey`]. A Batch with no Events passes.
///
/// Its error is always [`ProtocolViolation::CursorNotAdvanced`] naming `user_pubkey`, for the
/// first Event whose Cursor does not advance. It stops nothing: the caller decides what
/// follows.
pub fn check_stream_cursors(
    user_pubkey: &PublicKey,
    requested: EventCursor,
    events: &[StreamEvent],
) -> Result<(), ProtocolViolation> {
    // The Cursor the next Event must advance past: `requested`, then each Event's in turn.
    let mut previous = requested;
    for event in events {
        if event.cursor <= previous {
            return Err(ProtocolViolation::CursorNotAdvanced {
                user_pubkey: Some(user_pubkey.clone()),
                previous,
                got: event.cursor,
            });
        }
        previous = event.cursor;
    }
    Ok(())
}

/// A Protocol check of one Stream event: `event` belongs to `user_pubkey`, the User pubkey
/// whose Event stream it was read from. Otherwise a Homeserver read for `user_pubkey` would
/// hand over Events of another User pubkey.
///
/// It checks one Event, so that a Run can call it before it hands each Event to the Handler,
/// and choose what becomes of the Events before an Event of another User pubkey.
///
/// Its error is always [`ProtocolViolation::UnexpectedUserPubkey`]. It stops nothing: the
/// caller decides what follows.
pub fn check_stream_user_pubkey(
    user_pubkey: &PublicKey,
    event: &StreamEvent,
) -> Result<(), ProtocolViolation> {
    if event.user_pubkey() != user_pubkey {
        return Err(ProtocolViolation::UnexpectedUserPubkey {
            user_pubkey: user_pubkey.clone(),
            got: event.user_pubkey().clone(),
        });
    }
    Ok(())
}

/// A Protocol check of an Event stream's Batch: `events`, read from `user_pubkey`'s Event
/// stream with `limit`, holds no more than `limit` Events.
///
/// It is kept apart from [`check_stream_cursors`] and [`check_stream_user_pubkey`], so that a
/// Run can take it or leave it.
///
/// Its error is always [`ProtocolViolation::TooManyEvents`]. It stops nothing: the caller
/// decides what follows.
pub fn check_stream_limit(
    user_pubkey: &PublicKey,
    limit: u16,
    events: &[StreamEvent],
) -> Result<(), ProtocolViolation> {
    if events.len() > usize::from(limit) {
        return Err(ProtocolViolation::TooManyEvents {
            user_pubkey: user_pubkey.clone(),
            got: events.len(),
            limit,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use pubky::EventCursor;

    use super::{check_stream_cursors, check_stream_limit, check_stream_user_pubkey};
    use crate::fixtures::{event, key, not_advanced};
    use crate::ProtocolViolation;

    // --- ProtocolViolation ---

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

    // --- check_stream_cursors ---

    /// Cursors that advance from the requested one pass, and so does a Batch with none.
    #[test]
    fn cursors_that_advance_pass() {
        let alice = key();
        let events = [event(&alice, 11), event(&alice, 12), event(&alice, 20)];

        assert_eq!(
            check_stream_cursors(&alice, EventCursor::new(10), &events),
            Ok(())
        );
        assert_eq!(
            check_stream_cursors(&alice, EventCursor::new(10), &[]),
            Ok(())
        );
    }

    /// The first Event must advance past the Cursor the Batch was read from: one that does
    /// not would be read again.
    #[test]
    fn a_first_cursor_that_does_not_advance_past_the_requested_one_is_reported() {
        let alice = key();
        for got in [10, 3] {
            assert_eq!(
                check_stream_cursors(&alice, EventCursor::new(10), &[event(&alice, got)]),
                Err(not_advanced(Some(&alice), 10, got)),
                "{got}"
            );
        }
    }

    /// Each later Event must advance past the previous one's Cursor: a repeated or reordered
    /// Event is reported against the Cursor before it.
    #[test]
    fn a_cursor_that_does_not_advance_past_the_previous_events_is_reported() {
        let alice = key();
        for got in [12, 11] {
            let events = [event(&alice, 11), event(&alice, 12), event(&alice, got)];
            assert_eq!(
                check_stream_cursors(&alice, EventCursor::new(10), &events),
                Err(not_advanced(Some(&alice), 12, got)),
                "{got}"
            );
        }
    }

    /// The check reads Cursors only: the User pubkey it reports is the one given, whoever's
    /// the Event is.
    #[test]
    fn the_violation_names_the_user_pubkey_given() {
        let (alice, mallory) = (key(), key());
        assert_eq!(
            check_stream_cursors(&alice, EventCursor::new(10), &[event(&mallory, 9)]),
            Err(not_advanced(Some(&alice), 10, 9))
        );
    }

    // --- check_stream_user_pubkey ---

    /// An Event of the User pubkey whose Event stream it is passes.
    #[test]
    fn an_event_of_the_streams_own_user_pubkey_passes() {
        let alice = key();
        assert_eq!(check_stream_user_pubkey(&alice, &event(&alice, 11)), Ok(()));
    }

    /// An Event of another User pubkey in `user_pubkey`'s Event stream is reported.
    #[test]
    fn an_event_of_another_user_pubkey_is_unexpected() {
        let (alice, mallory) = (key(), key());
        assert_eq!(
            check_stream_user_pubkey(&alice, &event(&mallory, 11)),
            Err(ProtocolViolation::UnexpectedUserPubkey {
                user_pubkey: alice.clone(),
                got: mallory.clone(),
            })
        );
    }

    // --- check_stream_limit ---

    /// A Batch of exactly `limit` Events passes, and so does one with none.
    #[test]
    fn a_batch_of_at_most_the_limit_passes() {
        let alice = key();
        let events = [event(&alice, 11), event(&alice, 12)];

        assert_eq!(check_stream_limit(&alice, 2, &events), Ok(()));
        assert_eq!(check_stream_limit(&alice, 2, &[]), Ok(()));
    }

    /// One Event past the limit is more than was asked for.
    #[test]
    fn a_batch_of_one_event_past_the_limit_is_too_many() {
        let alice = key();
        let events = [event(&alice, 11), event(&alice, 12), event(&alice, 13)];

        assert_eq!(
            check_stream_limit(&alice, 2, &events),
            Err(ProtocolViolation::TooManyEvents {
                user_pubkey: alice.clone(),
                got: 3,
                limit: 2,
            })
        );
    }
}
