//! The line protocol of an Events feed (`/events/`): a `text/plain` body with one Event line
//! per Event (`PUT <uri>` / `DEL <uri>`), closed by a `cursor: <value>` line.
//!
//! Use [`FeedBatch::split`] and the Protocol check [`FeedBatch::closing_cursor`] when you read
//! an Events feed yourself, through [`FeedReader`](crate::FeedReader) in your own
//! [`Run`](crate::Run), and [`FeedEvent`] when the Event type and the URI are all your Handler
//! needs. A Feed consumer ([`Watcher::feed`](crate::Watcher::feed)) does all of it for you.

use std::convert::Infallible;

use pubky::EventCursor;

use crate::client::{format_error_body, EventType, MAX_ERROR_BODY};
use crate::hooks::{EventLineOutcome, FromEventLine};
use crate::ProtocolViolation;

/// Prefix of the line closing an Events feed's Batch with the Cursor to resume from.
/// [`FeedBatch::split`] reads it.
pub const CURSOR_PREFIX: &str = "cursor: ";

/// A Feed event: an Event read from a Homeserver's Events feed, `PUT <uri>` or `DEL <uri>`.
///
/// The Event a Feed consumer ([`Watcher::feed`](crate::Watcher::feed)) hands to its Handler.
/// An Indexer that needs richer parsing defines its own type and implements
/// [`FromEventLine`] for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedEvent {
    /// `PUT` or `DEL`, as an [`EventType`].
    pub event_type: EventType,
    /// The URI of the Event line it was parsed from, or the one [`Self::new`] was given,
    /// unchanged.
    uri: String,
}

impl FeedEvent {
    /// The Event `event_type` on the Resource at `uri`. The URI is kept as given, unchecked:
    /// [`Self::uri`] returns it unchanged, `pubky://` URI or not.
    pub fn new(event_type: EventType, uri: impl Into<String>) -> Self {
        Self {
            event_type,
            uri: uri.into(),
        }
    }

    /// The Resource's `pubky://` URI, as the Homeserver sent it, on an Event parsed from an
    /// Event line; on one built with [`Self::new`], the URI it was given, unchecked.
    /// A `PUT`'s Resource is read with
    /// [`ResourceReader::read_resource`](crate::ResourceReader::read_resource).
    pub fn uri(&self) -> &str {
        &self.uri
    }
}

/// Parsing never fails: an empty line is [`EventLineOutcome::Skipped`], and a line that is
/// not `PUT <uri>` or `DEL <uri>` is [`EventLineOutcome::Unrecognized`]. Only the first space
/// separates the Event type from the URI: Homeservers write a stored file's name unencoded,
/// and a name may contain spaces.
impl FromEventLine for FeedEvent {
    type Error = Infallible;

    fn from_event_line(line: &str) -> Result<EventLineOutcome<Self>, Self::Error> {
        if line.trim().is_empty() {
            return Ok(EventLineOutcome::Skipped);
        }

        let Some((event_type, uri)) = line.split_once(' ') else {
            return Ok(EventLineOutcome::Unrecognized {
                reason: format!("expected `<METHOD> <uri>`, got: {line}"),
            });
        };

        let event_type = match event_type {
            "PUT" => EventType::Put,
            "DEL" => EventType::Del,
            other => {
                return Ok(EventLineOutcome::Unrecognized {
                    reason: format!("unknown event method: {other}"),
                });
            }
        };

        if uri.trim().is_empty() {
            return Ok(EventLineOutcome::Unrecognized {
                reason: format!("missing uri in event line: {line}"),
            });
        }

        Ok(EventLineOutcome::Parsed(Self::new(event_type, uri)))
    }
}

/// The Batch one read of an Events feed returns, split into its Event lines and the Cursor
/// closing it.
///
/// The Homeserver sends the cursor line last, but that is positional convention
/// rather than something we can rely on from an untrusted peer: the split is
/// order-independent, and if a Batch carries several cursor lines the last one
/// wins, being the position the Homeserver ends the Batch at.
/// Built by [`FeedBatch::split`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedBatch<'a> {
    /// The Event lines, in the order the Homeserver sent them, for
    /// [`FromEventLine::from_event_line`](crate::FromEventLine::from_event_line).
    pub event_lines: Vec<&'a str>,
    /// Raw, still unparsed value of the Batch's cursor line, if it carried one.
    /// It is what follows [`CURSOR_PREFIX`].
    pub cursor: Option<&'a str>,
}

impl<'a> FeedBatch<'a> {
    /// Splits the lines of an Events feed's response.
    /// A line starting with [`CURSOR_PREFIX`] is a cursor line; any other is an Event line.
    pub fn split(lines: &'a [String]) -> Self {
        let mut event_lines = Vec::with_capacity(lines.len());
        let mut cursor = None;

        for line in lines {
            match line.strip_prefix(CURSOR_PREFIX) {
                Some(value) => cursor = Some(value),
                None => event_lines.push(line.as_str()),
            }
        }

        Self {
            event_lines,
            cursor,
        }
    }

    /// Whether the Batch carried anything other than its cursor line: whether
    /// [`Self::event_lines`] is non-empty.
    ///
    /// Deliberately counts *every* non-cursor line, including ones that later
    /// parse as skipped or unrecognized: those still legitimately advance the
    /// Cursor, so narrowing this to "lines that reached a Handler" would let a
    /// non-advancing Cursor through and re-open the replay loop.
    pub fn has_events(&self) -> bool {
        !self.event_lines.is_empty()
    }

    /// The Protocol check of an Events feed's Batch: the Cursor that closes this Batch, read
    /// after `requested`, the Cursor the Batch was read from. Call it before any Event of the
    /// Batch is handled, and store the Cursor it returns once they are.
    ///
    /// The Batch's cursor line must be a number. With Events, it must advance past `requested`;
    /// without Events, it must be `requested` itself. A Batch with no Events and no cursor
    /// line, which is what an idle Homeserver sends, closes with `requested`.
    ///
    /// Its error is always one of [`ProtocolViolation::MissingCursor`],
    /// [`ProtocolViolation::MalformedCursor`], [`ProtocolViolation::CursorNotAdvanced`] (with
    /// no User pubkey) and [`ProtocolViolation::CursorMovedWithoutEvents`]. It stops nothing:
    /// the caller decides what follows.
    #[allow(
        clippy::result_large_err,
        reason = "`ProtocolViolation` is about 392 bytes, for the User pubkeys of its Event stream variants"
    )]
    pub fn closing_cursor(&self, requested: EventCursor) -> Result<EventCursor, ProtocolViolation> {
        let got = self
            .cursor
            .map(|raw| {
                raw.parse::<EventCursor>()
                    .map_err(|_| ProtocolViolation::MalformedCursor {
                        raw: format_error_body(raw.as_bytes(), MAX_ERROR_BODY),
                    })
            })
            .transpose()?;

        match (self.has_events(), got) {
            (false, None) => Ok(requested),
            (true, None) => Err(ProtocolViolation::MissingCursor),
            (true, Some(got)) if got <= requested => Err(ProtocolViolation::CursorNotAdvanced {
                user_pubkey: None,
                previous: requested,
                got,
            }),
            (false, Some(got)) if got != requested => {
                Err(ProtocolViolation::CursorMovedWithoutEvents { requested, got })
            }
            (_, Some(got)) => Ok(got),
        }
    }
}

#[cfg(test)]
mod tests {
    use pubky::EventCursor;

    use super::{FeedBatch, FeedEvent};
    use crate::client::MAX_ERROR_BODY;
    use crate::fixtures::not_advanced;
    use crate::{EventLineOutcome, EventType, FromEventLine, ProtocolViolation};

    fn parsed(line: &str) -> FeedEvent {
        match FeedEvent::from_event_line(line).unwrap() {
            EventLineOutcome::Parsed(event) => event,
            other => panic!("{line:?} did not parse: {other:?}"),
        }
    }

    fn unrecognized(line: &str) -> bool {
        matches!(
            FeedEvent::from_event_line(line).unwrap(),
            EventLineOutcome::Unrecognized { .. }
        )
    }

    // --- FeedEvent::new ---

    /// A Feed event built without a Homeserver, as in an Indexer's Handler test, gives back
    /// the Event type and the URI it was built with.
    #[test]
    fn a_built_feed_event_returns_its_event_type_and_uri() {
        let event = FeedEvent::new(EventType::Del, "pubky://a/pub/x");

        assert_eq!(event.event_type, EventType::Del);
        assert_eq!(event.uri(), "pubky://a/pub/x");
    }

    // --- FeedEvent::from_event_line ---

    #[test]
    fn put_and_del_lines_parse() {
        assert_eq!(
            parsed("PUT pubky://a/pub/x"),
            FeedEvent::new(EventType::Put, "pubky://a/pub/x")
        );
        assert_eq!(parsed("DEL pubky://a/pub/x").event_type, EventType::Del);
    }

    /// Only the first space separates the Event type from the URI, so a file name with spaces
    /// stays in the URI.
    #[test]
    fn the_uri_runs_from_the_first_space_to_the_end() {
        assert_eq!(
            parsed("PUT pubky://a/pub/files/my holiday photo.jpg").uri(),
            "pubky://a/pub/files/my holiday photo.jpg"
        );
    }

    #[test]
    fn empty_lines_are_skipped() {
        assert!(matches!(
            FeedEvent::from_event_line("").unwrap(),
            EventLineOutcome::Skipped
        ));
    }

    #[test]
    fn other_lines_are_unrecognized() {
        assert!(unrecognized("PUT"));
        assert!(unrecognized("PUT "));
        assert!(unrecognized("PATCH pubky://a/pub/x"));
        assert!(unrecognized("put pubky://a/pub/x"));
    }

    /// A cursor line that reaches the parser is no Event either.
    #[test]
    fn a_cursor_line_is_unrecognized() {
        assert!(unrecognized("cursor: 42"));
    }

    fn lines(raw: &[&str]) -> Vec<String> {
        raw.iter().map(|l| l.to_string()).collect()
    }

    // --- FeedBatch::split ---

    /// The usual shape: Event lines followed by the Cursor that closes the Batch.
    #[test]
    fn splits_events_from_the_trailing_cursor() {
        let lines = lines(&["PUT pubky://a/pub/x", "DEL pubky://b/pub/y", "cursor: 42"]);
        let batch = FeedBatch::split(&lines);

        assert_eq!(
            batch.event_lines,
            vec!["PUT pubky://a/pub/x", "DEL pubky://b/pub/y"]
        );
        assert_eq!(batch.cursor, Some("42"));
        assert!(batch.has_events());
    }

    /// An idle Homeserver: a Cursor and nothing else, which must not read as "had events".
    #[test]
    fn cursor_only_batch_has_no_events() {
        let lines = lines(&["cursor: 42"]);
        let batch = FeedBatch::split(&lines);

        assert!(batch.event_lines.is_empty());
        assert_eq!(batch.cursor, Some("42"));
        assert!(!batch.has_events());
    }

    /// The Cursor is found wherever it sits, not only in last position.
    #[test]
    fn cursor_is_found_out_of_position() {
        let lines = lines(&["cursor: 42", "PUT pubky://a/pub/x"]);
        let batch = FeedBatch::split(&lines);

        assert_eq!(batch.event_lines, vec!["PUT pubky://a/pub/x"]);
        assert_eq!(batch.cursor, Some("42"));
    }

    /// Several cursor lines: the last one wins, being where the Batch ends.
    #[test]
    fn last_cursor_line_wins() {
        let lines = lines(&["cursor: 41", "PUT pubky://a/pub/x", "cursor: 42"]);
        let batch = FeedBatch::split(&lines);

        assert_eq!(batch.event_lines, vec!["PUT pubky://a/pub/x"]);
        assert_eq!(batch.cursor, Some("42"));
    }

    /// A Batch with no cursor line at all, which the caller rejects as stalled
    /// when it carries Event lines: there is nothing to move the Checkpoint with.
    #[test]
    fn batch_without_cursor_line() {
        let lines = lines(&["PUT pubky://a/pub/x"]);
        let batch = FeedBatch::split(&lines);

        assert_eq!(batch.event_lines, vec!["PUT pubky://a/pub/x"]);
        assert_eq!(batch.cursor, None);
        assert!(batch.has_events());
    }

    /// Lines that will later parse as skipped or unrecognized still count as
    /// events: they legitimately advance the Cursor, so a Batch made only of
    /// them must not be treated as an idle Homeserver's.
    #[test]
    fn unrecognized_lines_count_as_events() {
        let lines = lines(&["garbage", "cursor: 42"]);
        let batch = FeedBatch::split(&lines);

        assert_eq!(batch.event_lines, vec!["garbage"]);
        assert!(batch.has_events());
    }

    // --- FeedBatch::closing_cursor ---

    /// The Protocol check of the Homeserver's answer `raw`, read after `requested`.
    #[allow(
        clippy::result_large_err,
        reason = "it returns what `FeedBatch::closing_cursor` returns"
    )]
    fn closing_cursor(raw: &[&str], requested: u64) -> Result<EventCursor, ProtocolViolation> {
        let lines = lines(raw);
        FeedBatch::split(&lines).closing_cursor(EventCursor::new(requested))
    }

    /// A Batch of Events closes with the Cursor its cursor line carries.
    #[test]
    fn a_batch_of_events_closes_with_its_cursor() {
        assert_eq!(
            closing_cursor(
                &["PUT pubky://a/pub/x", "DEL pubky://a/pub/y", "cursor: 12"],
                10
            ),
            Ok(EventCursor::new(12))
        );
    }

    /// An idle Homeserver may repeat the Cursor it was read from, with no Events.
    #[test]
    fn an_idle_batch_repeating_the_cursor_closes_with_it() {
        assert_eq!(
            closing_cursor(&["cursor: 10"], 10),
            Ok(EventCursor::new(10))
        );
    }

    /// An idle Homeserver may send nothing at all: the Batch closes with the Cursor it was
    /// read from.
    #[test]
    fn an_empty_answer_closes_with_the_requested_cursor() {
        assert_eq!(closing_cursor(&[], 10), Ok(EventCursor::new(10)));
    }

    /// Events without a cursor line would have the next Read ask for the same Batch again.
    #[test]
    fn events_without_a_cursor_line_are_a_missing_cursor() {
        assert_eq!(
            closing_cursor(&["PUT pubky://a/pub/x"], 10),
            Err(ProtocolViolation::MissingCursor)
        );
    }

    /// A Cursor that is no number is reported with the text the Homeserver sent.
    #[test]
    fn a_cursor_that_is_no_number_is_malformed() {
        for (raw, sent) in [
            (vec!["PUT pubky://a/pub/x", "cursor: nope"], "nope"),
            (vec!["PUT pubky://a/pub/x", "cursor: -1"], "-1"),
            (vec!["cursor: 18446744073709551616"], "18446744073709551616"),
            (vec!["cursor: "], ""),
        ] {
            assert_eq!(
                closing_cursor(&raw, 10),
                Err(ProtocolViolation::MalformedCursor { raw: sent.into() }),
                "{raw:?}"
            );
        }
    }

    /// A cursor line far past 4 KiB is kept cut to its first 4 KiB, so that the violation
    /// does not carry megabytes of the Homeserver's text into a log line.
    #[test]
    fn a_malformed_cursor_is_cut_to_the_cap() {
        let sent = "9".repeat(MAX_ERROR_BODY * 256);
        let line = format!("cursor: {sent}");

        let Err(ProtocolViolation::MalformedCursor { raw }) =
            closing_cursor(&["PUT pubky://a/pub/x", &line], 10)
        else {
            panic!("a cursor of {} digits is no u64", sent.len());
        };
        assert_eq!(raw, format!("{}… (truncated)", &sent[..MAX_ERROR_BODY]));
    }

    /// Events whose Cursor does not advance would have the next Read ask for them again.
    #[test]
    fn events_whose_cursor_does_not_advance_past_the_requested_one_are_reported() {
        assert_eq!(
            closing_cursor(&["PUT pubky://a/pub/x", "cursor: 10"], 10),
            Err(not_advanced(None, 10, 10))
        );
        assert_eq!(
            closing_cursor(&["PUT pubky://a/pub/x", "cursor: 3"], 10),
            Err(not_advanced(None, 10, 3))
        );
    }

    /// A Batch with no Events that moves the Cursor, forward or back, would skip whatever lies
    /// between, or read it again.
    #[test]
    fn a_batch_without_events_that_moves_the_cursor_is_reported() {
        for got in [11, 9] {
            assert_eq!(
                closing_cursor(&[&format!("cursor: {got}")], 10),
                Err(ProtocolViolation::CursorMovedWithoutEvents {
                    requested: EventCursor::new(10),
                    got: EventCursor::new(got),
                }),
                "{got}"
            );
        }
    }
}
