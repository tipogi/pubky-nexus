//! The Feed event: an Event read from a Homeserver's Events feed (`/events/`), as a Feed
//! consumer ([`Watcher::feed`](crate::Watcher::feed)) hands it to its Handler.

use std::convert::Infallible;

use crate::client::EventType;
use crate::run::{EventLineOutcome, FromEventLine};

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

    /// The URI the Event names its Resource by: the text the Homeserver sent, on an Event
    /// parsed from an Event line; the URI [`Self::new`] was given, on one built with it.
    ///
    /// It is unchecked either way. The parser of an Event line rejects only a blank URI: it
    /// checks neither the `pubky://` scheme nor the User pubkey the URI names. Parse it
    /// before use, as a [`pubky::PubkyResource`]: that is what
    /// [`ResourceReader::read_resource`](crate::ResourceReader::read_resource) takes to read
    /// a `PUT`'s Resource.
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

#[cfg(test)]
mod tests {
    use super::FeedEvent;
    use crate::run::{EventLineOutcome, FromEventLine};
    use crate::EventType;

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

    /// `new` checks nothing: a blank URI and one that is no `pubky://` URI come back as
    /// given.
    #[test]
    fn a_built_feed_event_keeps_a_blank_or_non_pubky_uri_unchanged() {
        for uri in [" ", "", "http://10.0.0.1/x"] {
            assert_eq!(FeedEvent::new(EventType::Put, uri).uri(), uri, "{uri:?}");
        }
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

    /// The parser checks neither the scheme nor the user of a URI: an Event line whose URI is
    /// no `pubky://` URI is an Event, with the text the Homeserver sent.
    #[test]
    fn a_uri_that_is_no_pubky_uri_parses_unchanged() {
        assert_eq!(
            parsed("PUT http://10.0.0.1/x"),
            FeedEvent::new(EventType::Put, "http://10.0.0.1/x")
        );
        assert_eq!(parsed("DEL x").uri(), "x");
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
}
