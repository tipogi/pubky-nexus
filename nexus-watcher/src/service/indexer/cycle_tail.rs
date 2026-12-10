use tokio::sync::watch;
use tokio::time::{sleep_until, Instant};

use crate::service::constants::UNANSWERED_REQUEST_FLOOR;

/// The end of a cycle of the key pool: tells a key waiting for its `/events-stream` answer
/// when it is the only kind of work left, so that it gives the request up.
///
/// A cycle waits for every pass before the next one starts. Without this, one request that
/// gets no answer holds every key of every homeserver until the HTTP client gives up
/// (`pubky_http_request_timeout_secs`, 300 s by default), and its timeout then marks a
/// homeserver down whose other keys answered.
///
/// A pass counts itself in with [`Self::start_pass`], and counts itself as waiting for its
/// answer with [`Self::awaiting_answer`]; each returns a guard that counts it out when
/// dropped, on a panic too.
pub(super) struct CycleTail {
    counts: watch::Sender<Counts>,
}

#[derive(Debug, Clone, Copy)]
struct Counts {
    /// Keys of the plan whose pass has not started
    unstarted: usize,
    /// Passes started and not ended
    in_progress: usize,
    /// Passes waiting for a place among the homeserver's requests or for the answer
    awaiting_answer: usize,
}

impl Counts {
    /// No key is left to start and every pass in progress waits for its answer: nothing
    /// else would end the cycle
    fn only_answers_awaited(&self) -> bool {
        self.unstarted == 0 && self.in_progress == self.awaiting_answer
    }
}

impl CycleTail {
    /// The tail of a cycle whose plan holds `keys` keys.
    pub(super) fn new(keys: usize) -> Self {
        let counts = Counts {
            unstarted: keys,
            in_progress: 0,
            awaiting_answer: 0,
        };
        Self {
            counts: watch::channel(counts).0,
        }
    }

    /// Counts a key's pass as started, until the guard is dropped.
    pub(super) fn start_pass(&self) -> PassInProgress<'_> {
        self.counts.send_modify(|counts| {
            counts.unstarted = counts.unstarted.saturating_sub(1);
            counts.in_progress += 1;
        });
        PassInProgress(self)
    }

    /// Counts a pass as waiting for its events answer, until the guard is dropped.
    pub(super) fn awaiting_answer(&self) -> AwaitingAnswer<'_> {
        self.counts
            .send_modify(|counts| counts.awaiting_answer += 1);
        AwaitingAnswer(self)
    }

    /// Resolves once every pass in progress waits for its answer, no key is left to start,
    /// and `since`, when the caller started to wait, is [`UNANSWERED_REQUEST_FLOOR`] ago.
    ///
    /// The floor keeps a homeserver that is slow, not hung, from losing its requests in
    /// every cycle: its keys, left unread, come first in the next one and wait at least
    /// this long there.
    pub(super) async fn only_answers_awaited(&self, since: Instant) {
        let mut counts = self.counts.subscribe();
        loop {
            // The sender is `self.counts`, so the channel is open while this waits
            let _ = counts.wait_for(Counts::only_answers_awaited).await;
            sleep_until(since + UNANSWERED_REQUEST_FLOOR).await;
            // An answer may have come meanwhile, and its pass is handling events
            if counts.borrow_and_update().only_answers_awaited() {
                return;
            }
        }
    }
}

/// A started pass, counted out of the cycle's tail when dropped.
pub(super) struct PassInProgress<'a>(&'a CycleTail);

impl Drop for PassInProgress<'_> {
    fn drop(&mut self) {
        self.0.counts.send_modify(|counts| counts.in_progress -= 1);
    }
}

/// A pass waiting for its answer, counted out when dropped.
pub(super) struct AwaitingAnswer<'a>(&'a CycleTail);

impl Drop for AwaitingAnswer<'_> {
    fn drop(&mut self) {
        self.0
            .counts
            .send_modify(|counts| counts.awaiting_answer -= 1);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// Whether `tail` lets a pass that started to wait at `since` give up its request now.
    async fn gives_up(tail: &CycleTail, since: Instant) -> bool {
        tokio::time::timeout(Duration::ZERO, tail.only_answers_awaited(since))
            .await
            .is_ok()
    }

    /// A request is given up only once the other passes have ended, no key is left to
    /// start, and the request is older than the floor.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_request_is_given_up_only_at_the_tail() {
        let tail = CycleTail::new(3);
        let since = Instant::now();

        let hung = tail.start_pass();
        let hung_waits = tail.awaiting_answer();
        let other = tail.start_pass();
        tokio::time::advance(UNANSWERED_REQUEST_FLOOR).await;
        assert!(!gives_up(&tail, since).await, "a key is left to start");

        let last = tail.start_pass();
        assert!(!gives_up(&tail, since).await, "two passes handle events");
        drop((other, last));
        assert!(gives_up(&tail, since).await);

        let young = Instant::now();
        assert!(
            !gives_up(&tail, young).await,
            "a request younger than the floor is kept"
        );
        drop((hung_waits, hung));
    }

    /// A pass whose answer came while the floor ran handles its events: the others keep
    /// waiting until it ends.
    #[tokio::test(start_paused = true)]
    async fn an_answer_during_the_floor_keeps_the_others_waiting() {
        let tail = CycleTail::new(2);
        let since = Instant::now();
        let _hung = tail.start_pass();
        let _hung_waits = tail.awaiting_answer();
        let answered = tail.start_pass();
        let answered_waits = tail.awaiting_answer();

        let waiter = tail.only_answers_awaited(since);
        tokio::pin!(waiter);
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        drop(answered_waits);
        tokio::time::advance(UNANSWERED_REQUEST_FLOOR).await;
        assert!(futures::poll!(waiter.as_mut()).is_pending());

        drop(answered);
        assert!(futures::poll!(waiter.as_mut()).is_ready());
    }
}
