use std::collections::HashMap;

use pubky::{EventCursor, PublicKey};
use tokio::sync::Mutex;

/// The users each homeserver's last run left unfinished, so the next run starts with them and
/// every user is reached, however long a full pass over the homeserver takes and however
/// many users a run has in progress at once.
///
/// Kept in memory only: after a restart, each homeserver starts again from its first user.
#[derive(Default)]
pub struct UserResumePoints {
    /// The users each homeserver's last run did not finish, by HS ID, in the order its next
    /// run takes them.
    inner: Mutex<HashMap<String, Vec<String>>>,
}

impl UserResumePoints {
    /// Orders `users` for a run: first the users the homeserver's last run left unfinished,
    /// in the order it recorded them, then the others by key. A user left unfinished who is
    /// no longer among `users` is passed over.
    pub async fn order(&self, hs_id: &str, users: &mut [(PublicKey, EventCursor)]) {
        let inner = self.inner.lock().await;
        let unfinished = inner.get(hs_id).map(Vec::as_slice).unwrap_or_default();

        order_unfinished_first(unfinished, users, |(user_pk, _)| user_pk);
    }

    /// Records the users the homeserver's run did not finish, in the order its next run
    /// takes them: the run puts the users it never read before the ones it cut short, so
    /// no user it cut short keeps the others waiting. None means the run finished every
    /// user, and the next one starts from the first.
    pub async fn record_unfinished(&self, hs_id: &str, unfinished: Vec<String>) {
        let mut inner = self.inner.lock().await;
        if unfinished.is_empty() {
            inner.remove(hs_id);
        } else {
            inner.insert(hs_id.to_string(), unfinished);
        }
    }
}

/// Orders `keys` for a run: first the ones named in `unfinished`, in its order, then the
/// others by key. An entry of `unfinished` that is no longer among `keys` is passed over.
pub(crate) fn order_unfinished_first<T>(
    unfinished: &[String],
    keys: &mut [T],
    pk_of: impl Fn(&T) -> &PublicKey,
) {
    let position_of: HashMap<&str, usize> = unfinished
        .iter()
        .enumerate()
        .map(|(position, user_id)| (user_id.as_str(), position))
        .collect();

    keys.sort_by_cached_key(|key| {
        let user_id = pk_of(key).z32();
        let position = position_of
            .get(user_id.as_str())
            .copied()
            .unwrap_or(usize::MAX);
        (position, user_id)
    });
}

#[cfg(test)]
mod tests {
    use nexus_common::utils::test_utils::random_pk;

    use super::*;

    fn sorted_users(count: usize) -> Vec<(PublicKey, EventCursor)> {
        let mut users: Vec<_> = (0..count)
            .map(|_| (random_pk(), EventCursor::new(0)))
            .collect();
        users.sort_by_cached_key(|(user_pk, _)| user_pk.z32());
        users
    }

    fn keys(users: &[(PublicKey, EventCursor)]) -> Vec<String> {
        users.iter().map(|(user_pk, _)| user_pk.z32()).collect()
    }

    #[tokio::test]
    async fn starts_from_the_first_user_without_unfinished_users() {
        let sorted = sorted_users(3);
        let mut users = sorted.clone();
        users.reverse();

        UserResumePoints::default().order("hs", &mut users).await;

        assert_eq!(keys(&users), keys(&sorted));
    }

    #[tokio::test]
    async fn starts_with_the_unfinished_users_in_the_order_they_were_left() {
        let sorted = keys(&sorted_users(4));
        let points = UserResumePoints::default();
        points
            .record_unfinished("hs", vec![sorted[3].clone(), sorted[1].clone()])
            .await;

        let mut users = sorted_users_of(&sorted);
        points.order("hs", &mut users).await;

        let expected = [&sorted[3], &sorted[1], &sorted[0], &sorted[2]];
        assert_eq!(keys(&users).iter().collect::<Vec<_>>(), expected);
    }

    #[tokio::test]
    async fn passes_over_an_unfinished_user_who_left() {
        let sorted = keys(&sorted_users(3));
        let points = UserResumePoints::default();
        points
            .record_unfinished("hs", vec![sorted[1].clone(), sorted[2].clone()])
            .await;

        let mut users = sorted_users_of(&[sorted[0].clone(), sorted[2].clone()]);
        points.order("hs", &mut users).await;

        assert_eq!(
            keys(&users).iter().collect::<Vec<_>>(),
            [&sorted[2], &sorted[0]]
        );
    }

    #[tokio::test]
    async fn a_run_that_finishes_every_user_starts_the_next_from_the_first_user() {
        let sorted = keys(&sorted_users(3));
        let points = UserResumePoints::default();
        points
            .record_unfinished("hs", vec![sorted[1].clone()])
            .await;
        points.record_unfinished("hs", Vec::new()).await;

        let mut users = sorted_users_of(&sorted);
        points.order("hs", &mut users).await;

        assert_eq!(keys(&users), sorted);
    }

    /// The users with the given keys, in the order given.
    fn sorted_users_of(user_ids: &[String]) -> Vec<(PublicKey, EventCursor)> {
        user_ids
            .iter()
            .map(|user_id| (user_id.parse().unwrap(), EventCursor::new(0)))
            .collect()
    }
}
