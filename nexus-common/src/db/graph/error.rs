use thiserror::Error;

use crate::types::DynError;

pub type GraphResult<T> = std::result::Result<T, GraphError>;

#[derive(Error, Debug)]
pub enum GraphError {
    #[error("Connection not initialized")]
    ConnectionNotInitialized,

    #[error("Query failed: {0}")]
    QueryFailed(#[from] neo4rs::Error),

    #[error("Query timeout")]
    QueryTimeout,

    #[error("Query build error: {0}")]
    QueryBuildError(String),

    #[error("Serialization failed: {0}")]
    SerializationFailed(#[source] DynError),

    #[error("Deserialization failed: {0}")]
    DeserializationFailed(#[source] DynError),

    /// A keyset scan could not advance, so it would skip or refetch rows forever.
    #[error("{context}: keyset scan cannot advance ({detail})")]
    KeysetScanStalled { context: String, detail: String },

    #[error("Generic: {0}")]
    Generic(String),
}

/// Neo4j rejected a write that breaks a schema constraint. Retrying the batch can
/// never fix it, so it is a problem with that one event, not with the database.
const CONSTRAINT_VIOLATION_CODE: &str = "Neo.ClientError.Schema.ConstraintValidationFailed";

/// Neo4j ended this write to break a lock cycle with another one. The database is fine and
/// the write can be sent again, so it is a transient problem of that one event.
const DEADLOCK_CODE: &str = "Neo.TransientError.Transaction.DeadlockDetected";

impl GraphError {
    pub fn should_not_retry_now(&self) -> bool {
        match self {
            GraphError::ConnectionNotInitialized => true,
            GraphError::QueryFailed(e) => {
                !has_failure_code(e, CONSTRAINT_VIOLATION_CODE)
                    && !has_failure_code(e, DEADLOCK_CODE)
            }
            _ => false,
        }
    }
}

/// Whether `error` is a server FAILURE with this Neo4j status code.
fn has_failure_code(error: &neo4rs::Error, code: &str) -> bool {
    match error {
        // `Graph::run` reports the server FAILURE as a typed error.
        neo4rs::Error::Neo4j(e) => e.code() == code,
        // `Graph::execute` sends only RUN; the write fails on PULL, and neo4rs 0.8 reports
        // that FAILURE as `UnexpectedMessage` holding its Debug output. The `code` key is
        // matched with its value: the code alone may also stand in the failure's message.
        neo4rs::Error::UnexpectedMessage(msg) => msg.contains(&failure_code_entry(code)),
        _ => false,
    }
}

/// The `code` entry of a FAILURE's metadata, as neo4rs 0.8 prints it with `Debug`. A string
/// value is printed escaped, so this text cannot stand inside another entry's value.
fn failure_code_entry(code: &str) -> String {
    format!(r#"BoltString {{ value: "code" }}: String(BoltString {{ value: "{code}" }})"#)
}

impl From<neo4rs::DeError> for GraphError {
    fn from(e: neo4rs::DeError) -> Self {
        GraphError::DeserializationFailed(Box::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::test_utils::graph_pull_failure as pull_failure;

    #[test]
    fn constraint_violation_and_deadlock_on_pull_do_not_stop_the_batch() {
        assert!(
            !pull_failure("Neo.ClientError.Schema.ConstraintValidationFailed")
                .should_not_retry_now()
        );
        assert!(
            !pull_failure("Neo.TransientError.Transaction.DeadlockDetected").should_not_retry_now()
        );
        assert!(pull_failure("Neo.ClientError.Statement.SyntaxError").should_not_retry_now());
    }

    /// A failure of another code that names the deadlock code in its message keeps its own
    /// class.
    #[test]
    fn a_code_in_the_message_of_another_failure_does_not_change_its_class() {
        let message = format!("Invalid input '{DEADLOCK_CODE}': expected a clause");
        let syntax_error = GraphError::QueryFailed(neo4rs::Error::UnexpectedMessage(format!(
            "unexpected response for PULL: Ok(Failure(Failure {{ metadata: BoltMap {{ value: {{{}, \
             BoltString {{ value: \"message\" }}: String(BoltString {{ value: {message:?} }})}} }} }}))",
            failure_code_entry("Neo.ClientError.Statement.SyntaxError"),
        )));

        assert!(syntax_error.should_not_retry_now(), "{syntax_error}");
    }

    #[test]
    fn connection_level_query_failures_still_stop_the_batch() {
        assert!(GraphError::QueryFailed(neo4rs::Error::ConnectionError).should_not_retry_now());
        assert!(GraphError::ConnectionNotInitialized.should_not_retry_now());
        assert!(!GraphError::QueryTimeout.should_not_retry_now());
    }
}

/// Real constraint violations, through both ways Nexus sends a write, and a real deadlock.
#[cfg(test)]
mod db_tests {
    use super::GraphError;
    use crate::db::{exec_single_row, fetch_row_from_graph, graph::Query};
    use crate::types::DynError;
    use crate::{StackConfig, StackManager};

    /// Two nodes under the global `uniqueTakedownUri` constraint.
    fn duplicate_takedown(uri: &str) -> Query {
        Query::new(
            "test_duplicate_takedown",
            "CREATE (:Takedown {uri: $uri}) CREATE (:Takedown {uri: $uri}) RETURN true AS flag",
        )
        .param("uri", uri)
    }

    #[tokio_shared_rt::test(shared)]
    async fn constraint_violation_is_per_event_on_execute_and_run() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let uri = format!(
            "pubky://{}/pub/pubky.app/posts/0034FJVRPG4V0",
            pubky::Keypair::random().public_key().to_z32()
        );

        let on_execute = fetch_row_from_graph(duplicate_takedown(&uri))
            .await
            .expect_err("the constraint rejects the write");
        assert!(!on_execute.should_not_retry_now(), "{on_execute}");

        let on_run = exec_single_row(duplicate_takedown(&uri))
            .await
            .expect_err("the constraint rejects the write");
        assert!(!on_run.should_not_retry_now(), "{on_run}");

        Ok(())
    }

    /// Posts may share an id across authors, but never a `uri` (one author, one id).
    #[tokio_shared_rt::test(shared)]
    async fn post_uri_is_unique() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let post_id = "0034FJVRPG4V0";
        let uri = |author: &str| format!("pubky://{author}/pub/pubky.app/posts/{post_id}");
        let a = pubky::Keypair::random().public_key().to_z32();
        let b = pubky::Keypair::random().public_key().to_z32();
        let two_posts = |uri_a: String, uri_b: String| {
            Query::new(
                "test_two_posts",
                "CREATE (:Post {id: $id, uri: $uri_a}) CREATE (:Post {id: $id, uri: $uri_b})",
            )
            .param("id", post_id)
            .param("uri_a", uri_a)
            .param("uri_b", uri_b)
        };
        let cleanup = Query::new(
            "test_two_posts_cleanup",
            "MATCH (p:Post) WHERE p.uri IN $uris DETACH DELETE p",
        )
        .param("uris", vec![uri(&a), uri(&b)]);

        exec_single_row(two_posts(uri(&a), uri(&b))).await?;
        exec_single_row(cleanup).await?;

        let err = exec_single_row(two_posts(uri(&a), uri(&a)))
            .await
            .expect_err("uniquePostUri rejects the second post");
        assert!(!err.should_not_retry_now(), "{err}");

        Ok(())
    }

    /// Two transactions each hold one node and ask for the other's, so Neo4j ends one of
    /// them: the deadlock in the typed shape, which only the database can build.
    #[tokio_shared_rt::test(shared)]
    async fn deadlock_is_per_event_in_the_typed_shape() -> Result<(), DynError> {
        // Nexus's graph wrapper has no explicit transactions; neo4rs opens them here.
        let config = StackConfig::default().db.neo4j;
        let graph = neo4rs::Graph::new(&config.uri, &config.user, &config.password).await?;
        let [first, second] = [(); 2].map(|_| pubky::Keypair::random().public_key().to_z32());
        let ids = vec![first.clone(), second.clone()];
        graph
            .run(
                neo4rs::query("UNWIND $ids AS id CREATE (:DeadlockTest {id: id})")
                    .param("ids", ids.clone()),
            )
            .await?;
        let lock = |id: &str| {
            neo4rs::query("MATCH (n:DeadlockTest {id: $id}) SET n.locked = true").param("id", id)
        };

        let mut a = graph.start_txn().await?;
        let mut b = graph.start_txn().await?;
        a.run(lock(&first)).await?;
        b.run(lock(&second)).await?;
        let (a_result, b_result) = futures::join!(a.run(lock(&second)), b.run(lock(&first)));
        // Neo4j rolled back the transaction it ended; the other one still holds both nodes.
        let deadlock = match (a_result, b_result) {
            (Ok(()), Err(e)) => a.rollback().await.map(|()| e)?,
            (Err(e), Ok(())) => b.rollback().await.map(|()| e)?,
            both => panic!("expected Neo4j to end exactly one transaction, got {both:?}"),
        };
        graph
            .run(
                neo4rs::query("MATCH (n:DeadlockTest) WHERE n.id IN $ids DELETE n")
                    .param("ids", ids),
            )
            .await?;

        assert!(
            matches!(
                &deadlock,
                neo4rs::Error::Neo4j(e)
                    if e.code() == "Neo.TransientError.Transaction.DeadlockDetected"
            ),
            "{deadlock:?}"
        );
        assert!(!GraphError::QueryFailed(deadlock).should_not_retry_now());

        Ok(())
    }
}
