#![cfg(feature = "postgres")]

use std::time::Duration;

use flare_im_server_runtime::infra::storage::command_idempotency::{
    CommandError, CommandKey, TABLE_DDL, run,
};
use sqlx::{
    PgConnection,
    postgres::{PgConnectOptions, PgPoolOptions},
};

fn key(request_key: &str) -> CommandKey<'_> {
    CommandKey {
        app_id: "app-a",
        actor_kind: "user",
        actor_id: "actor-a",
        operation: "write",
        request_key,
    }
}

async fn write_effect(connection: &mut PgConnection) -> Result<Vec<u8>, sqlx::Error> {
    sqlx::query("INSERT INTO effects DEFAULT VALUES")
        .execute(connection)
        .await?;
    Ok(vec![1, 2, 3])
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL server on FLARE_COMMAND_TEST_PG_SOCKET"]
async fn concurrent_replay_conflict_and_rollback_share_the_command_transaction() {
    let socket =
        std::env::var("FLARE_COMMAND_TEST_PG_SOCKET").expect("temporary test server socket");
    let user = std::env::var("USER").expect("local test user");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(
            PgConnectOptions::new()
                .socket(&socket)
                .username(&user)
                .database("flare_command_receipts_test"),
        )
        .await
        .unwrap();
    sqlx::raw_sql(TABLE_DDL).execute(&pool).await.unwrap();
    sqlx::query("CREATE TABLE effects (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();

    let ttl = Duration::from_secs(60);
    let (left, right) = tokio::join!(
        run(&pool, key("replay"), [1; 32], ttl, write_effect),
        run(&pool, key("replay"), [1; 32], ttl, write_effect),
    );
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left.replayed, right.replayed);
    assert_eq!(left.payload, right.payload);
    assert!(matches!(
        run(&pool, key("replay"), [2; 32], ttl, write_effect).await,
        Err(CommandError::Conflict)
    ));

    let failed = run(
        &pool,
        key("rollback"),
        [1; 32],
        ttl,
        async |connection: &mut PgConnection| {
            write_effect(connection).await.unwrap();
            Err::<Vec<u8>, _>("command failed")
        },
    )
    .await;
    assert!(matches!(failed, Err(CommandError::Command(_))));
    let completed = run(&pool, key("rollback"), [2; 32], ttl, write_effect)
        .await
        .unwrap();
    assert!(!completed.replayed);
    let effects = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(effects, 2);
}
