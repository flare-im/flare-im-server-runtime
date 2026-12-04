//! Transactional command receipts. The owning service installs the included
//! table template in its own schema and defines each operation's retention.

use std::time::Duration;

use sqlx::{PgConnection, PgPool};

pub const TABLE_DDL: &str = include_str!("../../sql/command_idempotency.sql");

pub struct CommandKey<'a> {
    pub app_id: &'a str,
    pub actor_kind: &'a str,
    pub actor_id: &'a str,
    pub operation: &'a str,
    pub request_key: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CommandOutcome {
    pub payload: Vec<u8>,
    pub replayed: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum CommandError<E> {
    #[error("invalid command receipt scope or retention")]
    InvalidKey,
    #[error("idempotency key already used for a different payload")]
    Conflict,
    #[error("incomplete command receipt")]
    IncompleteReceipt,
    #[error("command receipt storage failed")]
    Storage(#[from] sqlx::Error),
    #[error("command failed")]
    Command(E),
}

/// `fingerprint` is SHA-256 of the canonical effective command, including every
/// input that affects the write. `execute` performs only local DB work using this
/// connection; it writes the aggregate and outbox and returns the replay bytes.
pub async fn run<E>(
    pool: &PgPool,
    key: CommandKey<'_>,
    fingerprint: [u8; 32],
    retention: Duration,
    execute: impl for<'tx> AsyncFnOnce(&'tx mut PgConnection) -> Result<Vec<u8>, E>,
) -> Result<CommandOutcome, CommandError<E>> {
    let retention_ms = i64::try_from(retention.as_millis())
        .ok()
        .filter(|ttl| *ttl > 0)
        .ok_or(CommandError::InvalidKey)?;
    if !valid_key(&key) {
        return Err(CommandError::InvalidKey);
    }
    let mut tx = pool.begin().await?;
    // A concurrent request waits on this unique key. It observes either the
    // committed receipt or an empty slot after rollback.
    let claimed = bind_key(sqlx::query(
        "INSERT INTO command_idempotency (app_id, actor_kind, actor_id, operation, request_key, fingerprint, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'infinity')
         ON CONFLICT (app_id, actor_kind, actor_id, operation, request_key)
         DO UPDATE SET fingerprint = EXCLUDED.fingerprint, outcome = NULL, expires_at = EXCLUDED.expires_at
           WHERE command_idempotency.expires_at <= clock_timestamp()",
    ), &key).bind(fingerprint.as_slice()).execute(&mut *tx).await?.rows_affected() == 1;
    if !claimed {
        let row: (Vec<u8>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT fingerprint, outcome FROM command_idempotency
             WHERE app_id=$1 AND actor_kind=$2 AND actor_id=$3 AND operation=$4 AND request_key=$5",
        )
        .bind(key.app_id)
        .bind(key.actor_kind)
        .bind(key.actor_id)
        .bind(key.operation)
        .bind(key.request_key)
        .fetch_one(&mut *tx)
        .await?;
        if row.0 != fingerprint {
            return Err(CommandError::Conflict);
        }
        let payload = row.1.ok_or(CommandError::IncompleteReceipt)?;
        tx.commit().await?;
        return Ok(CommandOutcome {
            payload,
            replayed: true,
        });
    }
    let payload = execute(&mut tx).await.map_err(CommandError::Command)?;
    bind_key(
        sqlx::query(
            "UPDATE command_idempotency
         SET outcome=$6, expires_at=clock_timestamp() + ($7::bigint * INTERVAL '1 millisecond')
         WHERE app_id=$1 AND actor_kind=$2 AND actor_id=$3 AND operation=$4 AND request_key=$5",
        ),
        &key,
    )
    .bind(&payload)
    .bind(retention_ms)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(CommandOutcome {
        payload,
        replayed: false,
    })
}

/// Read a completed, live receipt before preparing the command's external inputs.
pub async fn replay<E>(
    pool: &PgPool,
    key: CommandKey<'_>,
    fingerprint: [u8; 32],
) -> Result<Option<Vec<u8>>, CommandError<E>> {
    if !valid_key(&key) {
        return Err(CommandError::InvalidKey);
    }
    let row = sqlx::query_as::<_, (Vec<u8>, Option<Vec<u8>>)>(
        "SELECT fingerprint, outcome FROM command_idempotency
         WHERE app_id=$1 AND actor_kind=$2 AND actor_id=$3 AND operation=$4 AND request_key=$5
           AND expires_at > clock_timestamp()",
    )
    .bind(key.app_id)
    .bind(key.actor_kind)
    .bind(key.actor_id)
    .bind(key.operation)
    .bind(key.request_key)
    .fetch_optional(pool)
    .await?;
    let Some((stored, outcome)) = row else {
        return Ok(None);
    };
    if stored != fingerprint {
        return Err(CommandError::Conflict);
    }
    outcome.map(Some).ok_or(CommandError::IncompleteReceipt)
}

fn valid_key(key: &CommandKey<'_>) -> bool {
    let key_fields = [
        key.app_id,
        key.actor_kind,
        key.actor_id,
        key.operation,
        key.request_key,
    ];
    if key_fields.iter().any(|field| {
        field.is_empty()
            || field.len() > 256
            || field.trim() != *field
            || field.chars().any(char::is_control)
    }) || key.app_id == "*"
        || key.request_key.len() > 128
    {
        return false;
    }
    true
}

fn bind_key<'a>(
    query: sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments>,
    key: &CommandKey<'a>,
) -> sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments> {
    query
        .bind(key.app_id)
        .bind(key.actor_kind)
        .bind(key.actor_id)
        .bind(key.operation)
        .bind(key.request_key)
}
