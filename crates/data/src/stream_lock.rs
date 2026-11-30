//! Sync token snapshots: take every stream's advisory lock in a fixed order and
//! read `occur_sn_seq`, in a single statement and round trip.

use diesel::sql_types::{Array, BigInt, Integer, Nullable, Text};
use horme::RunQueryDsl;

use crate::DataResult;
use crate::core::Seqnum;

/// One transaction-scoped advisory lock taken by [`locked_stream_sn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamLock {
    Shared(i64),
    Exclusive(i64),
    /// `pg_advisory_xact_lock_shared(int, int)`, a separate key space.
    SharedPair(i32, i32),
    /// `pg_advisory_xact_lock(hashtextextended(scope, namespace))`.
    ExclusiveHashed {
        scope: String,
        namespace: i64,
    },
}

/// Take `locks` in order, then read the last allocated `occur_sn_seq` value
/// while still holding them.
///
/// This runs as one autocommit statement (`palpo_locked_stream_sn`), so the
/// locks are held for a single round trip. A BEGIN, one statement per lock, the
/// read and COMMIT used to cost about a dozen round trips with exclusive
/// snapshot locks held for most of them, which stalled every stream writer
/// queued behind them.
pub async fn locked_stream_sn(locks: &[StreamLock]) -> DataResult<Seqnum> {
    let mut modes = Vec::with_capacity(locks.len());
    let mut keys = Vec::with_capacity(locks.len());
    let mut seconds: Vec<Option<i32>> = Vec::with_capacity(locks.len());
    let mut scopes: Vec<Option<String>> = Vec::with_capacity(locks.len());
    for lock in locks {
        let (mode, key, second, scope) = match lock {
            StreamLock::Shared(key) => ("s", *key, None, None),
            StreamLock::Exclusive(key) => ("x", *key, None, None),
            StreamLock::SharedPair(first, second) => ("s", i64::from(*first), Some(*second), None),
            StreamLock::ExclusiveHashed { scope, namespace } => {
                ("x", *namespace, None, Some(scope.clone()))
            }
        };
        modes.push(mode.to_owned());
        keys.push(key);
        seconds.push(second);
        scopes.push(scope);
    }

    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = BigInt)]
        sn: i64,
    }
    let row = diesel::sql_query("SELECT palpo_locked_stream_sn($1, $2, $3, $4) AS sn")
        .bind::<Array<Text>, _>(modes)
        .bind::<Array<BigInt>, _>(keys)
        .bind::<Array<Nullable<Integer>>, _>(seconds)
        .bind::<Array<Nullable<Text>>, _>(scopes)
        .get_result::<Row>(&mut crate::db())
        .await?;
    Ok(row.sn)
}
