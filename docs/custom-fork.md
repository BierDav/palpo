# Custom fork

`BierDav/palpo` builds the `patched` branch for `quickme.at`. The fork follows
upstream `main`, rather than the latest stable tag. Its patches are listed in
`.fork-kit.toml`. Custom image tags use the newest upstream release tag in the
merged history (`<version>-custom.<n>`), which `custom-release.yml` reads from
git.

## Keeping up with upstream

Since 2026-11-24, [fork-kit](https://github.com/BierDav/fork-kit)
replaces the scheduled sync script; BierDav/fork-kit's central `sync-forks.yml` runs it. Every
two hours it merges upstream `main` into `fork-kit/sync` and keeps one pull
request into `patched` open for it.

- **Clean merge, required checks green, no upstream `.github/` changes:** the
  PR merges itself. The push to `patched` releases, and Renovate deploys the
  tested digest as before. The required checks are:
  - `Rustfmt and Clippy`;
  - `Cargo check stable - x86_64-unknown-linux-gnu`, which includes the fork's
    database regressions;
  - `Complement`;
  - `Build & test (amd64)` and `Build & test (arm64)`, which run
    `tests/custom_idle_sync.py`.
  - `fork-kit/hold`, which fails while a PR has the `fork-kit:hold` label.
- **Conflicts:** the PR is labelled `fork-kit:conflict` and names the patches
  involved. Resolve them on `fork-kit/sync` as described under "Future
  conflicts" in the platform's `docs/palpo-upstream-sync.md`, then merge the PR.
- **Upstream changed `.github/`:** nothing is pushed until someone has reviewed
  the change and run `sync-forks.yml` in BierDav/fork-kit with this repository and
  `allow-workflow-changes`.
- **Holding a PR:** add the label `fork-kit:hold` to any PR into `patched`.
  The required check `fork-kit/hold` then fails and auto-merge goes off, so the
  PR cannot merge until the label is removed; the next fork-kit run turns
  auto-merge back on for a sync PR. It holds that PR only, not releases.

Both `quality-control.yml` and `complement.yml` run for agent guides and
the fork ledger as well as Rust, Cargo and test changes. If a sync PR
misses a required workflow's path filters, it waits until a matching
upstream change arrives.

On 2026-11-16 the fork moved to upstream
`a7b0f48bf8d2ec140dd408266b9657df9f13525c`.

- Removed the custom fix for [#649](https://github.com/palpo-im/palpo/issues/649).
  Upstream [#665](https://github.com/palpo-im/palpo/pull/665) now supplies the
  idle key counts and storage-error handling, with its own database regression.
- Dropped the old custom E2EE state-diff optimization because upstream replaced
  that implementation with publication-based device tracking.
- Retained incremental active-room filtering, prompt local sync wakeups,
  independent to-device acknowledgements, and invite-to-join state delivery.
- Fixed room tags at `/user/{user_id}/rooms/{room_id}/tags`, with flat tag
  information in PUT bodies and authorization of the path user.
- Fixed read-count updates to use the receipt's stream position, rather than
  the position of the old message it reads. Sliding sync delivers the new
  counts even when receipts are disabled and there are no timeline changes.

Upstream is merged into the complete fork history without rewriting it.
Custom release notes start at the merged upstream revision, so upstream history
is not listed as custom patches.

The isolated HTTP regressions for room preferences and invite delivery are
registered in default/all-feature database CI. The custom Docker fixture also
checks standard tag bodies, account-data echoes and cleared unread counters on
both release architectures.


On 2026-11-17 the fork merged upstream `3e036e82` after scheduled patch replay
conflicted with upstream's replacement for the incremental active-room filter
(#696). The old custom filter was removed in favor of upstream's batched
publication/activity checks. Receipt notification cursors now use upstream's
transactional projection; custom initial/full-state unread counts, room tags,
invite-to-join state and prompt verification delivery remain in place.

Also on 2026-11-17, classic incremental sync stopped reloading every joined
room when the filter sets `unread_thread_notifications` (Element Web's stored
filter does). Upstream disabled the unchanged-room skip for that filter, so a
567-room account spent 6–13 seconds per pass and saw new messages 8–20 seconds
late. Every push-summary write now advances the per-room notification cursor
(`event_receipts_notification_cursors`) under the receipt stream fence. That
includes push actions evaluated after an event's publication and summary
rebuilds; receipts already did so. The existing batched cursor check therefore
proves that main and per-thread counts are unchanged, and the long-poll watcher
wakes on count-only changes. Publication-frame capture now probes each room's
newest publication through `(room_id, live_published_sn DESC)` and falls back to
the full scan only if that row is not accepted. Production data gave the same
567 rows in about 9 ms instead of about 220 ms.

Both release architectures must pass the existing HTTP Docker fixture before
publishing an image; the same fixture runs on every pull request into
`patched`.

Device-list tracking (`device_lists::changes`, shared by classic sync, sliding
sync and `/keys/changes`) no longer walks every room the user was ever in. It
used to look up each room's publication frame separately at both window
endpoints and re-decode each frame's membership on every pass. For a 569-room
account that was more than 2,000 sequential queries and 1.5–4.5 s per sync
pass. Now one LATERAL statement locates every candidate room's frame at both
endpoints through `event_points_room_live_publication`. On production data it
returns the same 569 rows in about 10 ms. Decoded frame membership, which is
immutable, is kept in a process-wide cache bounded by frames and member
pointers. Failed decodes are never cached, so missing member events still fail
closed. When no candidate room published new state in the window, the
membership comparison is skipped and only the existing key-change query runs.
A repeated or key-only window therefore costs two statements, whatever the
room count.

The default Sliding Sync build now sends new list positions and room data
when a client expands its room list during an idle poll. A count-only reply
used to tell Element X to advance without receiving those rooms. The server
can still send a count-only reply for an unchanged, acknowledged window.
The custom release fixture tests the growing window over HTTP without
advancing the event cursor. Room ordering uses one indexed event lookup per
candidate room to keep the idle comparison cheap.

On 2026-11-23 the fork merged upstream `50511ee0` (sliding-sync membership,
invitation and lazy-member changes #701–#706). The one conflict was the idle-room
skip in `sync_v5::process_rooms`: upstream's version is kept, together with the
custom read-count check that still sends a room whose unread counts changed
without new events. All `database_` tests of the server crate and the sliding
sync `review_` tests pass on the merge.

On 2026-11-25 every homeserver-to-appservice request started carrying the
`Authorization: Bearer <hs_token>` header that appservice API v1.4 requires.
Upstream sent it only on the ping (#720) and the third-party lookups; event
transactions and user and alias queries carried the token only as the
`access_token` query parameter, which mautrix bridges reject with 401.
`appservice::send_request` now attaches both the header and the legacy query
parameter, so no call site can omit either.

The room-alias query to appservices went through the same function only in
part. `get_alias_response` posted to the appservice with no credentials at all,
and the shared query sent `POST {url}/_matrix/app/v1/rooms/#alias`, whose `#`
started a URL fragment, and treated the spec's `{}` reply as a failure. Both
callers now use `resolve_appservice_alias`, which sends `GET` with the alias
percent-encoded in the path through `appservice::send_request` and accepts
the alias on HTTP 200.

On 2026-11-30 the production database primary was briefly on another provider,
about 45 ms from Palpo. Message sends took about 12 s and receipts about 2 s,
although PostgreSQL itself spent little time executing queries. Palpo issues
its statements one at a time, so every round trip counted.

Every sync pass captured its token in BEGIN, one statement per stream lock, the
`occur_sn_seq` read and COMMIT: about a dozen round trips, with the exclusive
key-change, inbox, account-data and receipt snapshot locks held for most of
them. Writers queued behind those locks. The three capture functions now call
`palpo_locked_stream_sn` (migration `2026-11-30-000000`) as one autocommit
statement. It takes the same locks in the same order and reads the sequence
before its implicit transaction commits, so the locks are held for one round
trip.

The pool keeps diesel-async's `RecyclingMethod::Verified`, although its
`SELECT 1` on every checkout was about 40% of production statements. `Fast`
recycling was tried: a backend that PostgreSQL has just terminated still looks
open until the connection task has polled the closed socket, so the next query
could get it and fail. `observability_tests` reproduces this, and no check
short of a round trip makes it deterministic.

On 2026-12-10 the media fence stopped spanning object-storage I/O. Thumbnail
cache checks, thumbnail publication and reserved uploads took a coordination
connection, opened a transaction with `pg_advisory_xact_lock` and kept it open
across S3 reads and writes. When SeaweedFS stalled, those sessions sat idle in
transaction for minutes. Other requests for the same media blocked in the lock
statement until the 30 s `db.statement_timeout` (Palpo's default, applied by the
pool to every connection) cancelled it, so Element X saw broken thumbnails and
bridge uploads failed with HTTP 500 after about 30 s. Each waiter also pinned a
coordination connection that room-event publication needs.

The fence (`media/coordination.rs`) now covers only short database sections:

- Deletion writes a marker to `media_deletions` (migration
  `2026-12-10-000001`), deletes the objects without the fence, then removes the
  thumbnail rows, metadata and marker in one fenced transaction. A failed storage
  pass leaves the marker and metadata for the retry.
- Thumbnail publication writes its object under a fresh ID, then inserts the row
  in a fenced transaction that refuses while a deletion is pending or, for local
  media, once the original's metadata is gone. A refused or losing publisher
  removes its own object. Serving a cached thumbnail takes no fence at all.
- Reserved uploads claim the reservation (`publishing_token`, a 30 minute
  lease), write the object without a transaction (at most 10 minutes), and
  publish the metadata only while the claim is held. A concurrent retry waits for
  the claim instead of a database lock.
- Waiters queue on an in-process mutex per media; the database lock is taken
  with `pg_try_advisory_xact_lock` and retried between short transactions, so
  waiting neither hits the statement timeout nor pins a connection.

Concurrent requests for the same thumbnail in one process share one read and
rendering, and the response no longer waits for the thumbnail to be cached.
The `database_` regressions cover a publication landing after the deletion's
storage pass, a failed deletion, waiting past the statement timeout, cache hits
during a held fence, and a stalled upload write holding no lock.

On 2026-12-14 the fork dropped two patches that upstream now covers. The
`appservice-authorization` patch is replaced by upstream
[#747](https://github.com/palpo-im/palpo/pull/747), which sends the
`Authorization: Bearer` header with the legacy query token on every appservice
request and queries room aliases with `GET` and a percent-encoded path. The
`device-lists-batching` implementation is replaced by upstream
[#748](https://github.com/palpo-im/palpo/pull/748), which batches the
publication-frame lookups and caches decoded frames. The fork's version saved
one statement per window (two instead of three), which does not justify the
conflicts. Its regression test stays and now checks upstream's code, allowing
three statements for a repeated or key-only window. The two paragraphs above
about device-list tracking and appservice authorization describe the removed
fork code.

## Upstream v0.7.0 sync

The fork merged upstream main at `693cd50a`. Upstream now supplies room
tags (#817), to-device acknowledgements (#818), sliding room-list growth
(#819), Classic Sync invite state (#820), Classic Sync notification cursors
and quiet-room filtering (#821), stream snapshots (#825), pool verification
(#827 and #830), and batched Sliding Sync work and scoped wakeups (#829
and #833). Those implementations replace the corresponding fork code above.
The fork still batches current membership reads across selected rooms so
opening a subscription does not add one database round trip per idle room.

The remaining behavior changes are tracked upstream in
[#836](https://github.com/palpo-im/palpo/issues/836) (S3 signing),
[#837](https://github.com/palpo-im/palpo/issues/837) (Sliding Sync unread counts),
[#838](https://github.com/palpo-im/palpo/issues/838) (missing join history),
[#839](https://github.com/palpo-im/palpo/issues/839) (media coordination),
[#840](https://github.com/palpo-im/palpo/issues/840) (URL-less appservices), and
[#841](https://github.com/palpo-im/palpo/issues/841) (deferred replication waits).

## 2026-12-23 sync

The fork merged upstream main at `18d8e9ed` (#843 to #859). In
`room/timeline.rs`, upstream's `AppserviceRoom` snapshot (#845) replaces the
per-appservice lookups; appservices without a callback URL are still skipped
before any of them. `Cargo.lock` is upstream's plus the crates that OpenDAL's
`reqsign-rustcrypto` signer needs.

Removed because they no longer do anything:

- `stream-lock-rolling-upgrade`: the fork's own `palpo_locked_stream_sn`
  migration (`2026-11-30-000000`) and the version of upstream's
  `2026-12-15-000000` migration that also accepted the old lock modes. They
  served fork builds older than 0.7.0-custom.1 during that upgrade. Production
  ran both migrations on 2026-12-19 and keeps its function, which accepts
  upstream's lock modes too. Upstream's migration replaces the fork's older
  function, so a database restored from before the upgrade still migrates.
- `state-lookup-caches`: it held only a test. Upstream's
  `database_state_lookups_reuse_immutable_ids` covers the same caches.
- The Complement patch for `TestSyncOmitsStateChangeOnFilteredEvents`. Upstream
  now sends the state before the timeline (#843) and passes the original test.
- The fork's edits to upstream's own tests for room tags, invite-to-join state,
  the sync protocol contract and federated device versions.

Production can roll back to 0.7.0-custom.1 by restoring its image: this sync
adds no migration. Two limits apply to that rollback:

- A database that this build created, or migrated from before 2026-12-19, lacks
  the record of the fork's old migration, so 0.7.0-custom.1 would fail to create
  the function again. First run
  `INSERT INTO __diesel_schema_migrations (version) VALUES ('20261130000000')`.
- Clients whose filter limits presence or global account data can hold a sync
  token with an `_r` or `_a` suffix, which 0.7.0-custom.1 rejects. They need a
  fresh initial sync.

## 2026-12-24 redactions in client formats

Since room version 11 a redaction names its target in `content.redacts` only.
Palpo sent clients the event like that. Element Web reads the top-level
`redacts`, so a deleted message stayed on screen until the page was reloaded.
The Client-Server API asks servers to add the top-level copy.

`PduEvent::client_redacts` now supplies it to the three formats that all client
endpoints, appservice transactions and push share. It follows the room version,
which `load_client_metadata` reads for redactions only. The field a room version
does not use is not served: it can name any event, and the server neither checks
nor acts on it. The redaction in a deleted event's `unsigned.redacted_because`
gets the copy too. Storage and federation keep the signed event.

## 2026-12-27 upstream sync

Upstream now supplies the redaction targets, S3 signing, join-history fallback,
URL-less appservice filtering, unread counts and membership batching. We keep
the fork's HTTP and query-count tests, deferred replication wait and shared
thumbnail rendering. The release fixture retries an encrypted send with the
same transaction ID and checks what the sender and recipient see in sync.

The fork already installed its media markers on 2026-12-10. The 2026-12-26
migration adds the attempt ID and thumbnail claims in place. It preserves any
pending deletions and reserved uploads. Fresh databases run both migrations.
Use one writer and follow [the coordinated upgrade](UPGRADING.md) including
the outstanding work checks. Old binaries cannot insert the new deletion
markers. Roll forward if a deployment fails after migration.

## 2026-12-28 performance and reliability review

The deployed 0.7.0-custom.5 already includes upstream main at `809dbdbd`.
The fork no longer carries separate batching test modules for Sliding Sync
membership (#872) and device lists (#748). Upstream exercises the membership
query count and checks device-list cache reads and membership changes.
The zero-limit unread-count regression still checks a separate case where
the per-room cursor trails the acknowledged position.

### Sync performance

The two largest consumers of total PostgreSQL execution time in
`pg_stat_statements` were Classic Sync frame capture and long-poll snapshots.
A read-only comparison used one repeatable-read transaction, checked both
directions with `EXCEPT ALL` and timed three executions per variant with
`EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`. Both result sets matched.

| Query | Previous median | New median | Shared buffer hits per execution |
| --- | ---: | ---: | ---: |
| Classic Sync, 256 rooms | 296.5 ms | 2.7 ms | 15,502 → 2,048 |
| Watch snapshot, 1,747 rooms | 946.0 ms | 225.7 ms | 68,642–68,714 → 28,305 |

These numbers measure the SQL on one busy server. Client latency also
includes the rest of the request. Classic Sync checks the newest point
before joining its event and falls back to the full accepted-event query
when needed. The watcher takes the maximum of individual room tips,
including peeked rooms. Both use the existing publication index.

### Operational changes

- During database outages each pool serializes reconnect probes within
  its configured creation timeout. Checkout failures return HTTP 503 with
  a retry delay. Palpo never retries a caller's SQL through this path.
- A burst of room creation can exhaust coordination connections partway
  through writing initial state. A process-local semaphore limits concurrent
  creations to one fewer than the coordination pool size, with a minimum
  of one. Admission times out before creating a room and returns HTTP 429.
- The reversible `2026-12-28-000001` migration retains the signature of
  `palpo_locked_stream_sn`. On contention it releases earlier locks, waits
  for the busy stream alone and retakes the complete set in order. After
  three contested attempts it uses the original blocking implementation.
  The statement timeout still applies to the whole call.
- Uninvited local joins to invite-only or knock rooms return the normal
  HTTP 403 before constructing the event. An invite is still required.
- If a notary's server-wide lookup misses an HTTP signing key, Palpo can
  request that key explicitly. A missing, invalid or retired key cannot
  authenticate the request.
