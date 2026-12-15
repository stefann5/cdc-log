# CDC Log

A replicated, partitioned commit log with a change data capture (CDC) pipeline from PostgreSQL on top of it, built to study how such a system behaves when its parts fail and how it recovers.

Changes committed in PostgreSQL are read from the write-ahead log, published to the replicated log, and applied by a consumer to a separate copy of the data. A fault-injection harness crashes processes, cuts network links and fails over the database while load is running. For each failure it measures how long recovery takes, how much data was lost or duplicated, and whether the copy ends up identical to the source.

## Goals

1. A log cluster of three brokers, with partitioned topics, leader/follower replication, configurable durability (`acks`), automatic leader failover and protection against stale leaders.
2. A CDC connector that snapshots existing tables, streams later changes and resumes after a crash or a database failover without losing changes.
3. A consumer that applies events to a copy of the data idempotently, so that duplicate delivery does not corrupt it.
4. A verifier that compares the source with the copy and reports every mismatch.
5. A set of repeatable failure scenarios, each with a defined expected outcome and measured results.

## Non-goals

- Exactly-once delivery end to end. The pipeline is at-least-once; duplicates are absorbed by the consumer.
- High availability of the controller. One controller process is enough; its loss is a documented limitation.
- Recovery from a lost replication slot. If the slot does not survive a database failover, the connector stops with an error; re-snapshotting is manual.
- Consumer groups and dynamic partition assignment. The consumer reads a fixed set of partitions.
- Log compaction, retention, transactions across partitions, schema registry.
- Authentication, authorization, encryption.
- Production-grade performance. Throughput is measured but not optimized.

## Architecture

```
┌──────────┐ writes ┌─────────────┐ logical   ┌───────────┐ produce  ┌───────────────────────┐ fetch  ┌──────────┐
│ Load     │ ─────► │ PostgreSQL  │ ────────► │ CDC       │ ───────► │ Log cluster           │ ─────► │ Sink     │
│ generator│        │ 17 primary  │ decoding  │ connector │          │ broker 1, 2, 3        │        │ consumer │
└──────────┘        └─────┬───────┘           └───────────┘          │ + controller          │        └────┬─────┘
                          │ streaming replication                    └───────────────────────┘             │
                          │ + slot synchronization                                                  ┌──────▼─────┐
                    ┌─────▼───────┐                         ┌──────────┐  compares                  │ PostgreSQL │
                    │ PostgreSQL  │                         │ Verifier │ ◄────────── source ─────── │ sink (copy)│
                    │ 17 standby  │                         └──────────┘ ────────────────────────► └────────────┘
                    └─────────────┘

      Fault injector (container kill, pause, network partition, latency)  +  Prometheus + Grafana
```

All components run as containers in one Docker Compose environment. Network links that are cut or slowed in experiments go through Toxiproxy.

## Components

### 1. Log broker

Stores and replicates partitions.

**Storage**
- Each partition is a directory of segment files in **JSON Lines** format: one record per line, appended and never modified.
- A record line holds: offset, leader epoch, timestamp, key, value, CRC-32 of the other fields.

  ```json
  {"offset":1180,"epoch":4,"ts":"2026-12-13T10:15:02.120Z","key":"public.orders:7","value":{...},"crc":"9f3a07cd"}
  ```

- A segment rolls over after a configurable number of records. Each segment has a sparse index file (also text) mapping every Nth offset to its byte position.
- `fsync` policy is configurable (every write, or on an interval) so its effect on data loss can be measured.
- On startup the broker checks the tail of the last segment and drops a final line that is incomplete or has a bad CRC.

**Inspecting the data**

Because the log is plain text, it can be examined directly during development and demos:

```sh
tail -f data/broker-1/cdc-0/00000000.log                                   # watch writes arrive
grep '"key":"public.orders:7"' data/broker-*/cdc-0/*.log                    # one row's history on every broker
awk -F'"epoch":' '{split($2,a,","); n[a[1]]++} END {for (e in n) print e, n[e]}' \
    data/broker-2/cdc-0/*.log                                               # records per leader epoch
diff <(jq -c .offset data/broker-1/cdc-0/*.log) <(jq -c .offset data/broker-2/cdc-0/*.log)   # replica divergence
```

**Replication**
- Every partition has a replication factor of 3: one leader and two followers.
- Followers pull from the leader with `Fetch(partition, offset)`. Fetch is long-polling: the leader holds the request until new data arrives or a timeout expires.
- The leader keeps the **log end offset** (LEO) of each follower and the **in-sync replica set** (ISR): the replicas that caught up to the leader within `replica.lag.max.ms`.
- The **high-water mark** (HW) is the smallest LEO in the ISR. Consumers can read only below the HW. Followers learn the HW from fetch responses.
- ISR changes are proposed by the leader and committed by the controller. A leader that cannot reach the controller cannot shrink the ISR.

**Durability**

| `acks` | Leader responds when | Can a confirmed write be lost? |
|---|---|---|
| `0` | immediately, without waiting | yes |
| `1` | the record is in its own log | yes, if the leader fails before followers copy it |
| `all` | every replica in the ISR has the record, and the ISR has at least `min.insync.replicas` members | no, as long as one ISR member survives |

**Leader epochs and fencing**
- Every leader change increments the partition's **leader epoch**.
- Every broker keeps an epoch history: a list of `(epoch, start offset)` pairs.
- Produce and fetch requests carry the epoch the client believes is current. A broker rejects a request with a stale epoch (`FENCED_LEADER_EPOCH`) or one addressed to a non-leader (`NOT_LEADER`).

**Rejoining after a failure**
- A broker that comes back, or that was cut off and reconnects, starts as a follower.
- It asks the current leader for the end offset of its own last epoch (`EpochEndOffset`), truncates its log to that offset, then fetches normally.
- Records it truncates were never confirmed with `acks=all`, because the new leader did not have them.

### 2. Controller

Holds the cluster metadata and makes leadership decisions. A single process.

- Brokers register on startup and send a heartbeat every `heartbeat.interval.ms`.
- A broker whose heartbeats stop for `session.timeout.ms` is declared dead.
- For every partition led by a dead broker, the controller picks a new leader from the ISR, increments the epoch, persists the change and notifies the brokers.
- If no ISR member is alive, the behavior depends on `unclean.leader.election`:
  - `false` (default): the partition stays unavailable until an ISR member returns.
  - `true`: the controller picks any live replica and accepts that some confirmed records are lost.
- Metadata (brokers, partition assignment, leader, epoch, ISR) is persisted to a JSON file and reloaded on restart.

### 3. Log client library

Used by the connector and the sink; one Go package.

- **Producer:** picks the partition from `hash(key) % partitions`, sends to the current leader, refreshes metadata and retries on `NOT_LEADER`, `FENCED_LEADER_EPOCH` and timeouts, with exponential backoff and jitter. `acks` is set per producer.
- **Consumer:** fetches from given partitions starting at given offsets; reads only below the HW.
- Defined as a Go interface, with three implementations:
  - the real client for this log,
  - an in-memory log for unit tests,
  - an adapter to Redpanda, so the CDC side can be developed before the log is finished.

### 4. CDC connector

Reads changes from PostgreSQL and publishes them to the log.

**Source setup (PostgreSQL 17)**
- Primary with `wal_level = logical`, a publication for the captured tables, and a physical replication slot for the standby.
- Standby with `hot_standby_feedback = on`, `primary_slot_name` set, and `sync_replication_slots = on`, so logical slots marked for failover are copied to it.
- On the primary, `synchronized_standby_slots` names the standby's physical slot. The primary then sends a change to the connector only after the standby has received it, so the connector can never be ahead of the standby.
- The connector's logical slot uses the `pgoutput` plugin and is created with `failover = true`.
- Captured tables have primary keys. `table:primary key` is the event key, so every change to one row goes to the same partition, in order.

**Startup**
1. If the slot does not exist: create it, take a consistent snapshot of the captured tables at the slot's starting point, and publish one `snapshot` event per row.
2. Stream changes from the slot from its confirmed position onwards.

**Streaming**
- Only committed transactions are published, in commit order.
- After the log confirms a batch with `acks=all`, the connector advances the slot's confirmed position. It never advances it earlier. A crash between publishing and confirming causes duplicates, never a gap.

**Event version**
- Every event carries `(commit_lsn, seq)`: the LSN of its transaction's commit record and its position inside that transaction. Snapshot events use the snapshot's starting LSN and `seq = 0`.
- Commit LSNs grow in commit order, so the pair orders all changes to a row.

**Source failover**
- The connector connects with a multi-host connection string and `target_session_attrs=read-write`, so it follows the primary after a promotion.
- After reconnecting it checks that the slot exists on the new primary. The synchronized slot may be slightly behind what the connector last confirmed; the connector then receives some changes again, and the sink absorbs them as duplicates.
- If the slot is missing, the connector stops with an error (see non-goals).
- Replication from primary to standby is asynchronous. A commit the primary confirmed but the standby never received is lost from the source itself. Because of `synchronized_standby_slots`, the connector never saw it either, so the copy still matches the new primary. The load generator counts these writes separately as **source-side loss**.

**Event format** (JSON)

```json
{
  "commit_lsn": "0/16B3800",
  "seq": 0,
  "tx_id": 1042,
  "commit_ts": "2026-12-13T10:15:02.113Z",
  "table": "public.orders",
  "op": "insert",
  "key": { "id": 7 },
  "before": null,
  "after": { "id": 7, "user_id": 3, "status": "new", "total": 4200 }
}
```

`op` is `snapshot`, `insert`, `update` or `delete`. For `delete`, `after` is null and `before` holds at least the key.

### 5. Sink consumer

Applies events to a separate PostgreSQL database (the copy).

- Every copied table has two extra columns, `_commit_lsn` and `_seq`, holding the version of the last event applied to that row.
- An event is applied only if its version is greater than the row's current version. This makes duplicates harmless.
- Deletes are kept as tombstones (row marked deleted, version stored), so an older duplicate cannot bring a deleted row back.
- The consumer offset of each partition is stored in the copy database and updated **in the same transaction** as the rows. After a crash the consumer resumes exactly after the last applied event.

### 6. Verifier

Checks whether the copy matches the source.

- Waits until the sink has caught up with the connector's last published position, or until a timeout.
- Compares every captured table, row by row, by primary key, using per-range checksums first and a row diff only inside ranges that differ.
- Reports, per table:
  - **missing**: in the source, not in the copy;
  - **extra**: in the copy, not in the source;
  - **different**: present in both with different values.
- Exit code 0 only if all three counts are zero.

### 7. Load generator

- Runs a small order-processing workload against the source: create order, update status, pay, cancel, delete, spread across several tables.
- Configurable write rate and key distribution (uniform or skewed).
- Records every write it got a commit confirmation for, with its commit timestamp, so lost data can be counted exactly, both in the pipeline and in the source.

### 8. Fault injector and scenario runner

- A scenario is a YAML file: load profile, configuration, timeline of faults, duration, expected outcome.
- Supported faults:
  - kill a container (`docker kill`) and restart it after a delay;
  - pause a container (`docker pause`) to simulate a process that is alive but not responding;
  - cut, slow or drop packets on a network link (Toxiproxy);
  - isolate one broker from the controller only, or from everyone;
  - kill the PostgreSQL primary and promote the standby with `pg_promote()`.
- Before a database failover scenario starts, the runner checks that the connector's slot shows `synced = true` on the standby.
- The runner starts the environment, applies the timeline, waits for the system to settle, runs the verifier and writes a report.

```yaml
name: log-leader-crash-acks-all
load: { rate: 500, duration: 120s }
config: { acks: all, min_insync_replicas: 2 }
faults:
  - at: 30s
    kill: broker-of-leader(cdc, 0)
  - at: 90s
    start: broker-1
expect:
  lost_confirmed_writes: 0
  verifier: clean
```

### 9. Metrics and reports

- Every component exposes metrics in Prometheus format. Prometheus scrapes them; Grafana shows a live dashboard (leaders and epochs, ISR size, replication lag, CDC lag, sink lag, request rate and errors) for development and the demo.
- After each run, the scenario runner queries Prometheus for the run's time window, writes the series to CSV, and generates PNG charts and a Markdown report.

## Log API

The interface between the log and everything that uses it: HTTP with JSON bodies. Keys are strings; values are any JSON value and are stored as is.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/metadata` | Brokers, topics, partitions, leader and epoch of each partition |
| `POST` | `/topics` | Create a topic: name, partition count, replication factor |
| `POST` | `/produce` | Append records to a partition |
| `GET` | `/fetch` | Read records from a partition from an offset (long poll) |
| `GET` | `/epoch-end-offset` | End offset of a given epoch (used for truncation on rejoin) |

Produce request and response:

```json
{ "topic": "cdc", "partition": 0, "leader_epoch": 4, "acks": "all",
  "records": [ { "key": "public.orders:7", "value": { "commit_lsn": "0/16B3800", "op": "insert", "...": "..." } } ] }

{ "base_offset": 1180, "high_watermark": 1181 }
```

Fetch: `GET /fetch?topic=cdc&partition=0&offset=1180&leader_epoch=4&max_wait_ms=500&max_bytes=1048576`

```json
{ "records": [ { "offset": 1180, "epoch": 4, "ts": "...", "key": "public.orders:7", "value": { "...": "..." } } ],
  "high_watermark": 1181, "log_end_offset": 1181 }
```

Errors (HTTP 4xx/5xx with `{"error": "<code>"}`): `NOT_LEADER`, `FENCED_LEADER_EPOCH`, `NOT_ENOUGH_REPLICAS`, `OFFSET_OUT_OF_RANGE`, `UNKNOWN_TOPIC_OR_PARTITION`, `REQUEST_TIMED_OUT`.

Broker-to-broker replication uses the same `/fetch` endpoint with an extra `replica_id` parameter, so the leader can track each follower's LEO.

## Failure scenarios

Each scenario runs at least 5 times. The report gives the median and the worst case.

| # | Scenario | Expected outcome |
|---|---|---|
| 1 | Kill the leader of a partition, `acks=all` | New leader within the detection timeout; 0 confirmed writes lost |
| 2 | Kill the leader of a partition, `acks=1` | New leader; some confirmed writes lost; count reported |
| 3 | Leader isolated from controller and followers, clients still reach it | Old leader accepts `acks=1` writes that are later truncated; `acks=all` writes time out instead of being confirmed |
| 4 | Old leader reconnects after 3 | Truncates to the epoch end offset, catches up, rejoins the ISR |
| 5 | All ISR members down, one lagging replica alive, unclean election off vs on | Off: partition unavailable until an ISR member returns. On: available sooner, with lost records counted |
| 6 | Leader paused (`docker pause`) for less than and longer than the session timeout | Short pause: no failover. Long pause: failover, then case 4 on resume |
| 7 | Slow network to one follower | Follower drops out of the ISR; `acks=all` latency recovers; follower rejoins after the link is restored |
| 8 | Kill the CDC connector mid-stream | Resumes from the slot; duplicates possible; copy consistent after catch-up |
| 9 | Kill the sink consumer mid-batch | Resumes from stored offset; no duplicate effects; copy consistent |
| 10 | Connector down for a long time | Slot retains WAL; disk usage on the source grows; recovery time measured against the length of the outage |
| 11 | PostgreSQL primary failover under load | Connector continues from the synchronized slot on the new primary; duplicates absorbed; copy matches the new primary; source-side loss reported separately |
| 12 | Controller killed | Existing leaders keep serving; no failover possible until it returns; documented as a limitation |

## Metrics

| Metric | Definition |
|---|---|
| Detection time | From the fault to the controller declaring the broker dead |
| Recovery time | From the fault to the first successful `acks=all` write on the affected partition |
| End-to-end recovery time | From the fault to the verifier reporting a clean copy |
| Lost confirmed writes | Writes confirmed to a producer that are missing from the log after recovery |
| Source-side loss | Writes confirmed by the old database primary that are missing from the new one |
| Duplicate deliveries | Events delivered to the sink more than once; all must be absorbed |
| Write availability | Share of produce requests that succeeded during the fault window |
| Replication lag | Leader LEO minus follower LEO, per follower |
| CDC lag | Source current LSN minus connector confirmed LSN, in bytes and seconds |
| Sink lag | Commit time in the source to apply time in the copy |
| Verifier result | Missing, extra and different rows after recovery |

## Technology

- **Go** for the broker, controller, client, connector, sink, verifier, load generator and runner.
- **PostgreSQL 17** as source (primary + standby) and as sink; `pgoutput` logical decoding through `jackc/pglogrepl`.
- **HTTP + JSON** between components; **JSON Lines** files for log storage.
- **Docker Compose** for the environment.
- **Toxiproxy** for network faults.
- **Prometheus and Grafana** for metrics and live dashboards.
- **Redpanda** only as a temporary stand-in log while the log cluster is in development.

## Repository layout

```
cmd/
  broker/          log broker
  controller/      controller
  connector/       CDC connector
  sink/            sink consumer
  verifier/        source vs copy comparison
  loadgen/         load generator
  chaos/           scenario runner and fault injector
internal/
  log/             JSON Lines segments, index, recovery on startup
  replication/     fetch, ISR, high-water mark, truncation
  cluster/         controller state, leader election, epochs
  client/          producer and consumer (real, in-memory, Redpanda adapter)
  cdc/             snapshot, streaming, slot handling, failover
  sinkdb/          idempotent apply, offsets, tombstones
  metrics/
deploy/
  docker-compose.yml
  postgres/        primary and standby configuration
  grafana/         dashboards
scenarios/         YAML scenario files
reports/           generated scenario reports
docs/              design notes and final report
```

## Work split

The two halves meet only at the log client interface (`internal/client`) and the event format. Both are fixed in week 1.

| Area | Partner A | Partner B |
|---|---|---|
| Log storage, replication, ISR, high-water mark | owner | |
| Controller, heartbeats, leader election, epochs, truncation, unclean election | owner | |
| Log client library (real implementation) | owner | |
| Client interface, in-memory client, Redpanda adapter | | owner |
| CDC connector, slot handling, source failover | | owner |
| Sink consumer, verifier | | owner |
| Load generator | | owner |
| Fault injector, scenario runner | owner | |
| Scenarios 1–7, 12 | owner | |
| Scenarios 8–11 | | owner |
| Docker Compose environment, metrics, final report | shared | shared |

## Milestones

| Week | Partner A | Partner B | Done when |
|---|---|---|---|
| 1 | Single-node log: JSON Lines segments, index, produce/fetch API | Client interface, in-memory client, Compose with PostgreSQL 17 primary + standby and slot sync | API and event format agreed and committed; both sides compile against the interface |
| 2 | Replication: followers, ISR, HW, `acks` | Connector: snapshot + streaming to Redpanda, position confirmed after ack | Three-broker cluster replicates; changes from PostgreSQL appear in Redpanda |
| 3 | Controller: heartbeats, failover, epochs, fencing | Sink with idempotent apply and transactional offsets; verifier | Leader failover works by hand; copy matches source under load with no faults |
| 4 | Truncation on rejoin, unclean election; real client | Source failover with the synchronized slot; Prometheus metrics in connector and sink | Connector and sink switched from Redpanda to the real log |
| 5 | Fault injector and scenario runner; scenarios 1–7, 12 | Load generator with exact loss accounting; scenarios 8–11; Grafana dashboard | All scenarios run unattended and produce reports |
| 6 | Repeated runs, fixes, report | Repeated runs, fixes, report | Final report and demo |

## Definition of done

- `docker compose up` followed by `chaos run scenarios/<name>.yaml` reproduces any scenario with no manual steps.
- Scenarios 1, 4, 8, 9, 10 and 11 end with 0 lost confirmed writes in the pipeline and a clean verifier result.
- Scenarios 2, 3 and 5 report the exact number of lost writes, and the number matches the load generator's own accounting.
- Unit tests cover segment recovery on startup, HW advancement, truncation and the sink's version comparison.
- The final report has, for every scenario: setup, timeline, results (median and worst case), charts of lag and availability over time, and an explanation of what was observed.
- Known limitations are listed, at least: single controller, at-least-once delivery, no consumer groups, no automatic recovery from a lost replication slot.
