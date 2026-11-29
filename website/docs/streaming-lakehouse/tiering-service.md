---
title: "Tiering Service"
sidebar_position: 2
---

# Tiering Service

The Tiering Service continuously compacts real-time data from Fluss into the configured lake format (Paimon, Iceberg, Hudi, or Lance) for cost-efficient long-term storage and analytics.

## Overview

The Tiering Service is implemented as an Apache Flink job that:
- Reads records from Fluss tables with lakehouse storage enabled
- Writes data to the configured data lake format (Paimon, Iceberg, Hudi, or Lance)
- Maintains exactly-once semantics between Fluss and the data lake
- Operates incrementally, syncing only missing data segments

:::warning
Never change the schema of a lake table managed by the Tiering Service through an external engine. The Tiering Service requires the lake table schema to stay in sync with the Fluss table schema, and a diverging schema makes the tiering job fail and restart in a loop until the schemas match again. For lake formats that support schema evolution through Fluss (Paimon and Iceberg), add columns with `ALTER TABLE` on the Fluss table instead. See [Schema Evolution](datalake-formats/paimon.md#schema-evolution) for the symptoms and the recovery steps with Paimon.
:::

For an in-depth look at the Tiering Service internals, see the blog series:

- [Tiering Service Deep Dive — Part 1](https://fluss.apache.org/blog/fluss-tiering-service-deep-dive-part1/)
- [Tiering Service Deep Dive — Part 2](https://fluss.apache.org/blog/fluss-tiering-service-deep-dive-part2/)
- [Tiering Service Deep Dive — Part 3](https://fluss.apache.org/blog/fluss-tiering-service-deep-dive-part3/)

For deployment instructions, see [Deploying Lakestream](../install-deploy/deploying-streaming-lakehouse.md).

## Architecture

The Tiering Service consists of three Flink operators:

| Operator | Description |
|----------|-------------|
| **TieringSource** | Reads records from Fluss and writes to the data lake via LakeWriter |
| **TieringCommitter** | Commits batches and advances offsets in both Fluss and lake |
| **No-Op Sink** | Dummy sink required by Flink's topology |

### How It Works

1. **Enumerator** sends heartbeat to Fluss CoordinatorService, receives table metadata
2. **SplitGenerator** calculates data delta between Fluss offsets and lake snapshot offsets
3. **Splits** are created for missing data ranges and assigned to readers
4. **Readers** fetch records from Fluss tablet servers, write via LakeWriter
5. **Committer** performs two-phase commit: first to lake, then updates Fluss coordinator
6. Cycle repeats based on `table.datalake.freshness` interval

### Split Types

| Table Type | Split Type | Description |
|------------|------------|-------------|
| Log Table (append-only) | TieringLogSplit | Defines starting and stopping offsets for a contiguous range |
| Primary Key Table | TieringSnapshotSplit | References snapshot ID and log offset for CDC replay |
| Primary Key Table with deletion vectors | TieringLogSplit | Always tiered from the changelog, never from a KV snapshot |

## Configuration Options

### Tiering Service Options

The tiering job is a standalone Flink job, and its arguments fall into three groups:

- `--fluss.*` — Fluss client configuration, e.g. `--fluss.bootstrap.servers localhost:9123`
- `--datalake.<format>.*` — lake catalog/storage configuration; Fluss strips the `datalake.<format>.` prefix before passing the remaining keys to the lake connector
- `--lake.tiering.*` — tiering job-level configuration, e.g. `--lake.tiering.auto-expire-snapshot true`

For example:

```shell
${FLINK_HOME}/bin/flink run \
    -Dparallelism.default=3 \
    /path/to/fluss-flink-tiering-$FLUSS_VERSION$.jar \
    --fluss.bootstrap.servers localhost:9123 \
    --datalake.format paimon \
    --datalake.paimon.metastore filesystem \
    --datalake.paimon.warehouse /tmp/paimon \
    --lake.tiering.auto-expire-snapshot true
```

The following `--lake.tiering.*` options are set when starting the tiering job:

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `lake.tiering.auto-expire-snapshot` | Boolean | false | Auto-trigger snapshot expiration on commit, even if `table.datalake.auto-expire-snapshot` is false. On Iceberg, it applies only to [tables with deletion vectors](#tables-with-deletion-vectors); the tiering service does not expire snapshots of other Iceberg tables |
| `lake.tiering.partition.mark-done.enabled` | Boolean | false | Enable [partition mark-done](#partition-mark-done) using the actual lake table's options |
| `lake.tiering.io.tmp.dirs` | String | Flink temporary directories | Local directories used for temporary I/O files. If not configured, a `fluss` child directory under each Flink temporary directory is used. Separate multiple directories with commas or the system path separator |
| `lake.tiering.commit-thread-num` | Integer | 2 | Number of threads used to commit tables concurrently. Must be positive |

The following `lake.tiering.deletion-vectors.*` options apply only to [tables with deletion vectors](#tables-with-deletion-vectors). Like the other `lake.tiering.*` options, they are arguments of the tiering job, for example `--lake.tiering.deletion-vectors.write-buffer-size 256mb`. They are not Fluss client options and are not read from the `--fluss.*` arguments.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `lake.tiering.deletion-vectors.write-buffer-size` | MemorySize | 128mb | The heap memory the lake writers of one tiering source task share to sort what they buffer of their rounds by primary key: the index entries of the rows of a round, read through its leader's log mask. When it is full, the writer holding the most spills its sorted entries to the local directories of `lake.tiering.io.tmp.dirs`, so a round of any size is tiered within this memory. The log masks of the rounds being read are held besides it, within a budget of as much heap again: a round's mask takes at most one bit per log offset of the round, about 250 KB for a round of 2M records, and a round whose mask does not fit waits until rounds before it end; a round's mask is taken whatever its size when no other is held. On Iceberg, the deletes of the rounds being read, the lake positions of the rows they supersede, are held until their delete files are written, within a budget of half as much heap again; a fetch of a round's deletes waits while the rounds before it hold that memory, except the fetch of the round that took memory first, which may go beyond the budget, so that the deletes of one round always fit. Must be positive |

### Table-Level Options

The following `table.datalake.*` options are configured per table when creating or altering tables, not on the tiering job:

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `table.datalake.enabled` | Boolean | false | Enable lakehouse storage for this table |
| `table.datalake.freshness` | Duration | 3min | Maximum lag between Fluss and lake data |
| `table.datalake.auto-compaction` | Boolean | false | Auto-trigger compaction in the data lake |
| `table.datalake.auto-expire-snapshot` | Boolean | false | Auto-expire snapshots in the data lake. On Iceberg, it applies only to tables with deletion vectors |
| `table.datalake.deletion-vectors.enabled` | Boolean | false | Tier the primary key table with [deletion vectors](#tables-with-deletion-vectors). Can only be set when the table is created |

## Tables with Deletion Vectors

A primary key table created with `'table.datalake.deletion-vectors.enabled' = 'true'` keeps one live row per key in every lake snapshot, and its union reads hide the lake rows of keys changed in Fluss by position instead of merging the lake and the log by key. The Tiering Service tiers such a table differently from other primary key tables:

- Each round is tiered from the changelog, never from a KV snapshot.
- On Iceberg, the Tiering Service fixes the end of each bucket's round when it plans the round: the end of the bucket's log, or 2 million records past the round's start if that comes first. The round is written up to that end and never stopped earlier, also not by the table's `table.datalake.freshness`. A backlog, e.g. after the Tiering Service was down, is thus tiered in several rounds of bounded size: if the bound cuts a round below the end of the log, the next round starts at once.
- On Iceberg, the tiering readers read each bucket's round through its leader's log mask: the leader names the versions that a later change of the round supersedes, and the readers skip them, so the writers write the versions still live at the round's end as they come and sort only small index entries by primary key. Before writing, the readers check that the mask is of their round, and after it that every masked offset was read as a version and that the round's changes are as many as the leader counted; as they complete the round, the writers check that no key they wrote a row of came again, which would be a version the mask missed. If a check fails, nothing of the round is committed: the readers fetch the mask again and read the round again from its start, so every lake snapshot holds one live row per key. The one normal cause is a leader change while the readers fetch a large mask, which the next attempt settles; a round that fails its checks three times fails the tiering job. The lake positions of the rows the round supersedes come from the buckets' leaders, which derive them from the changes they keep since the readable lake snapshot. The readers fetch them while they read the round and write each bucket's delete files next to its data: they merge them into the current deletes of the data files they delete rows in, as deletion vectors on format version 3 and as file-scoped position delete files on format version 2. A bucket's compaction in the round hands the new positions of the rows it kept to the round's writer, which finds the rows of the round's changed keys among them, so their deletes land on the files the compaction wrote. The round commits its data files, its compactions and all their deletes in one lake commit on the round's base snapshot. A round whose deletes cannot be fetched or prepared fails, its files are deleted, and it is tiered again, as is a round whose base another engine rewrote meanwhile. While a leader rebuilds or replays these changes, for example after a restart or a leader change, the round waits for it, up to 10 minutes, and then runs again; the readers log each such wait.
- The positions are kept in a position index under the table's remote data directory, where the table's tablet servers read them, so the Tiering Service needs access to that file system.
- Lake files that another engine rewrote, for example by a compaction, are re-indexed by the tiering readers before the table's next lake commit: one reader per bucket reads the bucket's rewritten files and sorts their keys in bounded memory, spilling sorted runs to `lake.tiering.io.tmp.dirs`, and buckets are re-indexed in parallel. Two live rows of one key in the rewritten files fail the re-index, and with it the round. A rollback of the lake table past the snapshot Fluss registered, or rows another engine wrote to it, stop tiering of the table with an error. So do lake files no round can merge its deletes into, such as a data file with rows of two buckets or with more than one deletion vector, and a compaction join that does not match in three rounds in a row. The error names the table, the lake snapshot and the cause; union reads go on from the registered snapshot and the log, and the table is tiered again once its lake table changes, e.g. after the repair the error describes. See [Lakehouse Storage](../maintenance/tiered-storage/lakehouse-storage.md#tiering-service-options).

Only the Flink Tiering Service of a Fluss version that supports deletion vectors tiers these tables. A tiering service declares its capabilities in its heartbeats to the coordinator, and the coordinator hands a table with deletion vectors only to a tiering service that declares the deletion vector capability. A tiering job of an older Fluss version, or the Spark tiering service, is therefore never given such a table. Upgrade the Flink tiering job before creating tables with deletion vectors; until then, they are not tiered. When upgrading a cluster that already has tables with deletion vectors, upgrade the coordinator and all tablet servers before the tiering service: the tiering service reads the position index history of a table from any tablet server, and a round fails, and is tried again, while a tablet server older than the coordinator answers without it.

## Partition Mark-Done

The Tiering Service supports marking idle partitions of Paimon tables done. Enable the job-level option `--lake.tiering.partition.mark-done.enabled true` and configure `partition.idle-time-to-done` on the Paimon table. Runtime checks and actions use the **actual Paimon table options**. Fluss `paimon.*` properties can pass these options to Paimon when creating a table; retained Fluss properties do not override the lake table at runtime.

Only `partition.mark-done-action.mode=process-time` is supported. Other modes, including `watermark`, log a warning and disable mark-done for the table. A partition becomes eligible when both its last update and its end time are older than the configured idle duration. The default action creates a `_SUCCESS` file. Actions can be retried after failures, so custom actions must be idempotent. Late data starts tracking the partition again.

Configure `partition.time-interval` on every Paimon table using mark-done, including Fluss auto-partitioned tables. Partition end times use Paimon's timestamp extraction rules and the JVM time zone; Fluss auto-partition rules are not used. If no timestamp pattern or formatter is configured, Paimon uses its defaults.

For a `dt` partition such as `20260928`, configure the Paimon table:

```sql
ALTER TABLE events SET (
  'partition.idle-time-to-done' = '10 min',
  'partition.timestamp-pattern' = '$dt',
  'partition.timestamp-formatter' = 'yyyyMMdd',
  'partition.time-interval' = '1 d'
);
```

## Scaling

The Tiering Service is stateless and can be scaled by adjusting Flink parallelism:

```shell
${FLINK_HOME}/bin/flink run \
    -Dparallelism.default=6 \
    /path/to/fluss-flink-tiering-$FLUSS_VERSION$.jar \
    --fluss.bootstrap.servers localhost:9123 \
    ...
```

Multiple tiering service jobs can run simultaneously. They are coordinated by the Fluss cluster to ensure exactly-once semantics and automatic load balancing.

## Monitoring

Key metrics for monitoring the Tiering Service are available through Flink's metrics system. See [Monitoring Metrics](../maintenance/observability/monitor-metrics.md#tiering-service-metrics) for details on lakehouse tiering metrics.
