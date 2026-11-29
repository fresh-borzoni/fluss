---
title: "Lakehouse Storage"
sidebar_position: 3
---

# Lakehouse Storage

Fluss leverages well-known Lakehouse storage solutions like Apache Paimon, Apache Iceberg, Apache Hudi, and Lance as the tiered storage layer. The Tiering Service continuously tiers Fluss data to Lakehouse storage, where it can be read by Fluss clients in a streaming manner and accessed directly by external systems such as Flink, Spark, StarRocks, and others.

For deployment instructions, see [Deploying Lakestream](../../install-deploy/deploying-streaming-lakehouse.md).

For architecture details, see [Tiering Service](../../streaming-lakehouse/tiering-service.md).

## Dependencies

Apache Fluss publishes the Flink-based tiering service JAR to Maven Central:

| Artifact | Jar |
|----------|-----|
| Fluss Flink tiering service | [fluss-flink-tiering-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-flink-tiering/$FLUSS_VERSION$/fluss-flink-tiering-$FLUSS_VERSION$.jar) |

Maven coordinates:

```xml
<dependency>
  <groupId>org.apache.fluss</groupId>
  <artifactId>fluss-flink-tiering</artifactId>
  <version>$FLUSS_VERSION$</version>
</dependency>
```

Verify downloaded JARs using the [verification instructions](/downloads#verifying-downloads).

## Cluster Configuration

Lakehouse storage is configured in `server.yaml` using the `datalake.` prefix:

```yaml title="server.yaml"
datalake.format: paimon
datalake.paimon.metastore: filesystem
datalake.paimon.warehouse: /tmp/paimon
```

Fluss processes configurations by removing the `datalake.<format>.` prefix and uses the remaining configuration to create the data lake catalog.

For format-specific configuration, see:
- [Paimon](../../streaming-lakehouse/datalake-formats/paimon.md)
- [Iceberg](../../streaming-lakehouse/datalake-formats/iceberg.md)
- [Hudi](../../streaming-lakehouse/datalake-formats/hudi.md)
- [Lance](../../streaming-lakehouse/datalake-formats/lance.md)

## Table-Level Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `table.datalake.enabled` | Boolean | false | Enable lakehouse storage for this table |
| `table.datalake.freshness` | Duration | 3min | Maximum lag between Fluss and data lake table |
| `table.datalake.format` | String | - | Data lake format (paimon, iceberg, hudi, lance). Inherits from cluster config |
| `table.datalake.auto-compaction` | Boolean | false | Auto-trigger compaction in the data lake |
| `table.datalake.auto-expire-snapshot` | Boolean | false | Auto-expire snapshots in the data lake. On Paimon, with the table's Paimon snapshot retention options. On Iceberg, only tables with deletion vectors are expired, and the tiering service does not expire snapshots of other Iceberg tables: at most every 10 minutes after a commit, it expires what the table's Iceberg retention expires: the snapshots older than its `history.expire.max-snapshot-age-ms` beyond its last `history.expire.min-snapshots-to-keep`, with Iceberg's defaults (5 days and 1) for those it does not set, deleting the files no snapshot left references. The snapshot Fluss registered last is kept: Fluss tags it `fluss-registered`, with no maximum age, which also keeps it from other engines' expiry. A rewrite by another engine that Fluss registers gets the tag when the next tiering round that writes rows starts |

Example:
```sql title="Flink SQL"
CREATE TABLE my_table (
    id BIGINT PRIMARY KEY NOT ENFORCED,
    name STRING
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '1min'
);
```

## Tiering Service Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `lake.tiering.auto-expire-snapshot` | Boolean | false | Auto-trigger snapshot expiration on commit, even if `table.datalake.auto-expire-snapshot` is false. On Iceberg, it applies only to tables with deletion vectors |
| `lake.tiering.partition.mark-done.enabled` | Boolean | false | Enable [partition mark-done](../../streaming-lakehouse/tiering-service.md#partition-mark-done) using the actual lake table's options |
| `lake.tiering.io.tmp.dirs` | String | Flink temporary directories | Local directories used for temporary I/O files. If not configured, a `fluss` child directory under each Flink temporary directory is used. Separate multiple directories with commas or the system path separator |
| `lake.tiering.commit-thread-num` | Integer | 2 | Number of threads used to commit tables concurrently. Must be positive |
| `lake.tiering.deletion-vectors.write-buffer-size` | MemorySize | 128mb | For tables with deletion vectors enabled: the heap memory the lake writers of one tiering source task share to sort what they buffer of their rounds by primary key: the index entries of the rows of a round, read through its leader's log mask. When it is full, the writer holding the most spills its sorted entries to the local directories of `lake.tiering.io.tmp.dirs`, so a round of any size is tiered within this memory. The log masks of the rounds being read are held besides it, within a budget of as much heap again: a round's mask takes at most one bit per log offset of the round, about 250 KB for a round of 2M records, and a round whose mask does not fit waits until rounds before it end; a round's mask is taken whatever its size when no other is held. On Iceberg, the deletes of the rounds being read, the lake positions of the rows they supersede, are held until their delete files are written, within a budget of half as much heap again; a fetch of a round's deletes waits while the rounds before it hold that memory, except the fetch of the round that took memory first, which may go beyond the budget, so that the deletes of one round always fit. Must be positive |

The `lake.tiering.*` options are arguments of the tiering job, e.g. `--lake.tiering.deletion-vectors.write-buffer-size 256mb`, not Fluss client options. Only the Flink tiering service tiers tables with deletion vectors; see [Tables with Deletion Vectors](../../streaming-lakehouse/tiering-service.md#tables-with-deletion-vectors).

For tables with deletion vectors enabled, the tiering service writes the position index under the table's remote data directory, the one the Fluss cluster assigned the table from `remote.data.dir` or `remote.data.dirs`, where the table's tablet servers read it. The tiering service therefore needs access to that file system. With `table.datalake.auto-compaction` enabled, the tiering service compacts the lake files of these tables bucket by bucket; the compaction hands the new position of every row it rewrote to the position index, so the rewrite is registered without reading it again. Lake files rewritten by another engine are re-indexed by the tiering service, which holds the next round until the rewritten files are read, one tiering reader per bucket. The tiering service regularly removes the index changes no bucket needs any more, and the index changes of failed rounds once they are a day old. A rollback of such a lake table by another engine (e.g. Iceberg's `rollback_to_snapshot`) cannot be followed: tiering of the table stops with an error naming the snapshot to make current again, and resumes once that is done. Nor can rows another engine writes to the lake table (an `INSERT`, `UPDATE`, `DELETE` or `MERGE`, i.e. an Iceberg `append`, `overwrite` or `delete` snapshot): tiering of the table stops before writing any file, with an error naming the snapshot and the one to roll back to, and resumes once the write is rolled back. Write such changes to the Fluss table instead. Rewrites that keep the rows, such as Iceberg's `rewrite_data_files` and `rewrite_position_delete_files`, are allowed.

## Data Retention

When using lakehouse storage with Union Read:
- **Expired Fluss log data** (controlled by `table.log.ttl`) remains accessible via the lake if previously tiered
- **Cleaned-up partitions** (controlled by `table.auto-partition.num-retention`) remain accessible via the lake if previously tiered

This enables Fluss to store only recent data while the lake serves as a complete historical archive.

For tables with deletion vectors enabled, Fluss also keeps the log from the readable offset of each bucket's readable lake snapshot, because tablet servers replay it to rebuild the deletion vectors after a restart or a leader change. A new leader that restores a KV snapshot with the bucket's change list, which each KV snapshot of the bucket saves, replays only the log after the KV snapshot, but the log from the readable offset is still kept, as union reads read it. The readable offset is the tiered offset of the snapshot the leader covers, which lags the latest tiered offset while the leader catches up. Union reads in progress may read the log from an older offset: the masks a read pinned, and those a leader keeps for reads that do not wait, read it from the readable offset of the snapshot before a switch, so the log is kept from the lowest of these offsets. Before a bucket has a readable snapshot, and while a new leader rebuilds its deletion vectors, all of its log is kept. The bytes kept this way are reported per bucket by the `dvRetainedSize` remote log metric.
