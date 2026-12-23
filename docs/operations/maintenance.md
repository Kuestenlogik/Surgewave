# Maintenance

Routine maintenance tasks for Surgewave deployments.

## Regular Tasks

### Log Rotation

Surgewave automatically rotates log segments based on configuration:

```json
{
  "Surgewave": {
    "LogSegmentBytes": 1073741824,
    "LogRetentionHours": 168
  }
}
```

### Compaction

For compacted topics, check compaction status:

```bash
surgewave logs compaction-status
```

Trigger manual compaction if needed:

```bash
surgewave logs compact --force
```

### Disk Cleanup

Monitor disk usage regularly:

```bash
surgewave broker info
du -sh /var/surgewave/data/topics/*
```

## Broker Maintenance

### Rolling Restart

To restart brokers without downtime:

1. Ensure replication factor >= 2
2. Restart one broker at a time
3. Wait for ISR to recover before next

```bash
# On each broker
surgewave broker shutdown --graceful
# Wait for shutdown
surgewave broker start
# Wait for ISR recovery
surgewave cluster status
```

### Configuration Changes

Most configuration changes require restart:

```bash
# Check current config
surgewave broker config describe

# Modify config file
# Then restart broker
```

Some settings can be changed dynamically:

```bash
surgewave broker config alter --set LogRetentionHours=72
```

Which settings, and by which names, is in the [configuration reference](../setup/configuration.md#change-a-setting-at-runtime).

## Topic Maintenance

### Adding Partitions

Increase parallelism by adding partitions:

```bash
surgewave topics alter my-topic --partitions 6
```

> Note: Partitions can only be increased, not decreased.

### Changing Retention

```bash
# Reduce retention to 1 day
surgewave topics alter-config my-topic --set retention.ms=86400000

# Keep the records for good
surgewave topics alter-config my-topic --set retention.ms=-1

# Back to the broker's LogRetentionHours
surgewave topics alter-config my-topic --delete retention.ms
```

A topic's own `retention.ms` and `retention.bytes` win over the broker's `LogRetentionHours` and `LogRetentionBytes`. The
retention runs every five minutes and deletes whole segments: one is as old as its newest record. The segment that is
written to stays, except in a topic with a `retention.ms` of its own: there it is closed once its newest record has expired,
and deleted by the next run. A topic with `cleanup.policy=compact` keeps its records whatever their age.

### Deleting Topics

```bash
surgewave topics delete old-topic
```

In a cluster any broker takes the request. The controller writes the deletion to the metadata log, and every broker
deletes its replicas and their files when it applies it; one that is down does so when it starts again. The data
cannot be brought back. The name is free at once: a topic created under it is a new, empty one.

Each topic's directory holds a file `topic.id` with the id of the topic its data belongs to. Do not copy it to another
topic's directory: a broker does not serve data that belongs to another topic of the same name.

## Consumer Group Maintenance

### Delete Inactive Groups

```bash
surgewave groups list
surgewave groups delete inactive-group
```

### Reset Offsets

```bash
# Reset to earliest
surgewave groups reset my-group --topic my-topic --to-earliest

# Reset to latest
surgewave groups reset my-group --topic my-topic --to-latest
```

## Cluster Maintenance

### Adding a Broker

1. Configure new broker with unique ID
2. Start the broker
3. Rebalance partitions

```bash
surgewave cluster balance
```

### Removing a Broker

1. Move all partitions off the broker
2. Wait for replication
3. Shutdown the broker

```bash
surgewave cluster balance --exclude broker-3
```

## Scheduled Maintenance

| Task | Frequency | Command |
|------|-----------|---------|
| Health check | Daily | `surgewave health` |
| Disk usage | Weekly | `surgewave broker info` |
| Consumer lag | Weekly | `surgewave groups list` |
| Compaction status | Weekly | `surgewave logs compaction-status` |
| Full backup | Weekly | See [Backup](backup.md) |

## See Also

- [Troubleshooting](troubleshooting.md) - Fix common issues
- [Backup & Recovery](backup.md) - Data protection
- [Monitoring](../monitoring/index.md) - Observability
