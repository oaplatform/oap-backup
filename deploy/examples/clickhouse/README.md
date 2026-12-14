# ClickHouse, backed up by day

Every daily partition of one table is a part (see
[Partitioned backups](../../../README.md#partitioned-backups)): a run backs up
only the days that changed since their last backup.

| File | |
|---|---|
| `clickhouse.yaml` | StatefulSet with the `oap/backup-*` annotations and a PVC, Service |
| `list-parts.sh` | parts command: prints `<YYYYMMDD>=<modification time>` or `<YYYYMMDD>=SKIP` |
| `backup-part.sh` | backup command: freezes one day and writes it to stdout as tar |
| `kustomization.yaml` | puts both scripts into the ConfigMap `clickhouse-backup-scripts` |

## Use it

1. Set `host`, `database` and `table` at the top of **both** scripts. The table
   must be partitioned by day, e.g. `PARTITION BY toDate(occurred_at)`.
2. Create the Secret `clickhouse` with the key `CLICKHOUSE_PASSWORD`.
3. `kubectl apply -k deploy/examples/clickhouse`

For an existing ClickHouse take only the annotations and the ConfigMap. Use the
image of your server as `oap/backup-external-container-image`.

- The backup runs in a pod of its own on the same node, with the same volumes
  and user. `ReadWriteOnce` is enough, `ReadWriteOncePod` is not.
- The scripts read `/var/lib/clickhouse/shadow`, so the table must be on the
  default disk.
- The ClickHouse user needs `SELECT` on `system.parts`, `SHOW CREATE TABLE` and
  `ALTER FREEZE PARTITION` on the table.
- `retention-keep-last` counts per day. Backups of days that were dropped from
  the table are kept.
- A background merge also changes a day's modification time, so a recent day
  can be backed up again although its rows are the same.
- Coming from monthly parts: use a new `oap/backup-file-folder`. Otherwise the
  old `<YYYYMM>` folders stay next to the daily ones.

## Restore a day

In the ClickHouse pod, with `backup-<timestamp>.tar` of 2026-12-02 copied to
`/var/lib/clickhouse/restore`. `ch` stands for
`clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"`.

```sh
cd /var/lib/clickhouse/restore
tar -xf backup-<timestamp>.tar
# Only if the table is gone:
ch --multiquery < table.sql

ch -q "CREATE TABLE app.events_restore AS app.events"
dst=$(ch -q "SELECT data_paths[1] FROM system.tables WHERE database = 'app' AND name = 'events_restore'")
cp -a store/*/*/20261202_* "${dst}detached/"
ch -q "ALTER TABLE app.events_restore ATTACH PARTITION ID '20261202'"
# Replaces the whole day in the live table:
ch -q "ALTER TABLE app.events REPLACE PARTITION ID '20261202' FROM app.events_restore"
ch -q "DROP TABLE app.events_restore"
```

The files must belong to the user ClickHouse runs as (101). Remove
`/var/lib/clickhouse/restore` afterwards.
