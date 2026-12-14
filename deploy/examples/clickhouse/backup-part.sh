# Backup command: runs once per changed day. oap-backup replaces {PART_ID}
# with the day (YYYYMMDD, the partition id). stdout is the backup, a tar of
#   table.sql                      SHOW CREATE TABLE
#   store/<xxx>/<uuid>/<part>/     the day's data parts
#
# FREEZE hard-links the data parts into shadow/<name>: it is immediate, takes
# no extra space and does not block the table. This script runs in a pod of
# its own, which has the volume of the ClickHouse pod mounted, so it reads
# them from the local disk. They are removed at the end.
set -eu

host=clickhouse.db.svc.cluster.local
database=app
table=events

ch() { clickhouse-client --host "$host" --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"; }

name=oap_backup_${table}_{PART_ID}
shadow=/var/lib/clickhouse/shadow/$name

rm -rf "$shadow" # left behind if an earlier backup was killed
trap 'rm -rf "$shadow"' EXIT
trap 'exit 1' HUP INT TERM

# Only the backup may go to stdout.
ch --query "ALTER TABLE $database.$table FREEZE PARTITION ID '{PART_ID}' WITH NAME '$name'" >&2
if [ ! -d "$shadow/store" ]; then
  echo "day {PART_ID}: no frozen data in $shadow (partition dropped, or its data is on another disk?)" >&2
  exit 1
fi
ch --query "SHOW CREATE TABLE $database.$table FORMAT TSVRaw" > "$shadow/table.sql"

tar -cf - -C "$shadow" .
