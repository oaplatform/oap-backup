# Parts command: one part per day. Prints one line per daily partition that
# has data now:
#   <YYYYMMDD>=<YYYYMMDDHHMMSS>   new, or modified after its last backup
#   <YYYYMMDD>=SKIP               not modified
# The second value is the newest modification time of the day's data parts
# (UTC). The days already on the storage come in PART_COUNT, PART<X>_ID and
# PART<X>_MT (timestamp of the newest backup).
set -eu

host=clickhouse.db.svc.cluster.local
database=app
table=events

ch() { clickhouse-client --host "$host" --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"; }

# stored_<day>=<timestamp of its newest backup>
i=0
while [ "$i" -lt "${PART_COUNT:-0}" ]; do
  eval "id=\$PART${i}_ID mt=\$PART${i}_MT"
  i=$((i + 1))
  case "$id" in *[!0-9]*) continue ;; esac # not a day
  eval "stored_$id=\$mt"
done

days=$(ch --query "
  SELECT partition_id, formatDateTime(max(modification_time), '%Y%m%d%H%i%S', 'UTC')
  FROM system.parts
  WHERE database = '$database' AND table = '$table' AND active
  GROUP BY partition_id
  ORDER BY partition_id
  FORMAT TSV")

while read -r id mt; do
  [ -n "$id" ] || continue # the table is empty
  eval "last=\${stored_$id:-}"
  if [ -n "$last" ] && [ "$mt" -le "$last" ]; then
    echo "$id=SKIP"
  else
    echo "$id=$mt"
  fi
done <<DAYS
$days
DAYS
