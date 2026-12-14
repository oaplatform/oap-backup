# oap-backup

Kubernetes service that backs up pods which opt in through `oap/backup-*`
annotations. Each pod sets its **own schedule** (cron) in an annotation. On
that schedule oap-backup starts a short-lived pod next to the source pod, with
the same volumes and environment. One container of it runs the backup command;
the other one optionally compresses the output (gzip or zstd) and streams it
to **FTP** or **S3-compatible** storage, without storing it locally. Only the
newest *N* files are kept. oap-backup never executes anything in your pods, and
the data does not pass through the Kubernetes API.

It replaces the Airflow DAG `system_backup` (`ml-orchestrator/dags/system_backup_dag.py`),
keeping its logic and lifting the fixed `@hourly` / `@daily` limitation. See
[Migration from the Airflow DAG](#migration-from-the-airflow-dag).

## How it works

oap-backup runs as a single-replica Deployment.

1. **Discovery.** Every `--refresh` (60s) it lists pods in all namespaces (or
   only `--namespace`). It considers pods that have the `oap/backup-command`
   annotation, are in phase `Running` and are not being deleted.
2. **Scheduling.** Each valid pod gets one cron entry with its own
   `oap/backup-schedule`. When the pod's annotations change, its entry is
   replaced. When the pod disappears, or its annotations are removed or become
   invalid, the entry is removed. All of this happens without a restart.
3. **Backup run** (per pod, when its schedule fires):
   1. *prebackup*: oap-backup creates the pod `<pod>-backup-helper` (see
      [Backup pods](#backup-pods)) and waits until its containers have started
      (`--helper_timeout`).
   2. *backup*: the pod runs `sh -c "<oap/backup-command>"`. stdout is the backup
      stream and stderr is logged line by line. stdout is compressed if `oap/backup-compression` says so (see
      [Compression](#compression)) and uploaded while the command runs, as
      `<storage root>/<oap/backup-file-folder>/backup-<YYYYMMDDHHMMSS><ext>[.gz|.zst]`
      (UTC timestamp). The file gets this name only after the command has
      exited with 0 and its whole output has arrived (see
      [Streaming](#streaming)). Each attempt is limited by `--backup_timeout`.
      A failed attempt is retried `--retries` times, `--retry_delay` apart.
   3. *postbackup*: the backup pod is always deleted, including after a failure
      or a timeout.
   4. *prune*: runs after every run, even a failed one, as in the DAG. See
      [Retention](#retention).
4. **Concurrency.** At most `--max_concurrent` backups run at once. A pod
   whose previous backup is still running is skipped for that tick, with a
   warning.

On startup, backup pods left over from a previous process (label
`app.kubernetes.io/managed-by=oap-backup`) are deleted. On `SIGTERM`, no new
backups start. Running backups get `--shutdown_timeout` to finish, then they
are cancelled and their pods deleted; an upload gets 30 seconds to remove what
it has already sent.

### Streaming

Nothing is written to a local disk, so the size of a backup is not limited by
the backup pod. It also means:

- **The storage sets the pace.** If it is slower than the backup command, the
  command waits whenever it writes. A database keeps its dump transaction,
  snapshot or oplog window open for that time.
- **A cut-off dump is never stored under a backup name.** The end of the
  output alone does not count: the command must also report that it has exited
  with 0. If it is killed, the attempt fails ("the command did not report its
  exit code").
- If the upload fails, the command is stopped, and the attempt fails with the
  error of the upload.

## Annotations

Set on the **Pod**. With a Deployment or StatefulSet, put them in
`spec.template.metadata.annotations`.

| Annotation | Required | Description |
|---|---|---|
| `oap/backup-command` | **yes** | Shell command whose **stdout** is the backup, run as `sh -c "<command>"`. Its presence opts the pod in. Instead of it you can use `oap/backup-command-configmap` or `oap/backup-command-secret`: see [Scripts in a ConfigMap or Secret](#scripts-in-a-configmap-or-secret). |
| `oap/backup-schedule` | no | The pod's own schedule (see [Schedule syntax](#schedule-syntax)). Default: `--default_schedule` (`@daily`). |
| `oap/backup-file-folder` | **yes** | Folder under the storage root, e.g. `db/postgres`. Leading/trailing `/` are ignored; `.` and `..` segments are rejected. |
| `oap/backup-file-extension` | **yes** | File extension, e.g. `.sql`, `.archive.gz`. With `oap/backup-compression` `gzip` or `zstd`, `.gz` or `.zst` is appended, unless the extension already ends in `.gz` or `.zst`. |
| `oap/backup-compression` | no | `none`, `gzip` or `zstd`: how oap-backup compresses the output. Default: `none` (stored as is). See [Compression](#compression). |
| `oap/backup-compression-level` | no | Integer: `1`–`9` for gzip, `1`–`22` for zstd. Default: the codec's default level. Not allowed with `none`. |
| `oap/backup-retention-keep-last` | **yes** | Integer ≥ 1: how many newest backups to keep in the folder. |
| `oap/backup-container` | no | Container whose volume mounts and environment the [backup pod](#backup-pods) gets. Must exist in the pod spec. Default: the first container. |
| `oap/backup-external-container-image` | **yes** | Image that the command runs with, in a [pod of its own](#backup-pods). It needs `sh` and the tools of the command. Often it is the image of the source container. |
| `oap/backup-mode` | no | Only `sidecar`, which is also the default. Not needed any more; `exec` is [no longer supported](#migration-from-exec-mode). |
| `oap/backup-parts` | no | `true` enables [partitioned backups](#partitioned-backups). Default: `false`. |
| `oap/backup-parts-command` | with parts | Shell command that prints the list of parts. Or `oap/backup-parts-command-configmap` / `-secret`. |
| `oap/backup-command-configmap`, `oap/backup-command-secret` | no | Name of a ConfigMap / Secret in the pod's namespace that holds the backup command as a script. Replaces `oap/backup-command`. |
| `oap/backup-command-field` | with the two above | Field of that ConfigMap / Secret that holds the script. |
| `oap/backup-parts-command-configmap`, `oap/backup-parts-command-secret`, `oap/backup-parts-command-field` | no | The same for the parts command. |

If a pod's annotations are invalid (missing required key, bad cron, unknown
container, ...), oap-backup logs a warning naming the pod and the problem, and
skips that pod. The warning is logged once and repeated only if the error
changes. Other pods are not affected. `oap_backup_invalid_targets` counts such
pods.

### Schedule syntax

Standard cron syntax:

| Value | Meaning |
|---|---|
| `30 1 * * *` | 5 fields: minute hour day-of-month month day-of-week. Every day at 01:30. |
| `0 */6 * * *` | every 6 hours, on the hour |
| `*/15 * * * *` | every 15 minutes |
| `0 3 * * 1-5` | 03:00 on weekdays |
| `@hourly`, `@daily` (= `@midnight`), `@weekly`, `@monthly`, `@yearly` | 00 min / 00:00 / Sunday 00:00 / 1st 00:00 / Jan 1st 00:00 |
| `@every 6h`, `@every 90m` | fixed interval, counted from when the entry was (re)scheduled |
| `CRON_TZ=Europe/Kyiv 15 3 * * *` | 03:15 Kyiv time (prefix works with any of the above) |

Schedules without a `CRON_TZ=` (or `TZ=`) prefix use `--timezone` (default
`UTC`). Time zone data is built into the binary.

> `@every` restarts its interval whenever the entry is rescheduled, which
> happens when oap-backup restarts or the pod is recreated. For backups that
> must run at a fixed time of day, use a cron expression.

### Example

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: postgres
  namespace: db
spec:
  template:
    metadata:
      annotations:
        oap/backup-external-container-image: "postgres:17"
        # Runs in a pod of its own: connect over the network.
        oap/backup-command: 'PGPASSWORD="$POSTGRES_PASSWORD" pg_dumpall -h postgres-0.postgres.db.svc -U postgres'
        oap/backup-schedule: "0 */6 * * *"
        oap/backup-file-folder: "db/postgres"
        oap/backup-file-extension: ".sql"
        oap/backup-compression: "gzip"
        oap/backup-retention-keep-last: "8"
        oap/backup-container: "postgres"
    # ...
```

More examples are in [`deploy/examples/`](deploy/examples). Complete ones, with
scripts and restore steps: [ClickHouse by day](deploy/examples/clickhouse),
[MongoDB](deploy/examples/mongo).

### Compression

| `oap/backup-compression` | Suffix | `oap/backup-compression-level` | Default level |
|---|---|---|---|
| `none` (default) | — | not allowed | — |
| `gzip` | `.gz` | `1` (fastest) – `9` (smallest) | `6` |
| `zstd` | `.zst` | `1` (fastest) – `22` (smallest) | `3` |

- Without `oap/backup-compression`, or with `none`, the command output is
  stored byte for byte as `backup-<timestamp><ext>`. Plain-text dumps (SQL)
  usually shrink several times with `gzip` or `zstd`, so set one of them
  unless the command already compresses.
- `oap/backup-compression-level` together with `none` makes the pod invalid,
  so that a forgotten codec does not go unnoticed.
- If `oap/backup-file-extension` already ends in `.gz` or `.zst`, the command
  compresses its own output. It is stored as is, and both annotations are
  ignored.
- High zstd levels are slow and need much memory in the upload container:
  about 4 MiB at level `3`, 25 MiB at `10`, 90 MiB at `19`, 200 MiB at `20` and
  850 MiB at `22`.
- You can change the codec at any time. Backups made with another codec,
  or with none, stay in the folder and count towards
  `oap/backup-retention-keep-last` together with the new ones.
- To restore: `gunzip -c backup-….sql.gz` or `zstd -dc backup-….sql.zst`.

Typical commands:

| Database | `oap/backup-command` | `oap/backup-file-extension` |
|---|---|---|
| PostgreSQL | `PGPASSWORD="$POSTGRES_PASSWORD" pg_dumpall -h <host> -U postgres` | `.sql` |
| MySQL / MariaDB | `mysqldump -h <host> -uroot -p"$MYSQL_ROOT_PASSWORD" --all-databases --single-transaction` | `.sql` |
| MongoDB | `mongodump --host=<host> --archive --gzip` | `.archive.gz` |
| Redis | `redis-cli -h <host> --rdb /tmp/dump.rdb >/dev/null && cat /tmp/dump.rdb` | `.rdb` |
| Files | `tar -czf - -C /data .` | `.tar.gz` |

The command runs through `sh -c` in the [backup pod](#backup-pods), which has the
environment variables of the source container (e.g. passwords). `<host>` is the
DNS name of the source pod or its Service: `localhost` and Unix sockets do not
lead to the database.

## Scripts in a ConfigMap or Secret

Instead of writing a command into the annotation, you can keep it as a script
in a ConfigMap or a Secret of the pod's namespace. This works for both
commands:

| Inline | From a ConfigMap | From a Secret | Field (required with a ConfigMap or Secret) |
|---|---|---|---|
| `oap/backup-command` | `oap/backup-command-configmap` | `oap/backup-command-secret` | `oap/backup-command-field` |
| `oap/backup-parts-command` | `oap/backup-parts-command-configmap` | `oap/backup-parts-command-secret` | `oap/backup-parts-command-field` |

```yaml
annotations:
  oap/backup-command-configmap: "pg-backup-scripts"   # name of the ConfigMap
  oap/backup-command-field: "backup.sh"               # field that holds the script
  oap/backup-file-folder: "db/postgres"
  # ...
```

- The `-configmap` / `-secret` annotation is the object's **name**; the
  `-field` annotation is the **field** (key) in its data. Both are required.
- Use exactly one of the three forms per command. Two forms at once, a
  reference without `-field`, or `-field` without a reference make the pod
  invalid (see `oap-backup list`).
- Any of `oap/backup-command`, `oap/backup-command-configmap` and
  `oap/backup-command-secret` opts the pod in.
- The script runs like an inline command, with `sh`, and its stdout is the
  backup. In a [partitioned backup](#partitioned-backups) every
  `{PART_ID}` in the backup script is replaced by the part id, and the script
  must contain it.
- **The script is read when a backup starts** (again for every retry), not
  when pods are scanned. An edited ConfigMap or Secret is used by the next
  backup; no restart or `refresh` is needed.
- So some errors only show when the backup runs, as a failed run (`oap-backup
  run --wait`, `status`, the log, `oap_backup_runs_total{result="failure"}`).
  If the object or the field does not exist, the backup pod does not start, and
  the error has the reason. A script that is empty fails too, and so does a
  partitioned backup script without `{PART_ID}`.
- **The content of a script is never shown**: `list`, `describe`, `status`,
  the API and the logs show the reference, e.g. `secret pg-secret/dump.sh`.
  Inline commands are shown as before. What the script itself writes to
  stderr is still logged.
- oap-backup does not read the script: Kubernetes mounts it into the backup pod.
  So oap-backup needs no permission on ConfigMaps or Secrets for this.

See [`deploy/examples/script-configmap.yaml`](deploy/examples/script-configmap.yaml).

## Backup pods

Every backup runs in a pod of its own, `<pod>-backup-helper`, in the namespace
of the source pod. It has two containers:

| Container | Image | Does |
|---|---|---|
| `backup-helper` | `oap/backup-external-container-image` | runs `oap/backup-command` and writes its stdout to a named pipe |
| `oap-backup-upload` | `--sidecar_image` | reads the pipe, compresses, uploads directly to FTP / S3 |

The pod:

- has the same `volumes` as the source pod and, in `backup-helper`, the same
  `volumeMounts` (same paths) as the target container;
- has the target container's `env` and `envFrom`, so the command sees the
  same variables (passwords, hosts, ...) as in the pod itself. Values from
  `fieldRef` describe the backup pod, e.g. `metadata.name` is
  `<pod>-backup-helper`. A `resourceFieldRef` to another container is
  dropped;
- is pinned to the source pod's node (`nodeName`) and copies its
  `tolerations`, `imagePullSecrets` and pod `securityContext` (user, group);
- gets no service account token (`automountServiceAccountToken: false`);
- is labelled `app.kubernetes.io/managed-by=oap-backup`;
- is deleted immediately after every attempt, and replaced if a stale one
  exists.

It is a new pod, so the command reaches a database over the network or through a
volume, not on `localhost`.

### Local data and PersistentVolumeClaims

A command that reads the files of the source pod, e.g. `tar` or a script that
freezes a ClickHouse partition, finds them at the same path. No annotation is
needed:

- A `PersistentVolumeClaim` of the source pod, also from
  `volumeClaimTemplates`, is mounted as it is. Both pods are on the same node,
  so `ReadWriteOnce` is enough. `ReadWriteOncePod` is **not**: it allows only one
  pod, and the backup pod does not start.
- Local PVs and `hostPath` volumes lead to the same data.
- For a generic `ephemeral` volume the existing PVC of the source pod
  (`<pod>-<volume>`) is used, so no new one is provisioned.
- `emptyDir` volumes are **not** shared: the backup pod gets a new, empty one.
- Mounts are writable unless they are read-only in the source pod, so a command
  can create temporary files there. It must remove them itself.

See [`deploy/examples/clickhouse`](deploy/examples/clickhouse).

### Requirements

- The service must run with `--sidecar_image`, the oap-backup image. Use the
  version the service runs; it must be pullable in the pod's namespace (the
  source pod's `imagePullSecrets` are used).
- The namespace must be able to reach the storage (NetworkPolicy, DNS).
- **Storage credentials**: for every attempt oap-backup creates a Secret with
  them in the pod's namespace. The backup pod owns it, so Kubernetes deletes
  it together with the pod. Only the upload container gets it. While the
  backup runs, everybody who may read Secrets in that namespace, or exec into
  the pod, can read the credentials.
- With S3, `$S3_ACCESS_KEY` and `$S3_SECRET_KEY` are required: the pod does
  not have oap-backup's IAM role.

### If the pod does not start

If the containers have not started within `--helper_timeout`, the attempt
fails with the reason: an unsatisfied `PodScheduled` condition, the
container's waiting state and the newest `Warning` event of the pod
(needs `list` on `events`), e.g.

```
sidecar pod clickhouse-0-backup-helper did not start within 2m0s (last phase="Pending";
PodInitializing; FailedMount: MountVolume.SetUp failed for volume "initdb" : configmap
"clickhouse-initdb" not found): context deadline exceeded
```

A common cause is a ConfigMap or Secret volume of the source pod that no
longer exists: the source pod keeps running, but no new pod with that volume
(the backup pod, or the source pod after a restart) can start.

## Partitioned backups

For data that consists of independent parts (table partitions, per-tenant
databases, directories), `oap/backup-parts: "true"` backs up only the parts
that changed since their last backup. Each part has its own folder:

```
<storage root>/<oap/backup-file-folder>/<part>/backup-<YYYYMMDDHHMMSS><ext>[.gz|.zst]
```

One run:

1. oap-backup reads the part folders from the storage. For each one it takes
   the timestamp of the newest backup file.
2. It creates one [backup pod](#backup-pods) for the whole run, with this state
   in the environment of the parts command:

   | Variable | Value |
   |---|---|
   | `PART_COUNT` | number of parts on the storage |
   | `PART<X>_ID` | part id, `X` = `0` … `PART_COUNT - 1` |
   | `PART<X>_MT` | timestamp of its newest backup (`YYYYMMDDHHMMSS`, UTC); empty if the folder has no backup |

3. `backup-helper` runs `oap/backup-parts-command`. The command
   prints one line per part that **exists now**:

   ```
   <part>=<YYYYMMDDHHMMSS>   # new, or modified after PART<X>_MT: back it up
   <part>=SKIP               # not modified: nothing to do
   ```

   The timestamp is the part's modification time in UTC. Blank lines and `#`
   comments are ignored. A stored part that is not printed no longer exists
   and is not backed up. stderr is logged.
4. `oap-backup-upload` reads the list. For every part with a timestamp, in the
   printed order, it has `backup-helper` run `oap/backup-command` with every
   `{PART_ID}` replaced by the part id. The output is handled like any other backup (see
   [Compression](#compression)) and uploaded as
   `<part>/backup-<that timestamp><ext>[.gz|.zst]`. So the next run gets exactly
   this timestamp back in `PART<X>_MT`.
5. Retention runs for every part folder (see [Retention](#retention)).

Rules:

- `{PART_ID}` is **required** in `oap/backup-command`. Without it the pod is
  invalid and skipped.
- A part id may contain letters, digits, `.`, `_` and `-`, and must start
  with a letter or digit. It is used as a folder name and inside the shell
  command.
- If the parts command fails or prints an invalid line, the attempt fails and
  no part is backed up.
- A failed part does not stop the other parts, but the attempt counts as
  failed and is retried (`--retries`). A retry starts again from step 1 in a
  new pod, so parts that were already uploaded come back in
  `PART<X>_MT` and the parts command answers `SKIP` for them.
- `--backup_timeout` applies to step 1, to the parts command and to each part
  backup separately; the whole run has no limit. If the command of a part does
  not end even after its timeout, the attempt ends without the remaining parts.
- The parts of one pod are backed up one after another, in the same container:
  files in `/tmp` are still there for the next part, shell variables are not.

See [`deploy/examples/parts.yaml`](deploy/examples/parts.yaml) and
[`deploy/examples/clickhouse`](deploy/examples/clickhouse).

## Storage

Select it with `--storage=ftp` or `--storage=s3`. Files are stored as
`<root>/<oap/backup-file-folder>/backup-<YYYYMMDDHHMMSS><suffix>`, or, for
[partitioned backups](#partitioned-backups), as
`<root>/<oap/backup-file-folder>/<part>/backup-<YYYYMMDDHHMMSS><suffix>`.

- **FTP**: the root is `--ftp_folder` (default `/`). The path is absolute on
  the server, so on servers that do not chroot users, point it at a writable
  directory. Missing directories are created. A file is uploaded as
  `<name>.tmp` and renamed to `<name>` when it is complete, so a file with a
  backup name is always whole. The FTP user needs the right to rename
  (and to delete, also for retention). Each operation uses its own
  connection (passive mode). `--ftp_tls` enables explicit TLS (`AUTH TLS`),
  with TLS session reuse for data connections. The password is read from
  `$FTP_PASSWORD`.
- **S3**: any S3-compatible service (AWS S3, MinIO, Ceph RGW, SeaweedFS,
  Hetzner, Wasabi, ...). Object keys are `<s3_prefix>/<folder>/<file>`. The
  bucket must already exist. Keys are read from `$S3_ACCESS_KEY` /
  `$S3_SECRET_KEY`; both are required, because the backup pods do not have
  oap-backup's IAM role. The size of a backup is not known in advance,
  so it is sent as a multipart upload, which becomes visible only when it is
  complete. Every running upload keeps one part (`--s3_part_size`, 64 MiB) in
  memory. A file can have 10000 parts, so it can have up to 625 GiB; raise
  the part size for larger ones. Besides reading, writing, listing and
  deleting objects, the key needs `s3:AbortMultipartUpload` and
  `s3:ListBucketMultipartUploads`.

### Interrupted uploads

A failed or cancelled upload removes what it has sent. If it cannot, because
the backup pod was killed or the storage was unreachable, a `.tmp` file (FTP) or an
unfinished multipart upload (S3) stays behind. The retention run of that
folder deletes it, with a warning in the log, once it is older than
`--stale_upload_age` (default `48h`). Younger ones are kept, because the upload
may still be running; `describe` shows such `.tmp` files as unfinished.
`--stale_upload_age` must be longer than `--backup_timeout`, otherwise the
service does not start.

- If the FTP server does not report the time of a `.tmp` file, the file is kept,
  with a warning: delete it yourself.
- If the S3 key may not list multipart uploads, oap-backup logs a warning and
  the backup is not affected. Unfinished uploads are not visible as objects
  but are billed. A bucket lifecycle rule (`AbortIncompleteMultipartUpload`)
  is a good second safety net.
- MinIO does not list unfinished uploads by folder, so oap-backup cannot find
  them there. MinIO removes them itself, by default after 24 hours.

### Retention

After each run, for `<root>/<folder>`, the same way as the DAG's pruner:

1. every file whose name does **not** end with a suffix of the target is
   deleted. The suffixes are `<ext>`, `<ext>.gz` and `<ext>.zst`, whichever
   codec is selected now, or only `<ext>` if it already ends in `.gz` or
   `.zst`. `.tmp` files are an exception: see
   [Interrupted uploads](#interrupted-uploads);
2. the remaining files are sorted by name (the fixed-width timestamp makes
   this chronological) and the oldest are deleted until
   `oap/backup-retention-keep-last` remain.

A missing folder is not an error. **Give every pod its own folder** and keep
nothing else in it: foreign files there are deleted.

For [partitioned backups](#partitioned-backups) the same two steps run for
every part folder `<root>/<folder>/<part>`, including parts that no longer
exist. A part folder that ends up empty is removed. Retention counts files, so
a part that no longer exists keeps its last `oap/backup-retention-keep-last`
backups until you delete them. Files directly in `<root>/<folder>` and
folders whose name is not a valid part id are not touched.

## Flags

These are the flags of the service. `oap-backup --help` prints them too.

| Flag | Default | Description |
|---|---|---|
| `--refresh` | `60s` | How often pods are re-listed and schedules reconciled. |
| `--namespace` | *(all)* | Only discover pods in this namespace. |
| `--default_schedule` | `@daily` | Schedule for pods without `oap/backup-schedule`. |
| `--timezone` | `UTC` | Default time zone of schedules (IANA name). |
| `--max_concurrent` | `2` | Maximum number of backups running at the same time. |
| `--retries` | `2` | Retries of a failed backup. |
| `--retry_delay` | `5m` | Delay between retries. |
| `--backup_timeout` | `1h` | Timeout of one attempt (backup pod, backup command and upload). Also bounds pruning. With `oap/backup-parts`: of listing the parts, and of each part backup. |
| `--stale_upload_age` | `48h` | Delete [interrupted uploads](#interrupted-uploads) older than this. Must be longer than `--backup_timeout`. |
| `--helper_timeout` | `2m` | How long to wait for the containers of a [backup pod](#backup-pods) to start. |
| `--sidecar_image` | — | **Required.** oap-backup image for the upload container of the [backup pods](#backup-pods), normally the image of the service itself. |
| `--shutdown_timeout` | `30s` | On `SIGTERM`, how long running backups may finish before they are cancelled. Keep it below `terminationGracePeriodSeconds`. |
| `--storage` | `ftp` | `ftp` or `s3`. |
| `--ftp_addr` | — | FTP `host:port` (required for ftp). |
| `--ftp_user` | `anonymous` | FTP user. |
| `--ftp_folder` | `/` | FTP root folder for backups. |
| `--ftp_tls` | `false` | Explicit FTPS (`AUTH TLS`). |
| `--ftp_timeout` | `30s` | FTP dial timeout. |
| `--s3_endpoint` | — | S3 endpoint `host[:port]` (required for s3), e.g. `s3.eu-central-1.amazonaws.com`. |
| `--s3_bucket` | — | Bucket (required for s3). |
| `--s3_prefix` | — | Key prefix (root folder). |
| `--s3_region` | — | Region (optional). |
| `--s3_insecure` | `false` | Plain HTTP instead of HTTPS. |
| `--s3_part_size` | `64` | Part size of uploads in MiB (5–5120). Every running upload keeps one part in memory, and a file can have 10000 parts. |
| `--metrics_port` | `9090` | Port of the HTTP server. |
| `--loglevel` | `info` | `debug`, `info`, `warn`, `error`. |

| Env var | Used for |
|---|---|
| `FTP_PASSWORD` | FTP password |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | S3 static credentials (required for s3) |

Secrets are read only from the environment, never from flags.

## CLI

The same binary is also a command-line client of the running service. It is
in the image, so the simplest way to use it is `kubectl exec`:

```sh
alias oapb='kubectl -n oap-backup exec deploy/oap-backup -- /oap-backup'

oapb list                          # backups that oap-backup detected
oapb describe db/postgres-0        # everything about one backup
oapb status                        # what is running now
oapb refresh                       # rescan the pods now
oapb run db/postgres-0 --wait      # back up this pod now
```

| Command | Description |
|---|---|
| `list [-o table\|json]` | Every pod with `oap/backup-command`: status (`scheduled` / `running`), mode (`single` / `parts`), schedule, time to the next run, result of the last run, folder. Pods skipped because of invalid annotations are listed below, with the error. |
| `status [--lines <n>] [-o table\|json]` | What oap-backup is doing now: how many pods are scheduled, invalid and being backed up, the next scheduled run, and the pods whose last run failed. For every backup in progress: whether it is running (and for how long) or queued for a free slot (`--max_concurrent`), what triggered it, how much data it has already sent to the backup storage, its settings, the previous run, and the last `--lines` (15) lines of its log. `--lines 0` hides the log. |
| `describe <namespace>/<pod> [-o table\|json]` | The parsed annotations, next run, last run (trigger, start, duration, uploaded files and size, error), and the storage: every file in the backup folder with its backup time and size, newest first. For [partitioned backups](#partitioned-backups): the same for every part folder. Files that the next retention run deletes are marked, and so are unfinished uploads. |
| `refresh [-o table\|json]` | Rescan the pods now, without waiting for the next periodic scan (`--refresh`, 60s), and print the same list as `list`. Use it right after you changed a pod's `oap/backup-*` annotations. It fails if the Kubernetes API cannot be reached; the current schedules are then kept. |
| `run <namespace>/<pod> [--wait] [--timeout <duration>]` | Start a backup of the pod now. It fails if the pod is not scheduled or its backup is already running. |
| `run --all [--wait] [--timeout <duration>]` | Start a backup of every scheduled pod that is not running one. |
| `help`, `-h`, `--help` | Print the help: the commands, and how to start the service with all its flags. Running the binary with no arguments prints it too, and exits with `2`. |

- `--wait` follows the started backups: it prints the service's log lines
  of these backups as they appear (backup pod, backup command and its
  stderr, uploaded file, retries, pruned files), then each result. If the
  backup stays silent for 30s, it prints that it is still running. With
  several backups (`--all`) every line starts with `[<namespace>/<pod>]`.
  `--timeout` (e.g. `30m`) limits the wait. The backup itself keeps running
  when the wait times out or the CLI is interrupted.
- Without `--wait`, `run` only starts the backup and returns.
- Exit codes: `0` success; `1` the request failed, the backup failed
  (`--wait`) or the wait timed out; `2` wrong usage.
- The CLI talks to the service over HTTP: `--server <url>`, else
  `$OAP_BACKUP_SERVER`, else `http://localhost:9090`. The default works inside
  the oap-backup pod. From your machine, use
  `kubectl -n oap-backup port-forward svc/oap-backup 9090:9090`, or run the
  image: `docker run --rm --network host oap-backup list`.
- `Uploaded` in `status` is what the running backup has sent to the storage
  so far, after compression. A compressor and, with S3, the part size
  (`--s3_part_size`) hold data back, so it grows in steps and can stay at
  `0 B` for a while.
  For a partitioned backup it is the total of all parts, with the number of
  finished files. A retry uploads again, so it starts from zero.
- "Last run" is kept in memory: it is empty after oap-backup restarts, and
  only covers runs since then. The files on the storage are always read live.
- Without a subcommand, the binary runs the service.

```
$ oapb list
TARGET          STATUS     MODE    SCHEDULE     NEXT RUN  LAST RUN       FOLDER
app/tenants-0   scheduled  parts   0 */6 * * *  in 2h14m  ok 3h45m ago   app/tenants
db/postgres-0   running    single  0 */6 * * *  in 2h14m  failed 6h ago  db/postgres

INVALID (skipped)  ERROR
db/mongo-0         missing required annotation oap/backup-file-folder

$ oapb status
Backups:   2 scheduled, 1 invalid, 1 in progress
Next run:  app/tenants-0 in 2h14m (schedule 0 */6 * * *)

Backup in progress: db/postgres-0
  State:         running for 31s
  Trigger:       manual, at 2026-11-24 12:00:00 UTC
  Uploaded:      300.0 MiB
  Mode:          single
  Container:     postgres
  Image:         postgres:17
  Command:       pg_dumpall -h postgres-0.postgres.db.svc -U postgres
  Folder:        db/postgres
  Compression:   zstd (level 19)
  Previous run:  ok, 6h0m ago (schedule, started 2026-11-24 06:00:00 UTC, took 41s, uploaded 1 file, 117.7 MiB)
  Log:
    12:00:00 INFO  backup triggered trigger=manual
    12:00:00 INFO  running backup command folder=db/postgres image=postgres:17 command="pg_dumpall -h postgres-0.postgres.db.svc -U postgres" dir=db/postgres file=backup-20261124120000.sql.zst
    12:00:31 INFO  backup command stderr folder=db/postgres pod=postgres-0-backup-helper line="pg_dumpall: dumping database \"app\""

$ oapb run db/postgres-0 --wait
started backup of db/postgres-0
  12:00:00 INFO  backup triggered trigger=manual
  12:00:00 INFO  running backup command folder=db/postgres image=postgres:17 command="pg_dumpall -h postgres-0.postgres.db.svc -U postgres" dir=db/postgres file=backup-20261124120000.sql.zst
  12:00:31 INFO  backup command stderr folder=db/postgres pod=postgres-0-backup-helper line="pg_dumpall: dumping database \"app\""
  12:00:41 INFO  deleted sidecar pod folder=db/postgres helper_pod=postgres-0-backup-helper
  12:00:42 INFO  backup complete folder=db/postgres file=backup-20261124120000.sql.zst size="118.4 MiB" location=s3://backups/prod/db/postgres/backup-20261124120000.sql.zst duration=42s
  12:00:42 INFO  pruned file folder=db/postgres file=backup-20261122120000.sql.zst reason=retention_keep_last=8
  12:00:42 INFO  prune complete folder=db/postgres deleted=1 kept=8
db/postgres-0: ok in 42s, 1 file, 118.4 MiB uploaded

$ oapb describe db/postgres-0
Target:       db/postgres-0
Status:       scheduled
Mode:         single
Container:    postgres
Image:        postgres:17
Command:      pg_dumpall -h postgres-0.postgres.db.svc -U postgres
Schedule:     0 */6 * * *
Next run:     2026-11-24 18:00:00 UTC (in 2h14m)
Folder:       db/postgres
Extension:    .sql
Compression:  zstd (level 19)
Keep last:    8
Last run:     ok, 3h45m ago (schedule, started 2026-11-24 12:00:00 UTC, took 42s, uploaded 1 file, 118.4 MiB)
Storage:      s3://backups/prod (endpoint s3.example.com)

db/postgres: 2 backups, 236.1 MiB, newest 2026-11-24 12:00:00 UTC
  FILE                           BACKUP TIME              SIZE       NOTE
  backup-20261124120000.sql.zst  2026-11-24 12:00:00 UTC  118.4 MiB
  backup-20261124060000.sql.zst  2026-11-24 06:00:00 UTC  117.7 MiB
```

## HTTP endpoints

Served on `--metrics_port` (9090):

| Endpoint | Description |
|---|---|
| `GET /metrics` | Prometheus metrics. |
| `GET /healthz` | Liveness/readiness, returns `ok`. |
| `GET /targets` | `{"targets": [...], "invalid": [...]}`. `targets`: scheduled pods with parsed annotations, `next_run`, `running`, `current_run` (trigger, `triggered`, `started`, and `progress` with `uploaded_bytes` and `files_uploaded`; while a backup is in progress) and `last_run`. `invalid`: pods skipped because of their annotations, with the error. |
| `GET /targets/<namespace>/<pod>` | One scheduled pod, as in `/targets`, plus `storage`: its location and the files of the backup folder (or of every part folder). If the storage cannot be read, `storage.error` is set. `404` if the pod is not scheduled. |
| `POST /run?target=<namespace>/<pod>` | Start a backup of one pod now (replaces the DAG's `force` param). Returns `202 {"started": [...]}`, `404` if the pod is not scheduled, or `409` if its backup is already running. |
| `POST /run` | Start a backup of **every** scheduled pod that is not running one. |
| `GET /targets/<namespace>/<pod>/log?after=<cursor>` | Recent log lines of one pod's backups (kept in memory, the newest 2000 per pod, at the service's `--loglevel`): `{"lines": [{seq, time, level, text}], "next": <cursor>}`. Pass `next` as `after` to get only newer lines. `POST /run` returns the cursor of each started backup in `log_after`. |
| `POST /refresh` | Rescan the pods now and return the same body as `GET /targets`. `503` if the pods could not be listed. |

The [CLI](#cli) is a client of these endpoints. Errors are returned as
`{"error": "..."}`.

```sh
kubectl -n oap-backup port-forward svc/oap-backup 9090:9090
curl -s localhost:9090/targets
curl -s localhost:9090/targets/db/postgres-0
curl -s -X POST 'localhost:9090/run?target=db/postgres-0'
```

The API has no authentication. Do not expose the service outside the cluster.

## Metrics

Per-backup series are labelled `{namespace, folder}`. The folder stays the
same when a pod is recreated under a new name.

| Metric | Type | Description |
|---|---|---|
| `oap_backup_runs_total{namespace,folder,result}` | counter | Runs (after retries), `result` = `success` / `failure`. |
| `oap_backup_last_success_timestamp_seconds{namespace,folder}` | gauge | Unix time of the last successful backup. |
| `oap_backup_last_size_bytes{namespace,folder}` | gauge | Size of the last uploaded file. With `oap/backup-parts`: total size of the parts uploaded by the last successful run (`0` if nothing changed). |
| `oap_backup_last_duration_seconds{namespace,folder}` | gauge | Duration of the last run, including retries. |
| `oap_backup_pruned_files_total{namespace,folder}` | counter | Files deleted by retention. |
| `oap_backup_prune_failures_total{namespace,folder}` | counter | Failed prune runs. |
| `oap_backup_parts{namespace,folder,state}` | gauge | [Partitioned backups](#partitioned-backups): parts by `state`, as of the last parts listing. `changed` = to back up, `unchanged` = `SKIP`, `gone` = on the storage but no longer listed. |
| `oap_backup_part_backups_total{namespace,folder,result}` | counter | Backups of single parts, `result` = `success` / `failure`. Every attempt counts, so a retried part counts again. |
| `oap_backup_parts_stored{namespace,folder}` | gauge | Part folders on the storage after the last retention run. |
| `oap_backup_part_folders_pruned_total{namespace,folder}` | counter | Empty part folders removed by retention. |
| `oap_backup_targets` | gauge | Scheduled pods. |
| `oap_backup_invalid_targets` | gauge | Opted-in pods skipped due to invalid annotations. |

The part metrics are per pod, not per part: a `part` label would create one
series for every part. For a single part, use `oap-backup describe`.

Example alerts:

```yaml
- alert: BackupStale
  expr: time() - oap_backup_last_success_timestamp_seconds > 26 * 3600
  annotations:
    summary: "No successful backup of {{ $labels.namespace }}/{{ $labels.folder }} for 26h"
- alert: BackupFailing
  expr: increase(oap_backup_runs_total{result="failure"}[6h]) > 0
- alert: BackupInvalidAnnotations
  expr: oap_backup_invalid_targets > 0
- alert: BackupPartsFailing
  expr: increase(oap_backup_part_backups_total{result="failure"}[6h]) > 0
```

## Kubernetes

Manifests are in [`deploy/`](deploy):

```sh
kubectl apply -f deploy/rbac.yaml            # Namespace, ServiceAccount, ClusterRole(+Binding)
cp deploy/secret.example.yaml secret.yaml    # fill in FTP_PASSWORD / S3 keys
kubectl apply -f secret.yaml
kubectl apply -f deploy/deployment.yaml      # edit image and storage args first
```

Required permissions (ClusterRole, or a Role with `--namespace`):

| Resource | Verbs | Why |
|---|---|---|
| `pods` | `get`, `list`, `create`, `delete` | discovery, backup pods |
| `secrets` | `create` | pass the storage credentials to the [backup pod](#backup-pods) |
| `pods/log` | `get` | log and progress of the backup (optional) |
| `events` | `list` | why a backup pod did not start (optional; without it the error has no event reason) |

Deployment notes:

- **`replicas: 1` and `strategy: Recreate`.** There is no leader election, so
  every replica would run every backup.
- No volume is needed: backups are not stored locally. The image runs as UID
  65532 and works with `readOnlyRootFilesystem: true`.
- The service needs little memory. The upload container of every backup pod
  does the work: with S3 it keeps one part (`--s3_part_size`, 64 MiB) in memory,
  plus the buffers of the compressor (small for gzip and for zstd at its
  default level, up to hundreds of MiB for the highest zstd levels, see
  [Compression](#compression)).
- Set `terminationGracePeriodSeconds` above `--shutdown_timeout`.

## Migration from exec mode

Earlier versions ran the command with `pods/exec`, by default in the source pod
itself. This is gone. Before you update:

1. Start the service with `--sidecar_image=<its own image>`. With S3, set
   `$S3_ACCESS_KEY` and `$S3_SECRET_KEY`. Without them it does not start.
2. Add `oap/backup-external-container-image` to every pod that does not have it;
   until then the pod is invalid and **not backed up**. Usually it is the image
   of the source container. Connect to the database by its DNS name instead of
   `localhost` or a socket.
3. Remove `oap/backup-mode: exec`.
4. Nothing changes for pods with an external image, including those with
   `oap/backup-parts`, and for the files on the storage.
5. Update the role with `deploy/rbac.yaml`: `create` on `secrets` is now required,
   `get` on `pods/log` is recommended. `pods/exec` and `get` on `configmaps` and
   `secrets` are no longer used.

Afterwards `oap-backup list` shows the pods that are still invalid.

## Migration from the Airflow DAG

| DAG (`lightad.io/*`) | oap-backup (`oap/*`) |
|---|---|
| `lightad.io/backup-command` | `oap/backup-command` |
| `lightad.io/schedule` (`@hourly` / `@daily` only) | `oap/backup-schedule` (any cron, optional) |
| `lightad.io/file-folder` | `oap/backup-file-folder` |
| `lightad.io/file-extension` | `oap/backup-file-extension` |
| *(always gzip)* | `oap/backup-compression: gzip` |
| `lightad.io/retention-keep-last` | `oap/backup-retention-keep-last` |
| `lightad.io/container` | `oap/backup-container` |
| `lightad.io/external-container-image` | `oap/backup-external-container-image` (now required) |
| Airflow connection `backup` (ftp) + extra `backup_folder` | `--storage=ftp --ftp_addr --ftp_user --ftp_folder` + `$FTP_PASSWORD` |
| DAG param `force=true` | `POST /run` |

Behaviour differences:

- In the DAG, `@daily` meant "the hourly run between 01:30 and 02:30 UTC". In
  oap-backup, `@daily` means 00:00 in `--timezone`. Use `30 1 * * *` to keep
  the old time.
- An invalid pod is skipped with a warning. In the DAG it failed the whole run.
- The command always runs in a pod of its own, never in the source pod.
- Backup pods are pinned to the source pod's node and copy its tolerations,
  pull secrets and security context.
- `retention-keep-last` must be ≥ 1.

- The DAG always gzipped the output. oap-backup compresses only when asked:
  **add `oap/backup-compression: gzip` to every migrated pod** whose extension
  does not already end in `.gz`. Without it the backups are stored
  uncompressed, as `backup-<timestamp><ext>` instead of
  `backup-<timestamp><ext>.gz`.

With that annotation, file names and storage layout are unchanged, so
existing backups are pruned as before.

## Limitations

- One replica only (no leader election).
- Pods are identified by `<namespace>/<pod>`. If several pods share a
  `file-folder` (e.g. annotated StatefulSet replicas), each one backs up and
  prunes the same folder. Annotate one pod per folder.
- `emptyDir` content is not visible to backup pods.
- The backup command cannot run faster than the upload: see
  [Streaming](#streaming).
- With `oap/backup-parts`, the stored parts are passed as environment
  variables of the backup pod (two per part plus one). Thousands of parts
  work; hundreds of thousands exceed the size limit of a pod object.

## Docker

```sh
docker build --build-arg VERSION=<tag> -t oap-backup:<tag> .
```

The build also checks the format, runs clippy and all tests, and fails if one of
them does (`ci/build.sh`). It reports to TeamCity with service messages. Pass a
new `VERSION` in every TeamCity build: otherwise Docker may reuse the cached
checks, and the build shows no tests.

| Build argument | Default | Description |
|---|---|---|
| `VERSION` | `dev` | Names the build in the log. |
| `TARGET_CPU` | `x86-64` | `-C target-cpu` of the binary, e.g. `x86-64-v3` for Haswell and newer. Not used for arm64. |

An arm64 image is optional, and its build has not been tested to the end yet. On
an x86-64 machine the whole build is emulated: it takes hours and much memory.

```sh
docker buildx build --platform linux/arm64 -t oap-backup:<tag>-arm64 .
```

Outside a cluster, oap-backup uses `$KUBECONFIG` / `~/.kube/config`, which is
handy for local runs:

```sh
FTP_PASSWORD=... cargo run -- --sidecar_image=oap-backup:<tag> --ftp_addr=localhost:21 --ftp_user=backup --namespace=dev --loglevel=debug
```

## Logging

Structured logs (`key=value` text) go to stderr. Every backup line carries
`target=<namespace>/<pod>` and `folder=...`.

- `info`: startup configuration, schedule changes (with `next_run`), backup
  start and finish (file, size, location, duration), stderr of the backup
  command, backup pod lifecycle, pruned files.
- `warn`: invalid annotations, retries, skipped runs (previous run still
  going), interrupted uploads deleted by retention, unknown `--loglevel`.
- `error`: failed backups (after retries), failed pruning, pod listing
  failures, HTTP server errors.

## Development

```sh
cargo build
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The tests compare the output with `tests/golden`: pod manifests, log lines, CLI
tables, help texts and more, as the former Go version of oap-backup wrote them.

The storage tests are ignored by default, because they need real servers:

```sh
docker run -d --name ftp -p 2121:21 -p 21000-21010:21000-21010 -e USERS="one|1234" -e ADDRESS=localhost delfer/alpine-ftp-server
docker run -d --name s3 -p 8333:8333 chrislusf/seaweedfs server -s3 -dir=/data

OAP_TEST_FTP_ADDR=localhost:2121 OAP_TEST_FTP_USER=one OAP_TEST_FTP_PASSWORD=1234 OAP_TEST_FTP_FOLDER=/ftp/one/backups \
OAP_TEST_S3_ENDPOINT=localhost:8333 \
cargo test --test storage -- --ignored
```

In Git Bash on Windows, set `MSYS_NO_PATHCONV=1` first, or it rewrites `/data`
and `/ftp/...`.

The tests of the protocol between the two containers of a partitioned backup
(`tests/sidecar_loop.rs`) use named pipes and a real `sh`, so they run only on
Linux or macOS. On Windows, `docker build .` runs them with all the others.
