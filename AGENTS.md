# AGENTS.md

This file provides guidance to coding agents working with code in this repository.

## Status

Implemented. Single-binary Kubernetes backup service (Go port of the Airflow DAG
`ml-orchestrator/dags/system_backup_dag.py` + `dags/common/backup/*.py`), with a per-pod cron
schedule taken from the `oap/backup-schedule` annotation. Uses `k8s.io/client-go`,
`github.com/robfig/cron/v3`, `github.com/jlaffaye/ftp`, `github.com/minio/minio-go/v7`,
`github.com/klauspost/compress/zstd`,
`prometheus/client_golang`, stdlib `flag`/`log/slog`.

## Architecture

- `main.go` — dispatch: no arguments → help on stderr, exit 2; `help`/`-h`/`--help` → `writeHelp` (CLI commands + service flags from `config.Usage`); `list`/`describe`/`run`/`refresh`/`status` → `internal/cli`; `upload` → `sidecar.Main` (hidden: only for sidecar pods); anything else → `serve()`: flag parsing, logger, k8s client (in-cluster, kubeconfig fallback), storage factory, orphan helper-pod cleanup, HTTP server, signal-driven graceful shutdown.
- `internal/api` — HTTP API (`Server.Handler`): `/metrics`, `/healthz`, `GET /targets` (scheduled + invalid), `GET /targets/{namespace}/{pod}` (status + storage content via `backup.Runner.Inspect`), `POST /run` (404 unknown, 409 already running), `GET /targets/{namespace}/{pod}/log?after=` (lines from `runlog.Recorder`; `POST /run` returns the pre-trigger cursors in `log_after`), `POST /refresh` (`Manager.Reconcile` now, returns the target list; 503 if listing pods fails); response types shared with the CLI.
- `internal/cli` — `App.Run(args)`: `list`, `describe <ns>/<pod>`, `run <ns>/<pod>|--all [--wait]` (`--wait` streams the target's log lines, then the result), `refresh`, `status` (`status.go`: counts, next run, failed last runs, and for each backup in progress its state, settings and the tail of its log); thin HTTP client of the service (`--server` / `$OAP_BACKUP_SERVER` / `http://localhost:9090`), table or JSON output, exit codes 0/1/2. Tests run it against the real `api.Server` + `scheduler.Manager` with fakes.
- `internal/runlog` — `Recorder`: `slog.Handler` wrapper that also keeps, in memory, the newest 2000 lines of every record carrying the `target` attribute (per target, at most 1000 targets); `Cursor`/`Lines(after)` feed the log endpoint. Anything logged with `target=<ns>/<pod>` therefore shows up in `run --wait`.
- `internal/progress` — `Tracker`: bytes and files a running backup has sent to the storage (`StartUpload`/`AddUploaded`/`SetUploaded`/`FileDone`, `Reset` per attempt, nil-safe; the size is not known before the end); travels in the context (`NewContext`/`FromContext`) from `Runner.Run` to `backupTo`. The scheduler creates one per run and exposes its `Snapshot` as `CurrentRun.Progress` (`status` shows `Uploaded`).
- `internal/humanize` — `Bytes(n)`: sizes for people (`1.2 MiB`). Used by the CLI and by the backup log (`size="…"`); JSON fields and metrics stay exact bytes (`size_bytes`).
- `internal/config` — `Load(args, getenv)`: all flags + validation; secrets only from env (`FTP_PASSWORD`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`). `StorageFlags` is shared with the `upload` command; `StorageArgs`/`StorageSecrets` render the storage config for a sidecar pod (a new storage flag must be added to both).
- `internal/annotations` — `oap/backup-*` constants, pure `Parse(pod, defaultSchedule) (Target, ok, err)`, `ParseSchedule` (5-field cron + descriptors + `CRON_TZ=`), commands inline or as `Ref{Kind, Name, Field}` to a script in a ConfigMap/Secret (`oap/backup-command[-configmap|-secret]` + required `oap/backup-command-field`, same for `oap/backup-parts-command`; `Target.CommandFrom` / `PartsCommandFrom`, `CommandDisplay` never returns script content), `oap/backup-mode` (`Target.Mode`: `exec`/`sidecar`, `Sidecar()`; sidecar needs the external image and excludes parts), `Target` naming helpers (`Key`, `Precompressed`, `Codec`, `Suffix`, `Suffixes`, `IsBackupFile`, `FileName`, `Timestamp`, `PartFolder`), `ForPart(command, id)`, `ParsePartList` (output of `oap/backup-parts-command`: `<part>=<YYYYMMDDHHMMSS>` / `<part>=SKIP`).
- `internal/scheduler` — `Manager`: `Reconcile` lists pods every `--refresh` and keeps one cron entry per `<ns>/<pod>` (add/replace/remove, warn-once on invalid annotations); per-target "already running" guard + global semaphore; `Trigger` for `/run`; in-memory `CurrentRun` (while a backup is queued or running) and `LastRun` per target (`Target`, `Targets`), `Invalid` (skipped pods); optional `Check` hook rejects targets that do not work with this configuration; graceful `shutdown` (stop cron, wait `ShutdownTimeout`, cancel).
- `internal/backup` — `Runner.Run`: retries of `attempt` (resolve command → helper pod → `backupTo` → delete helper), then `Prune`. `Runner.script` reads a referenced script through `Scripts` (`kube.Scripts`) at the start of every attempt; its content must never be logged (log `Target.CommandDisplay()`). `backupTo` streams: `execChecked` → `pipeline.Store` → storage, no local file; logs stderr lines. `execChecked` (`execchecked.go`) wraps the command in `checkedScript`: random marker + exit code after the output, ack on stdin; without the marker the attempt fails, because Kubernetes can lose the end of the output with exit code 0. Sidecar targets go to `Sidecars` (`kube.Sidecars`) instead (`sidecarAttempt`). `Prune` deletes `*.tmp` files and unfinished S3 multipart uploads older than `StaleUploadAge` with a WARN (younger or unknown age: kept), files without a backup suffix (`<ext>`, `<ext>.gz` and `<ext>.zst` all count, so switching codec keeps old backups), then oldest beyond keep-last. Partitioned targets (`oap/backup-parts: "true"`, `parts.go`): `partsAttempt` reads part folders from storage → helper pod with `PART_COUNT` / `PART<X>_ID` / `PART<X>_MT` env → parts command → `oap/backup-command` with `{PART_ID}` replaced, once per changed part, into `<folder>/<part>/backup-<reported ts>`; `pruneParts` prunes every part folder and removes empty ones. `Inspect` (`inspect.go`) lists the stored files of a target read-only.
- `internal/pipeline` — `Store(ctx, storage, File, progress, produce)`: producer → compressor → `io.Pipe` → `Storage.Upload`; the storage sees EOF only after `produce` succeeded; a failed upload cancels the producer; returns the root cause. `compress.go`: codecs (`none` = as is and the default, `gzip`, `zstd`; level per `oap/backup-compression-level`, invalid with `none`). Used by `internal/backup` and `internal/sidecar`.
- `internal/sidecar` — the `upload` command (`Main`) in a sidecar pod: reads the FIFO `dump`, waits for the `exit` file, stores through `pipeline.Store`, prints progress as JSON lines on stdout, writes `Result` to the termination message.
- `internal/kube` — `Executor`/`RemoteExecutor` (pods/exec, SPDY with WebSocket fallback: a WebSocket dies when its output is not read for 61 s; `*ExitError` on non-zero exit; the request query, i.e. the command, is cut out of errors); `Sidecars` (`sidecar.go`: pod = helper pod + FIFO `emptyDir` + init container + upload container; creates the pod, then a Secret with the storage credentials owned by it; follows both logs; result from the termination message; `$` doubled in commands/args); `BuildHelperPod` (pure; copies the source container's volumes/mounts and `env`/`envFrom`, plus optional extra env that wins on a name clash) + `Helpers` create/wait/delete/`CleanupOrphans` (label `app.kubernetes.io/managed-by=oap-backup`; a helper not Running in time fails with `notRunningReason`: unsatisfied PodScheduled, container waiting/terminated state, newest Warning event of that helper UID, events best effort); `Scripts.Resolve` (`scripts.go`) gets a script from a ConfigMap/Secret field in the pod's namespace (missing/forbidden/empty/over 128 KiB → error without content).
- `internal/storage` — `Storage` interface (`Upload` from an `io.Reader` of unknown size, with an optional sent-bytes callback, connecting only when the first data arrives; a body that fails leaves nothing behind; `AbortIncomplete` (S3 multipart uploads; no-op for FTP), `List`, `ListFiles` (name, size, mtime), `Delete`, `ListDirs`, `RemoveDir`); `FTP` (uploads to `<name>.tmp`, then renames; connection per op, ctx cancel closes all conns, recursive mkdir, NLST/LIST errors ⇒ empty list), `S3` (minio-go, multipart with `--s3_part_size`, keys `<prefix>/<folder>/<file>`, folders = common prefixes, `RemoveDir` only drops a `<dir>/` placeholder).
- `internal/metrics` — dedicated registry, per-backup series labelled `{namespace, folder}`; part metrics (`oap_backup_parts{state}`, `oap_backup_part_backups_total{result}`, `oap_backup_parts_stored`, `oap_backup_part_folders_pruned_total`) are per target, never per part id.
- `deploy/` — RBAC (`configmaps: get`, `events: list`, and for sidecar mode `secrets: create` and `pods/log: get` granted, `secrets: get` deliberately commented out), Deployment (1 replica, Recreate), Secret example, annotated pod examples.

## Commands

Go is at `C:\Users\nofate\sdk\go1.26.5\bin` (not on PATH).

- Build: `go build ./...`
- Test: `go test ./...`
- Test single package / test: `go test ./internal/scheduler -run TestReconcile`
- Race: `go test -race ./...` (needs cgo; run in `golang:1.26` container on Windows)
- Storage integration tests: `go test -tags integration ./internal/storage/` (env vars in README "Development")
- Exec integration test in a cluster (~90 s): `OAP_TEST_KUBECONFIG=<path> go test -tags integration -run Cluster ./internal/backup/`
- Format: `gofmt -l .`
- Vet: `go vet ./...`
- Docker build: `docker build -t oap-backup .`

## Purpose

See README.md for annotations, schedule syntax, storage layout, flags, metrics, RBAC/Deployment and
migration from the Airflow DAG.
