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

- `main.go` — dispatch: no arguments → help on stderr, exit 2; `help`/`-h`/`--help` → `writeHelp` (CLI commands + service flags from `config.Usage`); `list`/`describe`/`run`/`refresh`/`status` → `internal/cli`; `upload`/`upload-parts` → `sidecar.Main` (hidden: only for backup pods); anything else → `serve()`: flag parsing, logger, k8s client (in-cluster, kubeconfig fallback), storage factory, orphan helper-pod cleanup, HTTP server, signal-driven graceful shutdown.
- `internal/api` — HTTP API (`Server.Handler`): `/metrics`, `/healthz`, `GET /targets` (scheduled + invalid), `GET /targets/{namespace}/{pod}` (status + storage content via `backup.Runner.Inspect`), `POST /run` (404 unknown, 409 already running), `GET /targets/{namespace}/{pod}/log?after=` (lines from `runlog.Recorder`; `POST /run` returns the pre-trigger cursors in `log_after`), `POST /refresh` (`Manager.Reconcile` now, returns the target list; 503 if listing pods fails); response types shared with the CLI.
- `internal/cli` — `App.Run(args)`: `list`, `describe <ns>/<pod>`, `run <ns>/<pod>|--all [--wait]` (`--wait` streams the target's log lines, then the result), `refresh`, `status` (`status.go`: counts, next run, failed last runs, and for each backup in progress its state, settings and the tail of its log); thin HTTP client of the service (`--server` / `$OAP_BACKUP_SERVER` / `http://localhost:9090`), table or JSON output, exit codes 0/1/2. Tests run it against the real `api.Server` + `scheduler.Manager` with fakes.
- `internal/runlog` — `Recorder`: `slog.Handler` wrapper that also keeps, in memory, the newest 2000 lines of every record carrying the `target` attribute (per target, at most 1000 targets); `Cursor`/`Lines(after)` feed the log endpoint. Anything logged with `target=<ns>/<pod>` therefore shows up in `run --wait`.
- `internal/progress` — `Tracker`: bytes and files a running backup has sent to the storage (`StartUpload`/`SetUploaded`/`FileDone`, `Reset` per attempt, nil-safe; the size is not known before the end); travels in the context (`NewContext`/`FromContext`) inside `internal/backup` and is fed from the events of the backup pod. The scheduler creates one per run and exposes its `Snapshot` as `CurrentRun.Progress` (`status` shows `Uploaded`).
- `internal/humanize` — `Bytes(n)`: sizes for people (`1.2 MiB`). Used by the CLI and by the backup log (`size="…"`); JSON fields and metrics stay exact bytes (`size_bytes`).
- `internal/config` — `Load(args, getenv)`: all flags + validation; secrets only from env (`FTP_PASSWORD`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`). `--sidecar_image` is required, and so are the S3 keys with `--storage=s3` (backup pods have no IAM role). `StorageFlags` is shared with the `upload` commands; `StorageArgs`/`StorageSecrets` render the storage config for a backup pod (a new storage flag must be added to both).
- `internal/annotations` — `oap/backup-*` constants, pure `Parse(pod, defaultSchedule) (Target, ok, err)`, `ParseSchedule` (5-field cron + descriptors + `CRON_TZ=`), commands inline or as `Ref{Kind, Name, Field}` to a script in a ConfigMap/Secret (`oap/backup-command[-configmap|-secret]` + required `oap/backup-command-field`, same for `oap/backup-parts-command`; `Target.CommandFrom` / `PartsCommandFrom`, `CommandDisplay` never returns script content), `oap/backup-external-container-image` required, `oap/backup-mode` only validated (`sidecar` or absent; `exec` is rejected with a hint), `Target` naming helpers (`Key`, `Precompressed`, `Codec`, `Suffix`, `Suffixes`, `IsBackupFile`, `FileName`, `Timestamp`, `PartFolder`), `ForPart(command, id)`, `ParsePartList` (output of `oap/backup-parts-command`: `<part>=<YYYYMMDDHHMMSS>` / `<part>=SKIP`).
- `internal/scheduler` — `Manager`: `Reconcile` lists pods every `--refresh` and keeps one cron entry per `<ns>/<pod>` (add/replace/remove, warn-once on invalid annotations); per-target "already running" guard + global semaphore; `Trigger` for `/run`; in-memory `CurrentRun` (while a backup is queued or running) and `LastRun` per target (`Target`, `Targets`), `Invalid` (skipped pods); graceful `shutdown` (stop cron, wait `ShutdownTimeout`, cancel).
- `internal/backup` — `Runner.Run`: retries of `attempt` (one `Sidecars.Run`), then `Prune`. Nothing is executed in existing pods and no data passes through the service; the content of a referenced script is never read here, log `Target.CommandDisplay()`. `Prune` deletes `*.tmp` files and unfinished S3 multipart uploads older than `StaleUploadAge` with a WARN (younger or unknown age: kept), files without a backup suffix (`<ext>`, `<ext>.gz` and `<ext>.zst` all count, so switching codec keeps old backups), then oldest beyond keep-last. Partitioned targets (`oap/backup-parts: "true"`, `parts.go`): `partsAttempt` reads part folders from storage → `Sidecars.RunParts` (one pod for all parts) → metrics from `sidecar.PartsResult`, log and progress from its events; files land in `<folder>/<part>/backup-<reported ts>`; `pruneParts` prunes every part folder and removes empty ones. `Inspect` (`inspect.go`) lists the stored files of a target read-only.
- `internal/pipeline` — `Store(ctx, storage, File, progress, produce)`: producer → compressor → `io.Pipe` → `Storage.Upload`; the storage sees EOF only after `produce` succeeded; a failed upload cancels the producer; returns the root cause. `compress.go`: codecs (`none` = as is and the default, `gzip`, `zstd`; level per `oap/backup-compression-level`, invalid with `none`). Used by `internal/sidecar`.
- `internal/sidecar` — the upload container of a backup pod (`Main`). `upload`: reads the FIFO `dump`, waits for the `exit` file (`output.go`: the end of the pipe alone is not success), stores through `pipeline.Store`. `upload-parts` (`parts.go`): is in charge of the pod; the other container runs `PartsLoop`, which takes run numbers from the FIFO `next` and runs `command.<n>` with `dump.<n>` / `exit.<n>` (own files per run, written by `runs.start`): first the parts command, then the backup command with `{PART_ID}` replaced for every changed part; `--timeout` per command; gives up if a command does not end. Both print `Event`s as JSON lines on stdout (informational) and write `Result` / `PartsResult` to the termination message (max 4096 bytes). `loop_test.go` runs the loop with a real `sh` (unix only: run it in Docker on Windows).
- `internal/kube` — `Sidecars` (`sidecar.go`): backup pod = `BuildHelperPod` + FIFO `emptyDir` + init container + upload container (`build` for one backup, `buildParts` for a partitioned one; scripts from a ConfigMap/Secret are mounted, never read); `run` creates the pod, then a Secret with the storage credentials owned by it, follows both logs, takes the result from the termination message and always deletes the pod; a pod that is being deleted (node gone) fails the attempt; `$` doubled in commands/args. A parts pod has no `activeDeadlineSeconds`. `BuildHelperPod` (`helper.go`, pure; copies the source container's volumes/mounts (PVCs as they are) and `env`/`envFrom`, plus optional extra env that wins on a name clash; pinned to the node) + `Helpers` watch/delete/`CleanupOrphans` (label `app.kubernetes.io/managed-by=oap-backup`; a pod not started in time fails with `notRunningReason`: unsatisfied PodScheduled, container waiting/terminated state, newest Warning event of that pod UID, events best effort).
- `internal/storage` — `Storage` interface (`Upload` from an `io.Reader` of unknown size, with an optional sent-bytes callback, connecting only when the first data arrives; a body that fails leaves nothing behind; `AbortIncomplete` (S3 multipart uploads; no-op for FTP), `List`, `ListFiles` (name, size, mtime), `Delete`, `ListDirs`, `RemoveDir`); `FTP` (uploads to `<name>.tmp`, then renames; connection per op, ctx cancel closes all conns, recursive mkdir, NLST/LIST errors ⇒ empty list), `S3` (minio-go, multipart with `--s3_part_size`, keys `<prefix>/<folder>/<file>`, folders = common prefixes, `RemoveDir` only drops a `<dir>/` placeholder).
- `internal/metrics` — dedicated registry, per-backup series labelled `{namespace, folder}`; part metrics (`oap_backup_parts{state}`, `oap_backup_part_backups_total{result}`, `oap_backup_parts_stored`, `oap_backup_part_folders_pruned_total`) are per target, never per part id.
- `deploy/` — RBAC (`pods`, `secrets: create`, `pods/log: get`, `events: list`; no `pods/exec`, no reading of ConfigMaps or Secrets), Deployment (1 replica, Recreate), Secret example, annotated pod examples (`examples/clickhouse`: daily parts with FREEZE on a PVC, `examples/mongo`).

## Commands

Go is at `C:\Users\nofate\sdk\go1.26.5\bin` (not on PATH).

- Build: `go build ./...`
- Test: `go test ./...`
- Test single package / test: `go test ./internal/scheduler -run TestReconcile`
- Race: `go test -race ./...` (needs cgo; run in `golang:1.26` container on Windows)
- Storage integration tests: `go test -tags integration ./internal/storage/` (env vars in README "Development")
- Tests of the parts protocol with a real `sh` on Windows: `docker run --rm -v "$PWD:/src" -w /src golang:1.26 go test -race ./internal/sidecar`
- Format: `gofmt -l .`
- Vet: `go vet ./...`
- Docker build: `docker build -t oap-backup .`

## Purpose

See README.md for annotations, schedule syntax, storage layout, flags, metrics, RBAC/Deployment and
migration from the Airflow DAG.
