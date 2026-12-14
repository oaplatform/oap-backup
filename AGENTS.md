# AGENTS.md

This file provides guidance to coding agents working with code in this repository.

## Status

Implemented. Single-binary Kubernetes backup service in Rust (a rewrite of the Go version, which was a port of the
Airflow DAG `ml-orchestrator/dags/system_backup_dag.py` + `dags/common/backup/*.py`), with a per-pod cron schedule taken
from the `oap/backup-schedule` annotation. One crate, edition 2024: tokio, `kube` + `k8s-openapi`, axum (API), reqwest
(CLI), `aws-sdk-s3`, `suppaftp`, `zstd` / `flate2`, `jiff` (time zones; the version that k8s-openapi uses), rustls with
ring, `prometheus`.

Everything people and other programs see is compared with `tests/golden`, which the Go version wrote: flags and help, log
lines, CLI tables and JSON, metrics, pod manifests, arguments of the backup pods. Change a golden file only together with
a deliberate change of that output. Backup pods of an older image must keep working with a newer service and vice versa.

## Architecture

`src/main.rs` only dispatches, all logic is in the library (`src/lib.rs`), all tests except small unit tests are in
`tests/`.

- `main.rs` — no arguments → help on stderr, exit 2; `help`/`-h`/`--help` → `service::help` (CLI commands + service flags); `list`/`describe`/`run`/`refresh`/`status` → `cli`; `upload`/`upload-parts` → `sidecar::main` (hidden: only for backup pods); anything else → `config::load` + `service::run`. SIGINT/SIGTERM cancel the `Ctx`.
- `service.rs` — `run`: logger, k8s client, storage, `Runner`, `Manager`, orphan helper-pod cleanup, HTTP server, graceful shutdown.
- `ctx.rs` — `Ctx`: cancellation + optional deadline, passed to everything that waits. `ctx.run(future)` drops the future when the context ends. `error.rs` — `Error` (text + `Kind`: canceled / deadline exceeded / other), `bail!`, `context`, `join`.
- `api.rs` — HTTP API (`Api::router`): `/metrics`, `/healthz`, `GET /targets` (scheduled + invalid), `GET /targets/{namespace}/{pod}` (status + storage content via `Runner::inspect`), `POST /run` (404 unknown, 409 already running), `GET /targets/{namespace}/{pod}/log?after=` (lines from `runlog::Recorder`; `POST /run` returns the pre-trigger cursors in `log_after`), `POST /refresh` (`Manager::reconcile` now, returns the target list; 503 if listing pods fails); response types shared with the CLI.
- `cli.rs`, `cli/{render,status}.rs` — `App::run(args)`: `list`, `describe <ns>/<pod>`, `run <ns>/<pod>|--all [--wait]` (`--wait` streams the target's log lines, then the result), `refresh`, `status`; thin HTTP client of the service (`--server` / `$OAP_BACKUP_SERVER` / `http://localhost:9090`), exit codes 0/1/2. `render_*` are pure and return the text.
- `log.rs` — `info!`/`warn!`/`error!(logger, "message", "key" => value, …)`, `Logger::with(attrs![…])`; the `key=value` format of Go's `slog`. `runlog.rs` — `Recorder`: keeps, in memory, the newest 2000 lines of every record with the `target` attribute (per target, at most 1000 targets). Anything logged with `target=<ns>/<pod>` therefore shows up in `run --wait`.
- `progress.rs` — `Tracker`: bytes and files a running backup has sent to the storage (`reset` per attempt), fed from the events of the backup pod. The scheduler creates one per run and exposes its `Snapshot` as `CurrentRun::progress`.
- `flags.rs` — command line flags with the syntax and help of Go's `flag`. `config.rs` — `load(args, getenv)`: all flags + validation; secrets only from env (`FTP_PASSWORD`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`). `--sidecar_image` is required, and so are the S3 keys with `--storage=s3` (backup pods have no IAM role). `storage_flags` is shared with the `upload` commands; `Storage::args`/`secrets` render the storage config for a backup pod (a new storage flag must be added to both).
- `clock.rs` — `Time` (an instant with a UTC offset) and `Zone`. `schedule.rs` — `Schedule`: 5-field cron + descriptors + `@every` + `CRON_TZ=`. `textfmt.rs` — durations, quoting, JSON and tables as Go prints them. `humanize.rs` — sizes for people; JSON fields and metrics stay exact bytes.
- `annotations.rs` — `oap/backup-*` constants, pure `parse(pod, default_schedule)` (`Ok(None)`: not opted in), commands inline or as `Ref{kind, name, field}` to a script in a ConfigMap/Secret (`command_display` never returns script content), `Target` naming helpers (`key`, `precompressed`, `codec`, `suffix`, `is_backup_file`, `file_name`, `timestamp`, `part_folder`), `for_part(command, id)`, `parse_part_list` (`<part>=<YYYYMMDDHHMMSS>` / `<part>=SKIP`). The JSON field names of `Target` are part of the API.
- `scheduler.rs` — `Manager`: `reconcile` lists pods every `--refresh` and keeps one timer task per `<ns>/<pod>` (add/replace/remove, warn-once on invalid annotations); per-target "already running" guard + global semaphore; `trigger` for `/run`; in-memory `CurrentRun` and `LastRun` per target; a run that panics is a failed run; graceful shutdown (stop timers, wait `shutdown_timeout`, cancel).
- `backup.rs`, `backup/{prune,parts,inspect}.rs` — `Runner::run`: retries of one `SidecarRunner::run`, then `prune`. Nothing is executed in existing pods and no data passes through the service; the content of a referenced script is never read here. `prune` deletes `*.tmp` files and unfinished S3 multipart uploads older than `stale_upload_age` with a WARN (younger or unknown age: kept), files without a backup suffix (`<ext>`, `<ext>.gz` and `<ext>.zst` all count, so switching codec keeps old backups), then oldest beyond keep-last. Partitioned targets: part folders from storage → `run_parts` (one pod for all parts) → metrics from `PartsResult`, log and progress from its events; files land in `<folder>/<part>/backup-<reported ts>`; `prune_parts` prunes every part folder and removes empty ones. `inspect` lists the stored files read-only.
- `pipeline.rs` — `store(ctx, storage, file, progress, produce)`: producer → compressor → `Storage::upload`; the storage sees the end only after `produce` succeeded; a failed upload cancels the producer; returns the root cause. Used by `sidecar`.
- `sidecar.rs`, `sidecar/{output,parts}.rs` — the upload container of a backup pod. `upload`: reads the FIFO `dump`, waits for the `exit` file (the end of the pipe alone is not success), stores through `pipeline::store`. `upload-parts`: is in charge of the pod; the other container runs `parts_loop`, which takes run numbers from the FIFO `next` and runs `command.<n>` with `dump.<n>` / `exit.<n>`: first the parts command, then the backup command with `{PART_ID}` replaced for every changed part; gives up if a command does not end. Both print `Event`s as JSON lines on stdout (informational) and write the result to the termination message (max 4096 bytes). A thread of its own reads each FIFO, because opening and reading one blocks.
- `k8s.rs`, `k8s/{helper,sidecar}.rs` — `BackupPods` (pure: `single`, `parts` build the pod = source container's volumes/mounts and env + FIFO `emptyDir` + init container + upload container; scripts from a ConfigMap/Secret are mounted, never read; `$` doubled in commands/args; a parts pod has no `activeDeadlineSeconds`). `Sidecars` creates the pod, then a Secret with the storage credentials owned by it, follows both logs, takes the result from the termination message and always deletes the pod; a pod that is being deleted fails the attempt. `Helpers`: wait/delete/`cleanup_orphans` (label `app.kubernetes.io/managed-by=oap-backup`) and the reason why a pod did not start (events best effort).
- `storage.rs`, `storage/{ftp,s3}.rs` — `Storage` trait (`upload` from a `Body` of unknown size, connecting only when the first data arrives; a body that fails, or is dropped without `finish`, leaves nothing behind; `abort_incomplete`, `list`, `list_files`, `delete`, `list_dirs`, `remove_dir`). FTP uploads to `<name>.tmp`, then renames; one connection per operation; LIST errors ⇒ empty list. S3: multipart with `--s3_part_size`, keys `<prefix>/<folder>/<file>`, folders = common prefixes.
- `metrics.rs` — dedicated registry, per-backup series labelled `{namespace, folder}`; part metrics are per target, never per part id.
- `tls.rs` — the rustls provider (ring), also installed as the default of the process; call `tls::provider()` before creating a `reqwest::Client`.
- `tests/common` — `MemStore` (storage in memory), `kube::FakeKube` (the used part of the Kubernetes API in memory, behind a real `kube::Client`), golden files.
- `ci/` — `build.sh` runs inside the Docker build: fmt, clippy, tests with nextest (every test in its own process), release build, reported to TeamCity.
- `deploy/` — RBAC (`pods`, `secrets: create`, `pods/log: get`, `events: list`; no `pods/exec`, no reading of ConfigMaps or Secrets), Deployment (1 replica, Recreate), Secret example, annotated pod examples (`examples/clickhouse`: daily parts with FREEZE on a PVC, `examples/mongo`).

## Commands

- Build: `cargo build`
- Test: `cargo test`
- Test single file / test: `cargo test --test scheduler reconcile`
- Storage tests against real servers: `cargo test --test storage -- --ignored` (servers and env vars in README "Development")
- Tests of the parts protocol with a real `sh` (`tests/sidecar_loop.rs`) are unix only; on Windows `docker build .` runs them
- Format: `cargo fmt`
- Lint: `cargo clippy --all-targets -- -D warnings`
- Docker build (all checks + image): `docker build --build-arg VERSION=<tag> -t oap-backup:<tag> .`

## Purpose

See README.md for annotations, schedule syntax, storage layout, flags, metrics, RBAC/Deployment and
migration from the Airflow DAG.
