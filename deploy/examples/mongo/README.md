# MongoDB

`mongo.yaml`: a replica set with one member, backed up as a whole every night
with `mongodump` in a [pod of its own](../../../README.md#backup-pods). The
command is one line, so it is in the annotation and needs no ConfigMap.

For an existing MongoDB take only the `oap/backup-*` annotations, and set the
host in `oap/backup-command` and the image of your server as
`oap/backup-external-container-image`.

- `--quiet` also hides the reason when `mongodump` fails: the log then shows
  only the exit code. Remove it to see the reason, and the dump's progress.
- The dump is not a snapshot of one moment. [`../mongo.yaml`](../mongo.yaml)
  uses `--oplog` for that.

## Restore

```sh
zstd -dc backup-<timestamp>.archive.zst | mongorestore --host=<host> --archive
```

Existing documents are not overwritten; add `--drop` to replace the collections.
