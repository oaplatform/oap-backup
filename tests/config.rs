use std::collections::BTreeMap;
use std::time::Duration;

use oap_backup::config::{self, Config, Ftp, S3, Storage};
use oap_backup::flags::FlagError;
use oap_backup::textfmt::duration;
use serde::Deserialize;

mod common;
use common::{golden, golden_text, strings};

fn load(args: &[&str], env: &[(&str, &str)]) -> Result<Config, FlagError> {
    let env: BTreeMap<&str, &str> = env.iter().copied().collect();
    config::load(&strings(args), &|name| {
        env.get(name).copied().unwrap_or_default().into()
    })
}

const S3_KEYS: &[(&str, &str)] = &[("S3_ACCESS_KEY", "ak"), ("S3_SECRET_KEY", "sk")];

#[derive(Deserialize)]
struct Case {
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    error: String,
    #[serde(default)]
    summary: Vec<String>,
    #[serde(default)]
    storage_args: Vec<String>,
}

#[test]
fn golden_configs_and_errors() {
    for case in golden::<Vec<Case>>("config.json") {
        let cfg = match config::load(&case.args, &|name| {
            case.env.get(name).cloned().unwrap_or_default()
        }) {
            Ok(cfg) => cfg,
            Err(e) => {
                assert_eq!(e.to_string(), case.error, "{:?}", case.args);
                continue;
            }
        };
        let summary = [
            duration(cfg.refresh),
            cfg.namespace,
            cfg.default_schedule,
            cfg.timezone.name().into(),
            duration(cfg.retry_delay),
            duration(cfg.backup_timeout),
            duration(cfg.stale_upload_age),
            cfg.sidecar_image,
            duration(cfg.shutdown_timeout),
            cfg.log_level,
        ];
        assert_eq!(
            (summary.as_slice(), ""),
            (case.summary.as_slice(), case.error.as_str()),
            "{:?}",
            case.args
        );
        assert_eq!(cfg.storage.args(), case.storage_args, "{:?}", case.args);
    }
}

#[test]
fn golden_usage() {
    assert_eq!(config::usage(), golden_text("service_flags.txt"));
}

#[test]
fn ftp_defaults() {
    let cfg = load(
        &[
            "--sidecar_image= oap-backup:1 ",
            "--ftp_addr=ftp:21",
            "--ftp_user=backup",
        ],
        &[("FTP_PASSWORD", "secret")],
    )
    .unwrap();
    let Storage::Ftp(Ftp {
        addr,
        user,
        password,
        folder,
        tls,
        timeout,
    }) = cfg.storage
    else {
        panic!("storage = {:?}", cfg.storage);
    };
    assert_eq!(
        [addr, user, password, folder],
        ["ftp:21", "backup", "secret", "/"]
    );
    assert_eq!((tls, timeout), (false, Duration::from_secs(30)));
    assert_eq!(
        (cfg.max_concurrent, cfg.retries, cfg.metrics_port),
        (2, 2, 9090)
    );
    assert_eq!(
        (cfg.helper_timeout, cfg.sidecar_image.as_str()),
        (Duration::from_secs(120), "oap-backup:1")
    );
}

#[test]
fn s3() {
    let args = [
        "--storage=S3",
        "--s3_endpoint=minio:9000",
        "--s3_bucket=backups",
        "--s3_insecure",
        "--sidecar_image=i",
    ];
    let cfg = load(&args, S3_KEYS).unwrap();
    let Storage::S3(S3 {
        bucket,
        access_key,
        secret_key,
        part_size,
        insecure,
        ..
    }) = cfg.storage
    else {
        panic!("storage = {:?}", cfg.storage);
    };
    assert_eq!([bucket, access_key, secret_key], ["backups", "ak", "sk"]);
    assert_eq!((part_size, insecure), (64 << 20, true));

    let error = load(&args, &S3_KEYS[..1]).unwrap_err().to_string();
    assert!(
        error.contains("$S3_SECRET_KEY are required"),
        "half a key: {error}"
    );
}

#[test]
fn help() {
    for arg in ["-h", "--help"] {
        assert_eq!(
            load(&["--storage=s3", arg], &[]).unwrap_err(),
            FlagError::Help
        );
    }
}

/// The storage flags survive the way through the command line of a backup pod, and the credentials are not on it.
#[test]
fn storage_args() {
    let secrets = [
        ("FTP_PASSWORD", "pw-secret"),
        ("S3_ACCESS_KEY", "ak-secret"),
        ("S3_SECRET_KEY", "sk-secret"),
    ];
    for (args, credentials) in [
        (
            vec![
                "--ftp_addr=ftp:21",
                "--ftp_user=u",
                "--ftp_folder=/b",
                "--ftp_tls",
                "--ftp_timeout=5s",
            ],
            1,
        ),
        (
            vec![
                "--storage=s3",
                "--s3_endpoint=e",
                "--s3_bucket=b",
                "--s3_prefix=p",
                "--s3_region=r",
                "--s3_insecure",
                "--s3_part_size=16",
            ],
            2,
        ),
    ] {
        let first = load(&[&["--sidecar_image=i"], &args[..]].concat(), &secrets)
            .unwrap()
            .storage;
        let rendered = first.args();
        assert!(
            !rendered.join(" ").contains("secret"),
            "credentials in {rendered:?}"
        );
        let env = first.secrets();
        assert_eq!(env.len(), credentials);

        let mut again = vec!["--sidecar_image=i"];
        again.extend(rendered.iter().map(String::as_str));
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let second = load(&again, &env).unwrap().storage;
        assert_eq!(
            (second.args(), second.secrets()),
            (rendered, first.secrets())
        );
    }
}
