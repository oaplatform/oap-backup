//! The two containers of the pod of a partitioned backup together, with a real shell and real named pipes.
#![cfg(unix)]

use std::fs;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use oap_backup::ctx::Ctx;
use oap_backup::sidecar::{
    NEXT_PIPE, PartsJob, PartsResult, Script, Uploader, parts_args, parts_loop,
};
use tempfile::TempDir;

mod common;
use common::{Buffer, MemStore, ftp_config, no_env};

/// The shell loop of the other container. It is killed in the end.
struct Loop {
    dir: TempDir,
    shell: Child,
    uploader: Uploader,
    store: Arc<MemStore>,
}

fn kill_group(shell: &Child) {
    let _ = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -KILL -{}", shell.id()))
        .stderr(Stdio::null())
        .status();
}

impl Drop for Loop {
    fn drop(&mut self) {
        kill_group(&self.shell);
        let _ = self.shell.wait();
        if std::thread::panicking() {
            let mut stderr = String::new();
            let _ = self
                .shell
                .stderr
                .take()
                .map(|mut e| e.read_to_string(&mut stderr));
            eprintln!("stderr of the loop:\n{stderr}");
        }
    }
}

fn start() -> Loop {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_str().unwrap();
    nix::unistd::mkfifo(&dir.path().join(NEXT_PIPE), nix::sys::stat::Mode::S_IRWXU).unwrap();
    let shell = Command::new("sh")
        .args(["-c", &parts_loop(path)])
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .unwrap();
    let store = Arc::new(MemStore::default());
    let uploader = Uploader {
        store: Some(store.clone()),
        poll: Duration::from_millis(5),
        exit_timeout: Duration::from_secs(1),
        report: Duration::from_secs(3600),
        ..Uploader::new(path, Buffer::default())
    };
    Loop {
        dir,
        shell,
        uploader,
        store,
    }
}

fn job(command: &str) -> PartsJob {
    PartsJob {
        dir: "db/ch".into(),
        suffix: ".tar".into(),
        timeout: Duration::from_secs(60),
        parts_command: Script {
            text: "for p in a b c; do echo $p=20261105000000; done".into(),
            ..Default::default()
        },
        command: Script {
            text: command.into(),
            ..Default::default()
        },
        ..Default::default()
    }
}

impl Loop {
    async fn run(&self, ctx: &Ctx, job: &PartsJob) -> (PartsResult, String) {
        let args = parts_args(&ftp_config(), job);
        let (result, error) = self.uploader.run_parts(ctx, &args[1..], &no_env).await;
        (result, error.map(|e| e.to_string()).unwrap_or_default())
    }
}

#[tokio::test]
async fn runs_every_part() {
    let mut l = start();
    let tmp = TempDir::new().unwrap();
    let tmp = tmp.path().display();
    // The shell state of one part does not leak into the next, files do; a big output does not fit into the pipe; b
    // fails after its output.
    let command = format!(
        r#"
        [ -z "$seen" ] || exit 9
        seen=1
        echo {{PART_ID}} >>{tmp}/ran
        cat # no stdin
        head -c 1000000 /dev/zero | tr '\0' {{PART_ID}}
        [ {{PART_ID}} != b ]"#
    );
    let (result, error) = l.run(&Ctx::background(), &job(&command)).await;
    assert_eq!(error, "part b: backup command exited with code 1");
    assert_eq!(
        (result.uploaded, result.failed, result.size_bytes),
        (2, 1, 2_000_000)
    );
    for part in ["a", "c"] {
        let got = l
            .store
            .text(&format!("db/ch/{part}/backup-20261105000000.tar"))
            .unwrap();
        assert!(
            got == part.repeat(1_000_000),
            "part {part}: {} bytes",
            got.len()
        );
    }
    assert_eq!(
        fs::read_to_string(format!("{tmp}/ran")).unwrap(),
        "a\nb\nc\n"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        match l.shell.try_wait().unwrap() {
            Some(status) => break status,
            None => assert!(Instant::now() < deadline, "the loop did not end"),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(status.success(), "loop: {status}");
    // The scripts may contain secrets.
    let left: Vec<_> = fs::read_dir(l.dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(left, [NEXT_PIPE]);
}

/// A failed upload ends the command, and the next part starts after that.
#[tokio::test]
async fn upload_fails() {
    let l = start();
    l.store.fail("db/ch/a/backup-20261105000000.tar");
    let tmp = TempDir::new().unwrap();
    let busy = format!("{}/busy", tmp.path().display());
    let command = format!(
        "
        [ ! -e {busy} ] || exit 9
        trap 'sleep 0.2; rm -f {busy}' EXIT
        : >{busy}
        if [ {{PART_ID}} = a ]; then cat /dev/zero; else echo {{PART_ID}}; fi"
    );
    let (result, error) = l.run(&Ctx::background(), &job(&command)).await;
    assert_eq!(
        (result.uploaded, error.as_str()),
        (2, "part a: upload: disk full")
    );
}

#[tokio::test]
async fn timeouts() {
    // Writes in time, so it ends with the pipe: only this part fails.
    let l = start();
    let command =
        "if [ {PART_ID} = a ]; then while :; do echo x; sleep 0.01; done; else echo {PART_ID}; fi";
    let timeout = Duration::from_millis(300);
    let (result, error) = l
        .run(
            &Ctx::background(),
            &PartsJob {
                timeout,
                ..job(command)
            },
        )
        .await;
    assert!(
        error.contains("part a: backup did not finish within 300ms"),
        "{error}"
    );
    assert_eq!(result.uploaded, 2, "{error}");

    // Hangs.
    let mut l = start();
    l.uploader.exit_timeout = Duration::from_millis(100);
    let (result, error) = l
        .run(
            &Ctx::background(),
            &PartsJob {
                timeout,
                ..job("sleep 60 # {PART_ID}")
            },
        )
        .await;
    assert!(
        error.contains("the backup command is still running"),
        "{error}"
    );
    assert!(
        error.contains("2 more changed parts were not backed up"),
        "{error}"
    );
    assert_eq!(result.failed, 1);
}

/// The whole container is killed in the middle of a part.
#[tokio::test]
async fn killed() {
    let mut l = start();
    l.uploader.exit_timeout = Duration::from_millis(100);
    let job = job("echo {PART_ID}; sleep 60");
    let ctx = Ctx::background();
    let kill = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        kill_group(&l.shell);
    };
    let ((result, error), ()) = tokio::join!(l.run(&ctx, &job), kill);
    assert!(error.contains("did not report its exit code"), "{error}");
    assert_eq!((result.failed, l.store.paths().len()), (1, 0));
}

#[tokio::test]
async fn cancelled() {
    let l = start();
    let begin = Instant::now();
    let ctx = Ctx::background().with_timeout(Duration::from_millis(200));
    let (_, error) = l.run(&ctx, &job("echo {PART_ID}; sleep 60")).await;
    assert!(
        !error.is_empty() && begin.elapsed() < Duration::from_secs(5),
        "{error:?} after {:?}",
        begin.elapsed()
    );
    assert!(l.store.paths().is_empty());
}
