//go:build unix

package sidecar

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// startLoop runs PartsLoop with a real shell on a shared directory, like the
// other container of the pod does. ended is closed when it exits.
func startLoop(t *testing.T) (u uploader, st *memStore, loop *exec.Cmd, ended chan struct{}) {
	t.Helper()
	dir := t.TempDir()
	if err := mkfifo(filepath.Join(dir, NextPipe)); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	loop = exec.Command("sh", "-c", "dir="+dir+partsLoop)
	loop.Stderr = &stderr
	loop.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := loop.Start(); err != nil {
		t.Fatal(err)
	}
	ended = make(chan struct{})
	go func() {
		_ = loop.Wait()
		close(ended)
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-loop.Process.Pid, syscall.SIGKILL)
		<-ended
		if t.Failed() {
			t.Logf("stderr of the loop:\n%s", stderr.String())
		}
	})
	st = &memStore{stored: map[string]string{}, fail: map[string]bool{}}
	u = uploader{dir: dir, stdout: &bytes.Buffer{}, store: st, poll: 5 * time.Millisecond, exitTimeout: time.Second, report: time.Hour}
	return u, st, loop, ended
}

func loopJob(command string) PartsJob {
	j := testJob()
	j.PartsCommand.Text = "for p in a b c; do echo $p=20261105000000; done"
	j.Command.Text = command
	return j
}

func TestLoop(t *testing.T) {
	u, st, loop, ended := startLoop(t)
	tmp := t.TempDir()
	// The shell state of one part does not leak into the next, files do; a
	// big output does not fit into the pipe; b fails after its output.
	res, err := runJob(u, loopJob(`
		[ -z "$seen" ] || exit 9
		seen=1
		echo {PART_ID} >>`+tmp+`/ran
		cat # no stdin
		head -c 1000000 /dev/zero | tr '\0' {PART_ID}
		[ {PART_ID} != b ]`))
	if err == nil || err.Error() != "part b: backup command exited with code 1" {
		t.Errorf("err = %v", err)
	}
	if res.Uploaded != 2 || res.Failed != 1 || res.SizeBytes != 2_000_000 {
		t.Errorf("result = %+v", res)
	}
	for _, p := range []string{"a", "c"} {
		if got := st.stored["db/ch/"+p+"/backup-20261105000000.tar"]; got != strings.Repeat(p, 1_000_000) {
			t.Errorf("part %s: stored %d bytes", p, len(got))
		}
	}
	if ran, _ := os.ReadFile(tmp + "/ran"); string(ran) != "a\nb\nc\n" {
		t.Errorf("ran = %q", ran)
	}
	select {
	case <-ended:
		if !loop.ProcessState.Success() {
			t.Errorf("loop: %s", loop.ProcessState)
		}
	case <-time.After(5 * time.Second):
		t.Error("the loop did not end")
	}
	// The scripts may contain secrets.
	if left, _ := filepath.Glob(u.dir + "/*"); len(left) != 1 {
		t.Errorf("left behind: %v", left)
	}
}

// A failed upload ends the command, and the next part starts after that.
func TestLoopUploadFails(t *testing.T) {
	u, st, _, _ := startLoop(t)
	st.fail["db/ch/a/backup-20261105000000.tar"] = true
	tmp := t.TempDir()
	res, err := runJob(u, loopJob(`
		[ ! -e `+tmp+`/busy ] || exit 9
		trap 'sleep 0.2; rm -f `+tmp+`/busy' EXIT
		: >`+tmp+`/busy
		if [ {PART_ID} = a ]; then cat /dev/zero; else echo {PART_ID}; fi`))
	if err == nil || err.Error() != "part a: upload: disk full" || res.Uploaded != 2 {
		t.Errorf("result = %+v, err = %v", res, err)
	}
}

func TestLoopTimeout(t *testing.T) {
	// Writes in time, so it ends with the pipe: only this part fails.
	u, _, _, _ := startLoop(t)
	j := loopJob(`if [ {PART_ID} = a ]; then cat /dev/zero; else echo {PART_ID}; fi`)
	j.Timeout = 300 * time.Millisecond
	res, err := runJob(u, j)
	if err == nil || !strings.Contains(err.Error(), "part a: backup did not finish within 300ms") || res.Uploaded != 2 {
		t.Errorf("result = %+v, err = %v", res, err)
	}

	// Hangs.
	u, _, _, _ = startLoop(t)
	u.exitTimeout = 100 * time.Millisecond
	j.Command.Text = "sleep 60 # {PART_ID}"
	res, err = runJob(u, j)
	if err == nil || !strings.Contains(err.Error(), "the backup command is still running") ||
		!strings.Contains(err.Error(), "2 more changed parts were not backed up") || res.Failed != 1 {
		t.Errorf("result = %+v, err = %v", res, err)
	}
}

// The whole container is killed in the middle of a part.
func TestLoopKilled(t *testing.T) {
	u, st, loop, _ := startLoop(t)
	u.exitTimeout = 100 * time.Millisecond
	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = syscall.Kill(-loop.Process.Pid, syscall.SIGKILL)
	}()
	res, err := runJob(u, loopJob("echo {PART_ID}; sleep 60"))
	if err == nil || !strings.Contains(err.Error(), "did not report its exit code") || res.Failed != 1 || len(st.stored) != 0 {
		t.Errorf("result = %+v, err = %v, stored = %v", res, err, st.stored)
	}
}

func TestLoopCancelled(t *testing.T) {
	u, st, _, _ := startLoop(t)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := u.runParts(ctx, PartsArgs(testConfig, loopJob("echo {PART_ID}; sleep 60"))[1:], func(string) string { return "" })
	if err == nil || len(st.stored) != 0 || time.Since(start) > 5*time.Second {
		t.Errorf("err = %v after %s, stored = %v", err, time.Since(start), st.stored)
	}
}
