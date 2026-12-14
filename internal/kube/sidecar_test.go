package kube

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"oap-backup/internal/annotations"
	"oap-backup/internal/config"
	"oap-backup/internal/sidecar"
)

func sidecarTarget() annotations.Target {
	return annotations.Target{
		Namespace: "db", Pod: "mongo-0", Container: "mongo", ExternalImage: "mongo:8", Mode: annotations.ModeSidecar,
		Command: `mongodump --archive -p "$MONGO_PASSWORD" $(OPTS)`, FileFolder: "db/mongo", FileExtension: ".archive",
		Compression: annotations.Zstd, RetentionKeepLast: 3,
	}
}

func newSidecars(client *fake.Clientset) *Sidecars {
	return &Sidecars{
		Helpers: &Helpers{Client: client, Timeout: time.Second, PollInterval: time.Millisecond},
		Image:   "oap-backup:1",
		Config: config.Config{
			Storage: config.StorageFTP, BackupTimeout: time.Hour,
			FTP: config.FTP{Addr: "ftp:21", User: "u$er", Password: "s3cret-pw", Folder: "/", Timeout: time.Second},
		},
	}
}

func TestBuildSidecarPod(t *testing.T) {
	s := newSidecars(nil)
	pod, err := s.build(sourcePod(), sidecarTarget(), "backup-1.archive.zst", "creds")
	if err != nil {
		t.Fatal(err)
	}
	dump, upload := pod.Spec.Containers[0], pod.Spec.Containers[1]
	// Kubernetes turns $$ into $, so every $ must be doubled.
	if got := strings.ReplaceAll(dump.Command[4], "$$", "$"); got != sidecarTarget().Command || strings.Count(dump.Command[4], "$") != 4 {
		t.Errorf("command = %q", dump.Command)
	}
	if dump.Image != "mongo:8" || len(dump.EnvFrom) != 1 || dump.Name != HelperContainer {
		t.Errorf("dump container = %+v", dump)
	}
	args := strings.Join(upload.Args, " ")
	for _, want := range []string{"upload --storage=ftp", "--ftp_user=u$$er", "--dir=db/mongo", "--name=backup-1.archive.zst", "--codec=zstd"} {
		if !strings.Contains(args, want) {
			t.Errorf("args %q do not contain %q", args, want)
		}
	}
	// Only the upload container gets the credentials.
	if len(upload.EnvFrom) != 1 || upload.EnvFrom[0].SecretRef.Name != "creds" || dump.EnvFrom[0].SecretRef != nil {
		t.Errorf("envFrom: upload %+v, dump %+v", upload.EnvFrom, dump.EnvFrom)
	}
	raw, _ := pod.Marshal()
	if bytes.Contains(raw, []byte("s3cret-pw")) {
		t.Error("the pod contains the password")
	}
	if *pod.Spec.ActiveDeadlineSeconds != 3660 || *pod.Spec.TerminationGracePeriodSeconds != 30 {
		t.Errorf("deadline %d, grace %d", *pod.Spec.ActiveDeadlineSeconds, *pod.Spec.TerminationGracePeriodSeconds)
	}

	// A script is mounted; nobody reads it and puts it into the pod.
	tg := sidecarTarget()
	tg.Command, tg.CommandFrom = "", annotations.Ref{Kind: annotations.RefSecret, Name: "scripts", Field: "dump.sh"}
	pod, err = s.build(sourcePod(), tg, "n", "")
	if err != nil {
		t.Fatal(err)
	}
	vol := pod.Spec.Volumes[len(pod.Spec.Volumes)-1]
	if vol.Secret == nil || vol.Secret.SecretName != "scripts" || vol.Secret.Items[0].Key != "dump.sh" {
		t.Errorf("script volume = %+v", vol)
	}
	if got := pod.Spec.Containers[0].Command[4]; got != scriptDir+"/"+scriptFile {
		t.Errorf("script argument = %q", got)
	}
	if len(pod.Spec.Containers[1].EnvFrom) != 0 {
		t.Error("no credentials, but envFrom is set")
	}
}

// setStatus makes every created pod report the given container states.
func setStatus(client *fake.Clientset, dump, upload corev1.ContainerState) {
	client.PrependReactor("create", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		p := a.(k8stesting.CreateAction).GetObject().(*corev1.Pod)
		p.UID = "uid-1"
		p.Status.ContainerStatuses = []corev1.ContainerStatus{
			{Name: HelperContainer, State: dump}, {Name: UploadContainer, State: upload},
		}
		return false, nil, nil
	})
}

func ended(code int32, reason, message string) corev1.ContainerState {
	return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason, Message: message}}
}

func TestSidecarRun(t *testing.T) {
	for name, tc := range map[string]struct {
		dump, upload corev1.ContainerState
		want         string // "" = success
	}{
		"success": {ended(0, "Completed", ""), ended(0, "Completed", `{"location":"ftp:/x","size_bytes":7}`), ""},
		"command fails": {ended(1, "Error", ""), ended(1, "Error", `{"size_bytes":0,"error":"backup command exited with code 1"}`),
			"backup command exited with code 1"},
		"dump killed": {ended(137, "OOMKilled", ""), ended(1, "Error", `{"size_bytes":0,"error":"no exit code"}`),
			"no exit code; container backup-helper: OOMKilled (exit code 137)"},
		"upload killed": {corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, ended(137, "OOMKilled", ""),
			"container oap-backup-upload ended without a result: OOMKilled (exit code 137)"},
		"never starts": {corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull", Message: "no such image"}},
			corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, "ErrImagePull: no such image"},
	} {
		t.Run(name, func(t *testing.T) {
			client := fake.NewClientset(sourcePod())
			setStatus(client, tc.dump, tc.upload)
			s := newSidecars(client)
			s.Helpers.Timeout = 50 * time.Millisecond
			var log bytes.Buffer
			res, err := s.Run(context.Background(), sidecarTarget(), "n", slog.New(slog.NewTextHandler(&log, nil)), func(int64) {})
			if tc.want == "" {
				if err != nil || res != (sidecar.Result{Location: "ftp:/x", SizeBytes: 7}) {
					t.Errorf("Run = %+v, %v", res, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want %q", err, tc.want)
			}
			if strings.Contains(log.String(), "s3cret-pw") {
				t.Errorf("the log contains the password:\n%s", log.String())
			}

			// The pod is gone, and the Secret would be garbage collected.
			if _, err := client.CoreV1().Pods("db").Get(context.Background(), "mongo-0-backup-helper", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Errorf("sidecar pod still exists (%v)", err)
			}
			secrets, _ := client.CoreV1().Secrets("db").List(context.Background(), metav1.ListOptions{})
			if len(secrets.Items) != 1 {
				t.Fatalf("secrets = %+v, want 1", secrets.Items)
			}
			sec := secrets.Items[0]
			if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != "uid-1" || sec.OwnerReferences[0].Kind != "Pod" {
				t.Errorf("ownerReferences = %+v", sec.OwnerReferences)
			}
			if len(sec.StringData) != 1 || sec.StringData[config.EnvFTPPassword] != "s3cret-pw" {
				t.Errorf("data = %v", sec.StringData)
			}
			// oap-backup has only the permission to create Secrets.
			for _, a := range client.Actions() {
				if a.GetResource().Resource == "secrets" && a.GetVerb() != "create" && a.GetVerb() != "list" {
					t.Errorf("unexpected %s on secrets", a.GetVerb())
				}
			}
		})
	}
}

func TestSidecarRunCancelled(t *testing.T) {
	client := fake.NewClientset(sourcePod())
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	setStatus(client, running, running)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := newSidecars(client).Run(ctx, sidecarTarget(), "n", slog.New(slog.DiscardHandler), func(int64) {})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v", err)
	}
	for _, a := range client.Actions() {
		d, ok := a.(k8stesting.DeleteActionImpl)
		// The second delete (the first one is for a stale pod) leaves the
		// upload its grace period.
		if ok && d.DeleteOptions.GracePeriodSeconds == nil {
			return
		}
	}
	t.Error("the pod was not deleted gracefully")
}

func TestSidecarCheck(t *testing.T) {
	s := newSidecars(nil)
	if err := s.Check(sidecarTarget()); err != nil {
		t.Errorf("Check = %v", err)
	}
	s.Config.Storage = config.StorageS3
	if err := s.Check(sidecarTarget()); err == nil || !strings.Contains(err.Error(), "S3_ACCESS_KEY") {
		t.Errorf("S3 without keys: %v", err)
	}
	s.Image = ""
	if err := s.Check(sidecarTarget()); err == nil || !strings.Contains(err.Error(), "--sidecar_image") {
		t.Errorf("no image: %v", err)
	}
	if err := s.Check(annotations.Target{Mode: annotations.ModeExec}); err != nil {
		t.Errorf("exec mode: %v", err)
	}
}

func TestSPDYUnavailable(t *testing.T) {
	for msg, want := range map[string]bool{
		"unable to upgrade connection: not found":   true,
		"error sending request: dial tcp: refused":  true,
		"command terminated with exit code 1":       false,
		"error reading from error stream: i/o time": false,
	} {
		if got := spdyUnavailable(errors.New(msg)); got != want {
			t.Errorf("spdyUnavailable(%q) = %v", msg, got)
		}
	}
}
