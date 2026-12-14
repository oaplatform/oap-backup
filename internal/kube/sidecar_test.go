package kube

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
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
		Namespace: "db", Pod: "mongo-0", Container: "mongo", ExternalImage: "mongo:8",
		Command: `mongodump --archive -p "$MONGO_PASSWORD" $(OPTS)`, FileFolder: "db/mongo", FileExtension: ".archive",
		Compression: annotations.Zstd, RetentionKeepLast: 3,
	}
}

func newSidecars(client *fake.Clientset) *Sidecars {
	return &Sidecars{
		Helpers: &Helpers{Client: client, Timeout: time.Second, PollInterval: time.Millisecond},
		Config: config.Config{
			SidecarImage: "oap-backup:1",
			Storage:      config.StorageFTP, BackupTimeout: time.Hour,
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

func partsTarget() annotations.Target {
	t := sidecarTarget()
	t.Parts, t.PartsCommand, t.Command = true, `list "$PART_COUNT"`, "dump {PART_ID} $X"
	return t
}

// args undoes the doubling of "$" and returns the command line of the upload
// container.
func args(pod *corev1.Pod) string {
	return strings.ReplaceAll(strings.Join(pod.Spec.Containers[1].Args, "\n"), "$$", "$")
}

func TestBuildPartsPod(t *testing.T) {
	s := newSidecars(nil)
	stored := []sidecar.StoredPart{{ID: "p1", MT: "20261101000000"}, {ID: "p2"}}
	pod, err := s.buildParts(sourcePod(), partsTarget(), stored, "creds")
	if err != nil {
		t.Fatal(err)
	}
	dump, upload := pod.Spec.Containers[0], pod.Spec.Containers[1]
	if dump.Image != "mongo:8" || strings.ReplaceAll(dump.Command[2], "$$", "$") != sidecar.PartsLoop {
		t.Errorf("dump container = %+v", dump)
	}
	env := map[string]string{}
	for _, e := range dump.Env {
		env[e.Name] = e.Value // the last one wins, as in Kubernetes
	}
	for name, want := range map[string]string{"MONGO_USER": "root", "PART_COUNT": "2",
		"PART0_ID": "p1", "PART0_MT": "20261101000000", "PART1_ID": "p2", "PART1_MT": ""} {
		if got, ok := env[name]; !ok || got != want {
			t.Errorf("%s = %q, %v; want %q", name, got, ok, want)
		}
	}
	for _, want := range []string{"upload-parts\n", "--dir=db/mongo\n", "--suffix=.archive.zst\n", "--codec=zstd\n", "--timeout=1h0m0s\n",
		`--parts_command=list "$PART_COUNT"` + "\n", "--command=dump {PART_ID} $X\n", "--stored=p1=20261101000000\n", "--stored=p2="} {
		if !strings.Contains(args(pod), want) {
			t.Errorf("args do not contain %q:\n%s", want, args(pod))
		}
	}
	if len(upload.EnvFrom) != 1 || upload.EnvFrom[0].SecretRef.Name != "creds" || len(upload.Env) != 0 {
		t.Errorf("upload container: envFrom %+v, env %+v", upload.EnvFrom, upload.Env)
	}
	if !strings.Contains(pod.Spec.InitContainers[0].Command[2], sidecar.Dir+"/"+sidecar.NextPipe) {
		t.Errorf("init container = %q", pod.Spec.InitContainers[0].Command)
	}
	// Any number of parts may take any time.
	if pod.Spec.ActiveDeadlineSeconds != nil {
		t.Errorf("deadline = %d", *pod.Spec.ActiveDeadlineSeconds)
	}

	// Scripts are mounted into the container that reads them.
	tg := partsTarget()
	tg.Command, tg.CommandFrom = "", annotations.Ref{Kind: annotations.RefSecret, Name: "scripts", Field: "dump.sh"}
	tg.PartsCommand, tg.PartsCommandFrom = "", annotations.Ref{Kind: annotations.RefConfigMap, Name: "scripts", Field: "list.sh"}
	pod, err = s.buildParts(sourcePod(), tg, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"--parts_script=" + partsScriptDir + "/script", "--script=" + scriptDir + "/script"} {
		if !strings.Contains(args(pod), want) {
			t.Errorf("args do not contain %q:\n%s", want, args(pod))
		}
	}
	keys := map[string]string{}
	for _, v := range pod.Spec.Volumes {
		if v.Secret != nil {
			keys[v.Name] = v.Secret.Items[0].Key
		}
		if v.ConfigMap != nil {
			keys[v.Name] = v.ConfigMap.Items[0].Key
		}
	}
	for _, m := range pod.Spec.Containers[1].VolumeMounts {
		if want := map[string]string{scriptDir: "dump.sh", partsScriptDir: "list.sh"}[m.MountPath]; want != "" && keys[m.Name] != want {
			t.Errorf("%s: mounted %q, want %s", m.MountPath, keys[m.Name], want)
		}
	}
	if len(pod.Spec.Containers[1].VolumeMounts) != 3 {
		t.Errorf("upload mounts = %+v", pod.Spec.Containers[1].VolumeMounts)
	}
}

// The command reads the source's data from the same PersistentVolumeClaim,
// mounted the same way on the same node.
func TestBuildPodSharesPVC(t *testing.T) {
	src := sourcePod()
	src.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "clickhouse-data"}}}}
	mounts := []corev1.VolumeMount{
		{Name: "data", MountPath: "/var/lib/clickhouse"},
		{Name: "data", MountPath: "/etc/ch.xml", SubPath: "conf/ch.xml", ReadOnly: true},
	}
	src.Spec.Containers[1].VolumeMounts = mounts
	s := newSidecars(nil)
	single, err1 := s.build(src, sidecarTarget(), "n", "")
	parts, err2 := s.buildParts(src, partsTarget(), nil, "")
	if err := errors.Join(err1, err2); err != nil {
		t.Fatal(err)
	}
	for name, pod := range map[string]*corev1.Pod{"single": single, "parts": parts} {
		if v := pod.Spec.Volumes[0]; v.Name != "data" || v.PersistentVolumeClaim == nil || v.PersistentVolumeClaim.ClaimName != "clickhouse-data" {
			t.Errorf("%s: volume = %+v", name, v)
		}
		if got := pod.Spec.Containers[0].VolumeMounts; len(got) != 3 || !reflect.DeepEqual(got[:2], mounts) {
			t.Errorf("%s: mounts = %+v", name, got)
		}
		for _, m := range pod.Spec.Containers[1].VolumeMounts {
			if m.Name == "data" {
				t.Errorf("%s: the upload container has the data mounted", name)
			}
		}
		if pod.Spec.NodeName != "node-1" || *pod.Spec.SecurityContext.FSGroup != 999 {
			t.Errorf("%s: node %q, security context %+v", name, pod.Spec.NodeName, pod.Spec.SecurityContext)
		}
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
			// oap-backup has only the permission to create Secrets, and none
			// for pods/exec.
			for _, a := range client.Actions() {
				if a.GetSubresource() == "exec" {
					t.Error("unexpected exec")
				}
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

func TestSidecarRunParts(t *testing.T) {
	const numbers = `"listed":true,"changed":3,"unchanged":1,"gone":0,"uploaded":2,"failed":1,"size_bytes":7`
	want := sidecar.PartsResult{Listed: true, Changed: 3, Unchanged: 1, Uploaded: 2, Failed: 1, SizeBytes: 7, Error: "part b: boom"}
	client := fake.NewClientset(sourcePod())
	setStatus(client, ended(0, "Completed", ""), ended(1, "Error", "{"+numbers+`,"error":"part b: boom"}`))
	res, err := newSidecars(client).RunParts(context.Background(), partsTarget(), nil, slog.New(slog.DiscardHandler), func(sidecar.Event) {})
	// What was done is known although a part failed.
	if err == nil || err.Error() != "part b: boom" || res != want {
		t.Errorf("RunParts = %+v, %v", res, err)
	}
}

// E.g. after its node has gone: nothing would ever end the wait, since a
// partitioned backup has no deadline.
func TestSidecarPodDeleted(t *testing.T) {
	client := fake.NewClientset(sourcePod())
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	setStatus(client, running, running)
	client.PrependReactor("get", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		get, ok := a.(k8stesting.GetAction)
		if !ok { // the log of a pod
			return false, nil, nil
		}
		obj, err := client.Tracker().Get(a.GetResource(), a.GetNamespace(), get.GetName())
		if err != nil {
			return true, nil, err
		}
		p := obj.(*corev1.Pod).DeepCopy()
		if p.Name != "mongo-0" {
			p.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		}
		return true, p, nil
	})
	_, err := newSidecars(client).RunParts(context.Background(), partsTarget(), nil, slog.New(slog.DiscardHandler), func(sidecar.Event) {})
	if err == nil || !strings.Contains(err.Error(), "is being deleted") {
		t.Errorf("err = %v", err)
	}
}
