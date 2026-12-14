package kube

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"

	"oap-backup/internal/annotations"
	"oap-backup/internal/config"
	"oap-backup/internal/pipeline"
	"oap-backup/internal/sidecar"
)

const (
	// UploadContainer is the container of a sidecar pod that uploads the
	// output of the backup command, which runs in HelperContainer.
	UploadContainer = "oap-backup-upload"
	prepareInit     = "oap-backup-prepare"

	pipeVolume   = "oap-backup-pipe"
	scriptVolume = "oap-backup-script"
	scriptDir    = "/oap-backup-script"
	scriptFile   = "script"
	// The parts command of a partitioned backup, if it is a script.
	partsScriptVolume = "oap-backup-parts-script"
	partsScriptDir    = "/oap-backup-parts-script"

	// sidecarUser runs oap-backup's own containers: the user of its image.
	sidecarUser = 65532
	// sidecarGrace is how long an upload that is stopped may take to remove
	// what it has already sent.
	sidecarGrace = 30
)

// Scripts of a sidecar pod. $1 is the backup command, or the path of its
// script. For a partitioned backup see sidecar.PartsLoop.
const (
	prepareScript = "mkfifo -m 666 " + sidecar.Dir + "/" + sidecar.DumpPipe +
		" && : >" + sidecar.Dir + "/" + sidecar.ExitFile + " && chmod 666 " + sidecar.Dir + "/" + sidecar.ExitFile

	preparePartsScript = "mkfifo -m 666 " + sidecar.Dir + "/" + sidecar.NextPipe

	dumpInline = `sh -c "$1"` + dumpRest
	// An empty script would be an empty backup.
	dumpScript = `{ if [ -s "$1" ]; then sh "$1"; else echo "the script of the backup command is empty" >&2; false; fi; }` + dumpRest
	dumpRest   = " </dev/null >" + sidecar.Dir + "/" + sidecar.DumpPipe + `
rc=$?
echo "$rc" >` + sidecar.Dir + "/" + sidecar.ExitFile + `
exit "$rc"`
)

// Sidecars runs backups: each in a helper pod with a second container that
// uploads the output of the backup command. The dump does not pass through
// the Kubernetes API or this process.
type Sidecars struct {
	Helpers *Helpers
	// Config provides the storage configuration, SidecarImage and
	// BackupTimeout.
	Config config.Config
}

// build returns the pod that backs up t, whose source pod is src, as file
// name. secret names the Secret with the storage credentials; empty if there
// are none.
func (s *Sidecars) build(src *corev1.Pod, t annotations.Target, name, secret string) (*corev1.Pod, error) {
	pod, err := s.buildBase(src, t, secret, nil, prepareScript, sidecar.Args(s.Config, pipeline.File{
		Dir: t.FileFolder, Name: name, Codec: t.Codec(), Level: t.CompressionLevel,
	}))
	if err != nil {
		return nil, err
	}
	dump := &pod.Spec.Containers[0]
	script, arg := dumpInline, t.Command
	if !t.CommandFrom.IsZero() {
		// Mounted, so that the script does not show up in the pod spec.
		script, arg = dumpScript, mountScript(pod, dump, t.CommandFrom, scriptVolume, scriptDir)
	}
	dump.Command = literal("sh", "-c", script, "oap-backup", arg)

	// Run deletes the pod in time; the deadline is for the case that
	// oap-backup is gone and does not come back.
	deadline := int64((s.Config.BackupTimeout + time.Minute) / time.Second)
	pod.Spec.ActiveDeadlineSeconds = &deadline
	return pod, nil
}

// buildParts returns the pod for a partitioned backup of t. stored are the
// parts on the storage; env describes them to the parts command.
//
// The upload container is in charge: it gets both commands and has the other
// container run them. It also keeps to BackupTimeout. The pod has no deadline,
// since nobody knows how many parts there are.
func (s *Sidecars) buildParts(src *corev1.Pod, t annotations.Target, stored []sidecar.StoredPart, secret string) (*corev1.Pod, error) {
	job := sidecar.PartsJob{
		Dir: t.FileFolder, Suffix: t.Suffix(), Codec: t.Codec(), Level: t.CompressionLevel, Timeout: s.Config.BackupTimeout,
		PartsCommand: sidecar.Script{Text: t.PartsCommand}, Command: sidecar.Script{Text: t.Command}, Stored: stored,
	}
	if !t.PartsCommandFrom.IsZero() {
		job.PartsCommand = sidecar.Script{File: partsScriptDir + "/" + scriptFile}
	}
	if !t.CommandFrom.IsZero() {
		job.Command = sidecar.Script{File: scriptDir + "/" + scriptFile}
	}
	pod, err := s.buildBase(src, t, secret, partsEnv(stored), preparePartsScript, sidecar.PartsArgs(s.Config, job))
	if err != nil {
		return nil, err
	}
	pod.Spec.Containers[0].Command = literal("sh", "-c", sidecar.PartsLoop)
	upload := &pod.Spec.Containers[1]
	if !t.PartsCommandFrom.IsZero() {
		mountScript(pod, upload, t.PartsCommandFrom, partsScriptVolume, partsScriptDir)
	}
	if !t.CommandFrom.IsZero() {
		mountScript(pod, upload, t.CommandFrom, scriptVolume, scriptDir)
	}
	return pod, nil
}

// partsEnv describes the stored parts to the parts command:
// PART_COUNT, and PART<X>_ID / PART<X>_MT for X in [0, PART_COUNT).
func partsEnv(stored []sidecar.StoredPart) []corev1.EnvVar {
	env := []corev1.EnvVar{{Name: "PART_COUNT", Value: strconv.Itoa(len(stored))}}
	for i, p := range stored {
		prefix := "PART" + strconv.Itoa(i)
		env = append(env,
			corev1.EnvVar{Name: prefix + "_ID", Value: p.ID},
			corev1.EnvVar{Name: prefix + "_MT", Value: p.MT},
		)
	}
	return env
}

// buildBase returns a helper pod for t with the upload container, which runs
// args, as the second one. The first one still needs a command; env is added
// to its environment. prepare runs before both.
func (s *Sidecars) buildBase(src *corev1.Pod, t annotations.Target, secret string, env []corev1.EnvVar, prepare string, args []string) (*corev1.Pod, error) {
	pod, err := BuildHelperPod(src, t.Container, t.ExternalImage, env)
	if err != nil {
		return nil, err
	}
	pipeMount := corev1.VolumeMount{Name: pipeVolume, MountPath: sidecar.Dir}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: pipeVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, pipeMount)

	user, yes, no := int64(sidecarUser), true, false
	security := &corev1.SecurityContext{
		RunAsUser: &user, RunAsNonRoot: &yes, AllowPrivilegeEscalation: &no, ReadOnlyRootFilesystem: &yes,
		Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
	upload := corev1.Container{
		Name:            UploadContainer,
		Image:           s.Config.SidecarImage,
		Command:         []string{"/oap-backup"},
		Args:            literal(args...),
		VolumeMounts:    []corev1.VolumeMount{pipeMount},
		SecurityContext: security,
	}
	if secret != "" {
		upload.EnvFrom = []corev1.EnvFromSource{{
			SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: secret}},
		}}
	}
	pod.Spec.Containers = append(pod.Spec.Containers, upload)
	pod.Spec.InitContainers = []corev1.Container{{
		Name: prepareInit, Image: s.Config.SidecarImage, Command: []string{"sh", "-c", prepare},
		VolumeMounts: []corev1.VolumeMount{pipeMount}, SecurityContext: security.DeepCopy(),
	}}
	grace := int64(sidecarGrace)
	pod.Spec.TerminationGracePeriodSeconds = &grace
	return pod, nil
}

// literal protects args from Kubernetes, which expands $(VAR) in a
// container's command and turns $$ into $.
func literal(args ...string) []string {
	out := make([]string, len(args))
	for i, arg := range args {
		out[i] = strings.ReplaceAll(arg, "$", "$$")
	}
	return out
}

// mountScript mounts the script that ref points at into container c of pod,
// as volume name below dir, and returns its path.
func mountScript(pod *corev1.Pod, c *corev1.Container, ref annotations.Ref, name, dir string) string {
	items := []corev1.KeyToPath{{Key: ref.Field, Path: scriptFile}}
	v := corev1.Volume{Name: name}
	if ref.Kind == annotations.RefSecret {
		v.Secret = &corev1.SecretVolumeSource{SecretName: ref.Name, Items: items}
	} else {
		v.ConfigMap = &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name}, Items: items,
		}
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, v)
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: name, MountPath: dir, ReadOnly: true})
	return dir + "/" + scriptFile
}

// Run backs up t as file name in its folder and waits for the result. The
// output of the backup command's stderr goes to log, and uploaded is called
// with the number of bytes sent so far.
func (s *Sidecars) Run(ctx context.Context, t annotations.Target, name string, log *slog.Logger, uploaded func(total int64)) (sidecar.Result, error) {
	ended, err := s.run(ctx, t, log,
		func(src *corev1.Pod, secret string) (*corev1.Pod, error) { return s.build(src, t, name, secret) },
		func(e sidecar.Event) {
			if e.UploadedBytes != nil {
				uploaded(*e.UploadedBytes)
			}
		})
	if err != nil {
		return sidecar.Result{}, err
	}
	var res sidecar.Result
	if err := ended.result(&res, &res.Error); err != nil {
		return sidecar.Result{}, err
	}
	return res, nil
}

// RunParts makes a partitioned backup of t and waits for the result, which
// is also valid with an error: it then says what was done. stored are the
// parts on the storage. The output of the commands' stderr goes to log, and
// handle is called for every event.
func (s *Sidecars) RunParts(ctx context.Context, t annotations.Target, stored []sidecar.StoredPart, log *slog.Logger, handle func(sidecar.Event)) (sidecar.PartsResult, error) {
	ended, err := s.run(ctx, t, log,
		func(src *corev1.Pod, secret string) (*corev1.Pod, error) { return s.buildParts(src, t, stored, secret) },
		handle)
	if err != nil {
		return sidecar.PartsResult{}, err
	}
	var res sidecar.PartsResult
	err = ended.result(&res, &res.Error)
	return res, err
}

// run creates the pod that build returns for t's source pod and the name of
// the Secret with the storage credentials, and waits until its upload
// container has ended. The pod, and with it the Secret, is always deleted; if
// an upload is still running then, it removes what it has sent.
func (s *Sidecars) run(ctx context.Context, t annotations.Target, log *slog.Logger,
	build func(src *corev1.Pod, secret string) (*corev1.Pod, error), handle func(sidecar.Event)) (endedPod, error) {
	h := s.Helpers
	src, err := h.Client.CoreV1().Pods(t.Namespace).Get(ctx, t.Pod, metav1.GetOptions{})
	if err != nil {
		return endedPod{}, fmt.Errorf("reading source pod: %w", err)
	}
	credentials := s.Config.StorageSecrets()
	secret := ""
	if len(credentials) > 0 {
		// A name of its own for every attempt: the Secret of the previous
		// one may not have been garbage collected yet.
		secret = strings.TrimRight(truncateName(HelperPodName(t.Pod), 240), "-.") + "-" + rand.String(8)
	}
	manifest, err := build(src, secret)
	if err != nil {
		return endedPod{}, err
	}
	if err := h.deleteAndWait(ctx, t.Namespace, manifest.Name); err != nil {
		return endedPod{}, fmt.Errorf("removing stale helper pod %s: %w", manifest.Name, err)
	}
	pod, err := h.Client.CoreV1().Pods(t.Namespace).Create(ctx, manifest, metav1.CreateOptions{})
	if err != nil {
		return endedPod{}, fmt.Errorf("creating sidecar pod %s: %w", manifest.Name, err)
	}
	log.Info("created sidecar pod", "helper_pod", pod.Name, "image", t.ExternalImage)
	defer func() {
		// Fresh context: clean up even after a timeout or shutdown.
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := h.deletePod(delCtx, pod); err != nil {
			log.Error("deleting sidecar pod failed", "helper_pod", pod.Name, "error", err)
			return
		}
		log.Info("deleted sidecar pod", "helper_pod", pod.Name)
	}()

	if secret != "" {
		// After the pod, which then owns it: Kubernetes deletes the Secret
		// with the pod, so oap-backup needs no permission to read or delete
		// Secrets. The upload container starts once the Secret exists.
		if err := s.createSecret(ctx, pod, secret, credentials); err != nil {
			return endedPod{}, err
		}
	}
	if err := h.waitStarted(ctx, pod); err != nil {
		return endedPod{}, err
	}

	logCtx, stopLogs := context.WithCancel(ctx)
	defer stopLogs()
	var logs sync.WaitGroup
	logs.Add(2)
	go func() {
		defer logs.Done()
		s.follow(logCtx, pod, HelperContainer, log, func(line string) {
			log.Info("backup command stderr", "pod", pod.Name, "line", line)
		})
	}()
	go func() {
		defer logs.Done()
		s.follow(logCtx, pod, UploadContainer, log, func(line string) {
			var e sidecar.Event
			if json.Unmarshal([]byte(line), &e) == nil && (e.UploadedBytes != nil || e.Event != "") {
				handle(e)
				return
			}
			log.Info("upload container log", "pod", pod.Name, "line", line)
		})
	}()

	ended, err := s.waitUploaded(ctx, pod)
	// The containers have ended, so their logs end too.
	logsEnded := make(chan struct{})
	go func() {
		logs.Wait()
		close(logsEnded)
	}()
	select {
	case <-logsEnded:
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
	}
	return ended, err
}

func truncateName(name string, n int) string {
	if len(name) > n {
		return name[:n]
	}
	return name
}

// createSecret creates the Secret name with data, owned by pod.
func (s *Sidecars) createSecret(ctx context.Context, pod *corev1.Pod, name string, data map[string]string) error {
	_, err := s.Helpers.Client.CoreV1().Secrets(pod.Namespace).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: pod.Namespace,
			Labels:    map[string]string{ManagedByLabel: ManagedByValue},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: pod.UID,
			}},
		},
		Type:       corev1.SecretTypeOpaque,
		StringData: data,
	}, metav1.CreateOptions{})
	switch {
	case apierrors.IsForbidden(err):
		return fmt.Errorf("oap-backup is not allowed to create the Secret with the storage credentials (its role needs \"create\" on secrets): %w", err)
	case err != nil:
		return fmt.Errorf("creating the Secret with the storage credentials: %w", err)
	}
	return nil
}

// waitStarted waits until every container of pod has started (and possibly
// already ended), at most Timeout. The error says why one did not.
func (h *Helpers) waitStarted(ctx context.Context, pod *corev1.Pod) error {
	var last *corev1.Pod
	err := h.watchPod(ctx, pod, h.Timeout, func(p *corev1.Pod) (bool, error) {
		last = p
		if len(p.Status.ContainerStatuses) < len(p.Spec.Containers) {
			if p.Status.Phase == corev1.PodFailed {
				return false, errors.New("the pod failed")
			}
			return false, nil
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.State.Running == nil && cs.State.Terminated == nil {
				if p.Status.Phase == corev1.PodFailed {
					return false, errors.New("the pod failed")
				}
				return false, nil
			}
		}
		return true, nil
	})
	if err == nil {
		return nil
	}
	why, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	detail := `last phase=""`
	if last != nil {
		detail = fmt.Sprintf("last phase=%q", last.Status.Phase)
	}
	if reason := h.notRunningReason(why, pod.Namespace, pod.Name, last); reason != "" {
		detail += "; " + reason
	}
	return fmt.Errorf("sidecar pod %s did not start within %s (%s): %w", pod.Name, h.Timeout, detail, err)
}

// watchPod polls pod until done returns true or an error, timeout has passed
// (0: no limit besides ctx), or the pod is gone. Failing to read the pod for
// a short time is tolerated.
func (h *Helpers) watchPod(ctx context.Context, pod *corev1.Pod, timeout time.Duration, done func(*corev1.Pod) (bool, error)) error {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	const maxFailures = 30
	for failures := 0; ; {
		p, err := h.Client.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		switch {
		case err == nil && p.UID != pod.UID, apierrors.IsNotFound(err):
			return fmt.Errorf("pod %s was deleted", pod.Name)
		case err != nil:
			if failures++; failures >= maxFailures && ctx.Err() == nil {
				return fmt.Errorf("reading pod %s: %w", pod.Name, err)
			}
		default:
			failures = 0
			if ok, err := done(p); ok || err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(h.poll()):
		}
	}
}

// dumpFailedGrace is how long the upload container may take to notice and
// report that the backup command's container has failed.
const dumpFailedGrace = time.Minute

// endedPod is a pod whose upload container has ended. dump is the state of
// the other container, nil if it is still running.
type endedPod struct {
	upload, dump *corev1.ContainerStateTerminated
}

// waitUploaded waits until the upload container has ended.
func (s *Sidecars) waitUploaded(ctx context.Context, pod *corev1.Pod) (endedPod, error) {
	var ended endedPod
	var dumpFailed time.Time
	err := s.Helpers.watchPod(ctx, pod, 0, func(p *corev1.Pod) (bool, error) {
		dump, upload := terminated(p, HelperContainer), terminated(p, UploadContainer)
		if upload != nil {
			ended = endedPod{upload: upload, dump: dump}
			return true, nil
		}
		if dump != nil && dump.ExitCode != 0 {
			if dumpFailed.IsZero() {
				dumpFailed = time.Now()
			}
			if time.Since(dumpFailed) > dumpFailedGrace {
				return false, fmt.Errorf("container %s: %s", HelperContainer, terminatedText(dump))
			}
		}
		if p.Status.Phase == corev1.PodFailed {
			// E.g. evicted: the containers may have no status at all.
			return false, fmt.Errorf("sidecar pod %s failed: %s", p.Name, reasonText(p.Status.Reason, p.Status.Message))
		}
		if p.DeletionTimestamp != nil {
			// E.g. its node is gone: the containers will never report
			// that they have ended.
			return false, fmt.Errorf("sidecar pod %s is being deleted", p.Name)
		}
		return false, nil
	})
	if err != nil && ctx.Err() != nil {
		err = fmt.Errorf("the backup in sidecar pod %s did not finish: %w", pod.Name, err)
	}
	return ended, err
}

// result reads the termination message of the upload container into res.
// errText points at the error text in it, which is returned as an error.
func (e endedPod) result(res any, errText *string) error {
	var err error
	switch jsonErr := json.Unmarshal([]byte(e.upload.Message), res); {
	case jsonErr != nil:
		err = fmt.Errorf("container %s ended without a result: %s", UploadContainer, terminatedText(e.upload))
	case *errText != "":
		err = errors.New(*errText)
	case e.upload.ExitCode != 0:
		err = fmt.Errorf("container %s: %s", UploadContainer, terminatedText(e.upload))
	}
	if err != nil && e.dump != nil && e.dump.ExitCode != 0 && e.dump.Reason != "Error" {
		// E.g. OOMKilled: the upload container cannot know.
		err = fmt.Errorf("%w; container %s: %s", err, HelperContainer, terminatedText(e.dump))
	}
	return err
}

func terminated(p *corev1.Pod, container string) *corev1.ContainerStateTerminated {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == container {
			return cs.State.Terminated
		}
	}
	return nil
}

func terminatedText(t *corev1.ContainerStateTerminated) string {
	return reasonText(fmt.Sprintf("%s (exit code %d)", t.Reason, t.ExitCode), t.Message)
}

// maxLogLine is where longer lines of a container's log are split.
const maxLogLine = 16 << 10

// follow passes the log lines of a container to handle until the log ends.
// The log is informational: a backup does not fail without it.
func (s *Sidecars) follow(ctx context.Context, pod *corev1.Pod, container string, log *slog.Logger, handle func(line string)) {
	stream, err := s.Helpers.Client.CoreV1().Pods(pod.Namespace).
		GetLogs(pod.Name, &corev1.PodLogOptions{Container: container, Follow: true}).Stream(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Warn("cannot read the log of the sidecar pod (the role needs \"get\" on pods/log)", "container", container, "error", err)
		}
		return
	}
	defer stream.Close()
	r := bufio.NewReaderSize(stream, maxLogLine)
	for {
		line, _, err := r.ReadLine()
		if text := strings.TrimRight(string(line), "\r"); text != "" {
			handle(text)
		}
		if err != nil {
			if err != io.EOF && ctx.Err() == nil {
				log.Warn("reading the log of the sidecar pod failed", "container", container, "error", err)
			}
			return
		}
	}
}
