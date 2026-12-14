package kube

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

	// sidecarUser runs oap-backup's own containers: the user of its image.
	sidecarUser = 65532
	// sidecarGrace is how long an upload that is stopped may take to remove
	// what it has already sent.
	sidecarGrace = 30
)

// Scripts of a sidecar pod. $1 is the backup command, or the path of its
// script.
const (
	prepareScript = "mkfifo -m 666 " + sidecar.Dir + "/" + sidecar.DumpPipe +
		" && : >" + sidecar.Dir + "/" + sidecar.ExitFile + " && chmod 666 " + sidecar.Dir + "/" + sidecar.ExitFile

	dumpInline = `sh -c "$1"` + dumpRest
	dumpScript = `sh "$1"` + dumpRest
	dumpRest   = " </dev/null >" + sidecar.Dir + "/" + sidecar.DumpPipe + `
rc=$?
echo "$rc" >` + sidecar.Dir + "/" + sidecar.ExitFile + `
exit "$rc"`
)

// Sidecars runs backups in sidecar mode: in a pod like a helper pod, with a
// second container that uploads the output of the backup command. The dump
// does not pass through the Kubernetes API or this process.
type Sidecars struct {
	Helpers *Helpers
	// Image is the oap-backup image; empty disables sidecar mode.
	Image string
	// Config provides the storage configuration and BackupTimeout.
	Config config.Config
}

// Check reports why t cannot be backed up with this configuration, or nil.
func (s *Sidecars) Check(t annotations.Target) error {
	switch {
	case !t.Sidecar():
		return nil
	case s.Image == "":
		return fmt.Errorf("annotation %s: %s requires the oap-backup flag --sidecar_image", annotations.Mode, annotations.ModeSidecar)
	case s.Config.Storage == config.StorageS3 && (s.Config.S3.AccessKey == "" || s.Config.S3.SecretKey == ""):
		return fmt.Errorf("annotation %s: %s requires $%s and $%s: the pod has no access to oap-backup's IAM role",
			annotations.Mode, annotations.ModeSidecar, config.EnvS3AccessKey, config.EnvS3SecretKey)
	}
	return nil
}

// build returns the pod that backs up t, whose source pod is src, as file
// name. secret names the Secret with the storage credentials; empty if there
// are none.
func (s *Sidecars) build(src *corev1.Pod, t annotations.Target, name, secret string) (*corev1.Pod, error) {
	pod, err := BuildHelperPod(src, t.Container, t.ExternalImage, nil)
	if err != nil {
		return nil, err
	}
	pipeMount := corev1.VolumeMount{Name: pipeVolume, MountPath: sidecar.Dir}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: pipeVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})

	dump := &pod.Spec.Containers[0]
	script, arg := dumpInline, t.Command
	if !t.CommandFrom.IsZero() {
		// Mounted, so that the script does not show up in the pod spec.
		script, arg = dumpScript, scriptDir+"/"+scriptFile
		pod.Spec.Volumes = append(pod.Spec.Volumes, scriptSource(t.CommandFrom))
		dump.VolumeMounts = append(dump.VolumeMounts, corev1.VolumeMount{Name: scriptVolume, MountPath: scriptDir, ReadOnly: true})
	}
	dump.Command = literal("sh", "-c", script, "oap-backup", arg)
	dump.VolumeMounts = append(dump.VolumeMounts, pipeMount)

	user, yes, no := int64(sidecarUser), true, false
	security := &corev1.SecurityContext{
		RunAsUser: &user, RunAsNonRoot: &yes, AllowPrivilegeEscalation: &no, ReadOnlyRootFilesystem: &yes,
		Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
	upload := corev1.Container{
		Name:    UploadContainer,
		Image:   s.Image,
		Command: []string{"/oap-backup"},
		Args: literal(sidecar.Args(s.Config, pipeline.File{
			Dir: t.FileFolder, Name: name, Codec: t.Codec(), Level: t.CompressionLevel,
		})...),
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
		Name: prepareInit, Image: s.Image, Command: []string{"sh", "-c", prepareScript},
		VolumeMounts: []corev1.VolumeMount{pipeMount}, SecurityContext: security.DeepCopy(),
	}}

	// Run deletes the pod in time; the deadline is for the case that
	// oap-backup is gone and does not come back.
	grace, deadline := int64(sidecarGrace), int64((s.Config.BackupTimeout+time.Minute)/time.Second)
	pod.Spec.TerminationGracePeriodSeconds = &grace
	pod.Spec.ActiveDeadlineSeconds = &deadline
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

// scriptSource is the volume with the script that ref points at.
func scriptSource(ref annotations.Ref) corev1.Volume {
	items := []corev1.KeyToPath{{Key: ref.Field, Path: scriptFile}}
	v := corev1.Volume{Name: scriptVolume}
	if ref.Kind == annotations.RefSecret {
		v.Secret = &corev1.SecretVolumeSource{SecretName: ref.Name, Items: items}
	} else {
		v.ConfigMap = &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name}, Items: items,
		}
	}
	return v
}

// Run backs up t as file name in its folder and waits for the result. The
// pod, and with it the Secret with the storage credentials, is always
// deleted; if the upload is still running then, it removes what it has sent.
// The output of the backup command's stderr goes to log, and uploaded is
// called with the number of bytes sent so far.
func (s *Sidecars) Run(ctx context.Context, t annotations.Target, name string, log *slog.Logger, uploaded func(total int64)) (sidecar.Result, error) {
	if err := s.Check(t); err != nil {
		return sidecar.Result{}, err
	}
	h := s.Helpers
	src, err := h.Client.CoreV1().Pods(t.Namespace).Get(ctx, t.Pod, metav1.GetOptions{})
	if err != nil {
		return sidecar.Result{}, fmt.Errorf("reading source pod: %w", err)
	}
	credentials := s.Config.StorageSecrets()
	secret := ""
	if len(credentials) > 0 {
		// A name of its own for every attempt: the Secret of the previous
		// one may not have been garbage collected yet.
		secret = strings.TrimRight(truncateName(HelperPodName(t.Pod), 240), "-.") + "-" + rand.String(8)
	}
	manifest, err := s.build(src, t, name, secret)
	if err != nil {
		return sidecar.Result{}, err
	}
	if err := h.deleteAndWait(ctx, t.Namespace, manifest.Name); err != nil {
		return sidecar.Result{}, fmt.Errorf("removing stale helper pod %s: %w", manifest.Name, err)
	}
	pod, err := h.Client.CoreV1().Pods(t.Namespace).Create(ctx, manifest, metav1.CreateOptions{})
	if err != nil {
		return sidecar.Result{}, fmt.Errorf("creating sidecar pod %s: %w", manifest.Name, err)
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
			return sidecar.Result{}, err
		}
	}
	if err := h.waitStarted(ctx, pod); err != nil {
		return sidecar.Result{}, err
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
			var p sidecar.Progress
			if json.Unmarshal([]byte(line), &p) == nil && p.UploadedBytes != nil {
				uploaded(*p.UploadedBytes)
				return
			}
			log.Info("upload container log", "pod", pod.Name, "line", line)
		})
	}()

	res, err := s.waitUploaded(ctx, pod)
	// The containers have ended, so their logs end too.
	ended := make(chan struct{})
	go func() {
		logs.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
	}
	return res, err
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

// waitUploaded waits until the upload container has ended and returns its
// result.
func (s *Sidecars) waitUploaded(ctx context.Context, pod *corev1.Pod) (sidecar.Result, error) {
	var res sidecar.Result
	var dumpFailed time.Time
	err := s.Helpers.watchPod(ctx, pod, 0, func(p *corev1.Pod) (bool, error) {
		dump, upload := terminated(p, HelperContainer), terminated(p, UploadContainer)
		if upload != nil {
			var err error
			res, err = uploadResult(upload)
			if err != nil && dump != nil && dump.ExitCode != 0 && dump.Reason != "Error" {
				// E.g. OOMKilled: the upload container cannot know.
				err = fmt.Errorf("%w; container %s: %s", err, HelperContainer, terminatedText(dump))
			}
			return true, err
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
		return false, nil
	})
	if err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("the backup in sidecar pod %s did not finish: %w", pod.Name, err)
		}
		return sidecar.Result{}, err
	}
	return res, nil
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

// uploadResult reads the termination message of the upload container.
func uploadResult(t *corev1.ContainerStateTerminated) (sidecar.Result, error) {
	var res sidecar.Result
	if err := json.Unmarshal([]byte(t.Message), &res); err != nil {
		return sidecar.Result{}, fmt.Errorf("container %s ended without a result: %s", UploadContainer, terminatedText(t))
	}
	switch {
	case res.Error != "":
		return sidecar.Result{}, errors.New(res.Error)
	case t.ExitCode != 0:
		return sidecar.Result{}, fmt.Errorf("container %s: %s", UploadContainer, terminatedText(t))
	}
	return res, nil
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
