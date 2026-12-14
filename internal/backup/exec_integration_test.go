//go:build integration

package backup

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"oap-backup/internal/kube"
)

// slowWriter reads like a slow backup storage.
type slowWriter struct {
	n     int
	rate  int           // bytes per second; 0 = unlimited
	pause time.Duration // once, after the first megabyte
}

func (w *slowWriter) Write(p []byte) (int, error) {
	w.n += len(p)
	if w.pause > 0 && w.n > 1<<20 {
		time.Sleep(w.pause)
		w.pause = 0
	}
	if w.rate > 0 {
		time.Sleep(time.Second * time.Duration(len(p)) / time.Duration(w.rate))
	}
	return len(p), nil
}

// TestExecCheckedCluster runs commands in a pod of a real cluster
// ($OAP_TEST_KUBECONFIG) and reads their output so slowly that a plain exec
// loses its end or its connection. It takes about 90 seconds.
func TestExecCheckedCluster(t *testing.T) {
	path := os.Getenv("OAP_TEST_KUBECONFIG")
	if path == "" {
		t.Skip("OAP_TEST_KUBECONFIG not set")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", path)
	if err != nil {
		t.Fatal(err)
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel) // the parallel subtests outlive this function
	pods := client.CoreV1().Pods("default")
	zero := int64(0)
	pod, err := pods.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "oap-backup-it-"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "main", Image: "busybox:1.37", Command: []string{"sleep", "infinity"},
		}}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pods.Delete(context.Background(), pod.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	})
	for pod.Status.Phase != corev1.PodRunning {
		time.Sleep(time.Second)
		if pod, err = pods.Get(ctx, pod.Name, metav1.GetOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	r := &Runner{Exec: &kube.RemoteExecutor{Config: cfg, Client: client}}
	const size = 32 << 20
	for name, tc := range map[string]struct {
		command string
		out     *slowWriter
		size    int
		code    int
	}{
		"fast":         {"head -c 33554432 /dev/zero", &slowWriter{}, size, 0},
		"1 MiB/s":      {"head -c 33554432 /dev/zero", &slowWriter{rate: 1 << 20}, size, 0},
		"pause of 75s": {"head -c 33554432 /dev/zero", &slowWriter{pause: 75 * time.Second}, size, 0},
		"exit code":    {"echo partial; exit 7", &slowWriter{}, len("partial\n"), 7},
		"no output":    {"true", &slowWriter{}, 0, 0},
		"reads stdin":  {"cat; echo done", &slowWriter{}, len("done\n"), 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var stderr strings.Builder
			err := r.execChecked(ctx, pod.Namespace, pod.Name, "main", tc.command, tc.out, io.Writer(&stderr))
			var exitErr *kube.ExitError
			if tc.code != 0 {
				if !errors.As(err, &exitErr) || exitErr.Code != tc.code {
					t.Errorf("err = %v, want exit code %d", err, tc.code)
				}
			} else if err != nil {
				t.Errorf("err = %v", err)
			}
			if tc.out.n != tc.size {
				t.Errorf("read %d bytes, want %d", tc.out.n, tc.size)
			}
		})
	}
}
