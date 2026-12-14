// Package kube wraps the Kubernetes operations oap-backup needs: exec into a
// container and managing helper pods.
package kube

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

// Executor runs a command inside a container, streaming its output.
type Executor interface {
	// Exec runs command in namespace/pod/container. A command that exits
	// non-zero yields an *ExitError. stdin may be nil.
	//
	// A nil error does not prove that stdout is complete: if it is read more
	// slowly than the command writes, Kubernetes can drop its end and still
	// report success (kubernetes/kubernetes#142376).
	Exec(ctx context.Context, namespace, pod, container string, command []string, stdin io.Reader, stdout, stderr io.Writer) error
}

// ExitError reports a command that ran but exited with a non-zero code.
type ExitError struct {
	Code int
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("command exited with code %d", e.Code)
}

// RemoteExecutor implements Executor with the pods/exec subresource. Unlike
// kubectl exec it prefers SPDY and falls back to WebSocket: client-go's
// WebSocket client drops the connection when stdout is not read for 61
// seconds, which a slow backup storage can cause
// (kubernetes/kubernetes#144260).
type RemoteExecutor struct {
	Config *rest.Config
	Client kubernetes.Interface
}

// Exec implements Executor.
func (e *RemoteExecutor) Exec(ctx context.Context, namespace, pod, container string, command []string, stdin io.Reader, stdout, stderr io.Writer) error {
	req := e.Client.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(namespace).
		Name(pod).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: container,
			Command:   command,
			Stdin:     stdin != nil,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)

	ws, err := remotecommand.NewWebSocketExecutor(e.Config, "GET", req.URL().String())
	if err != nil {
		return fmt.Errorf("creating websocket executor: %w", err)
	}
	spdy, err := remotecommand.NewSPDYExecutor(e.Config, "POST", req.URL())
	if err != nil {
		return fmt.Errorf("creating spdy executor: %w", err)
	}
	executor, err := remotecommand.NewFallbackExecutor(spdy, ws, func(err error) bool {
		return ctx.Err() == nil && spdyUnavailable(err)
	})
	if err != nil {
		return fmt.Errorf("creating exec fallback executor: %w", err)
	}

	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: stdout, Stderr: stderr})
	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) && exitErr.Exited() {
		return &ExitError{Code: exitErr.ExitStatus()}
	}
	return withoutQuery(err, req.URL())
}

// withoutQuery removes the query of the exec request from the text of err:
// it contains the command, which may be a script from a Secret and must not
// end up in a log. client-go quotes the URL when it cannot connect.
func withoutQuery(err error, u *url.URL) error {
	if err == nil || u.RawQuery == "" || !strings.Contains(err.Error(), u.RawQuery) {
		return err
	}
	return &redactedError{strings.ReplaceAll(err.Error(), "?"+u.RawQuery, ""), err}
}

type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// spdyUnavailable reports whether err means that no SPDY connection was
// established. The command has not been started then, since that needs the
// connection's streams, so it is safe to try again with WebSocket. client-go
// has no error type for it.
func spdyUnavailable(err error) bool {
	if httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err) {
		return true
	}
	msg := err.Error()
	return strings.HasPrefix(msg, "unable to upgrade connection") || strings.HasPrefix(msg, "error sending request")
}
