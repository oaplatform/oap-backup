package kube

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// The command may be a script from a Secret. It is part of the request URL,
// which client-go puts into some of its errors.
func TestExecErrorHidesCommand(t *testing.T) {
	refused := httptest.NewServer(http.NotFoundHandler())
	refused.Close()
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "no exec here", http.StatusInternalServerError)
	}))
	defer failing.Close()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	for name, tc := range map[string]struct {
		ctx context.Context
		url string
	}{
		"refused":   {context.Background(), refused.URL},
		"failing":   {context.Background(), failing.URL},
		"cancelled": {cancelled, failing.URL},
	} {
		cfg := &rest.Config{Host: tc.url}
		client, err := kubernetes.NewForConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ex := &RemoteExecutor{Config: cfg, Client: client}
		err = ex.Exec(tc.ctx, "db", "pg-0", "main", []string{"sh", "-c", "PASSWORD=s3cret dump"}, nil, io.Discard, io.Discard)
		if err == nil || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s: err = %v, want an error without the command", name, err)
		}
		t.Log(err)
	}
}
