package config

import (
	"bytes"
	"errors"
	"flag"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadFTPDefaults(t *testing.T) {
	cfg, err := Load([]string{"--sidecar_image= oap-backup:1 ", "--ftp_addr=ftp:21", "--ftp_user=backup"}, env(map[string]string{EnvFTPPassword: "secret"}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Storage != StorageFTP {
		t.Errorf("Storage = %q, want ftp", cfg.Storage)
	}
	if cfg.FTP.Addr != "ftp:21" || cfg.FTP.User != "backup" || cfg.FTP.Password != "secret" || cfg.FTP.Folder != "/" {
		t.Errorf("unexpected FTP config: %+v", cfg.FTP)
	}
	if cfg.Refresh != 60*time.Second || cfg.DefaultSchedule != "@daily" || cfg.Timezone != time.UTC {
		t.Errorf("unexpected defaults: refresh=%s schedule=%q tz=%s", cfg.Refresh, cfg.DefaultSchedule, cfg.Timezone)
	}
	if cfg.MaxConcurrent != 2 || cfg.Retries != 2 || cfg.RetryDelay != 5*time.Minute || cfg.BackupTimeout != time.Hour {
		t.Errorf("unexpected run defaults: %+v", cfg)
	}
	if cfg.SidecarImage != "oap-backup:1" {
		t.Errorf("SidecarImage = %q", cfg.SidecarImage)
	}
	if cfg.MetricsPort != 9090 {
		t.Errorf("MetricsPort = %d, want 9090", cfg.MetricsPort)
	}
}

func TestLoadS3(t *testing.T) {
	cfg, err := Load([]string{
		"--storage=S3", "--s3_endpoint=minio:9000", "--s3_bucket=backups", "--s3_prefix=prod", "--s3_insecure",
		"--timezone=Europe/Kyiv", "--sidecar_image=oap-backup:1",
	}, env(map[string]string{EnvS3AccessKey: "ak", EnvS3SecretKey: "sk"}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Storage != StorageS3 {
		t.Errorf("Storage = %q, want s3", cfg.Storage)
	}
	want := S3{Endpoint: "minio:9000", Bucket: "backups", Prefix: "prod", Insecure: true, AccessKey: "ak", SecretKey: "sk", PartSize: 64 << 20}
	if cfg.S3 != want {
		t.Errorf("S3 = %+v, want %+v", cfg.S3, want)
	}
	if cfg.Timezone.String() != "Europe/Kyiv" {
		t.Errorf("Timezone = %s", cfg.Timezone)
	}
}

func TestLoadErrors(t *testing.T) {
	cases := map[string][]string{
		"missing ftp addr":    {},
		"missing s3 bucket":   {"--storage=s3", "--s3_endpoint=x"},
		"missing s3 endpoint": {"--storage=s3", "--s3_bucket=x"},
		"unknown storage":     {"--storage=gcs"},
		"bad timezone":        {"--ftp_addr=x:21", "--timezone=Mars/Base"},
		"zero refresh":        {"--ftp_addr=x:21", "--refresh=0s"},
		"zero concurrency":    {"--ftp_addr=x:21", "--max_concurrent=0"},
		"negative retries":    {"--ftp_addr=x:21", "--retries=-1"},
		"bad port":            {"--ftp_addr=x:21", "--metrics_port=70000"},
		"empty schedule":      {"--ftp_addr=x:21", "--default_schedule= "},
		"small s3 part":       {"--storage=s3", "--s3_endpoint=x", "--s3_bucket=x", "--s3_part_size=4"},
		"stale = timeout":     {"--ftp_addr=x:21", "--stale_upload_age=1h", "--backup_timeout=1h"},
		"removed tmp_dir":     {"--ftp_addr=x:21", "--tmp_dir=/tmp"},
		"extra args":          {"--ftp_addr=x:21", "oops"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			args = append([]string{"--sidecar_image=oap-backup:1"}, args...)
			if _, err := Load(args, env(nil)); err == nil {
				t.Fatalf("Load(%s) succeeded, want error", strings.Join(args, " "))
			}
		})
	}

	s3 := []string{"--sidecar_image=i", "--storage=s3", "--s3_endpoint=x", "--s3_bucket=x"}
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
		want string
	}{
		"no sidecar image": {[]string{"--ftp_addr=x:21"}, nil, "--sidecar_image is required"},
		"s3 without keys":  {s3, nil, "S3_ACCESS_KEY"},
		"s3 half a key":    {s3, map[string]string{EnvS3AccessKey: "ak"}, "S3_SECRET_KEY"},
	} {
		if _, err := Load(tc.args, env(tc.env)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
}

func TestUsage(t *testing.T) {
	var buf bytes.Buffer
	Usage(&buf)
	out := buf.String()
	for _, want := range []string{
		"--ftp_addr string", "--s3_endpoint string", "--storage string", "(default ftp)",
		"--backup_timeout duration", "(default 1h0m0s)", "--ftp_tls ", "--metrics_port int", "(default 9090)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("usage does not contain %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "(default false)") || strings.Contains(out, "  -ftp") {
		t.Errorf("usage must not show false defaults or single-dash flags:\n%s", out)
	}
	// Sorted by name.
	if strings.Index(out, "--backup_timeout") > strings.Index(out, "--timezone") {
		t.Errorf("usage is not sorted:\n%s", out)
	}
}

func TestLoadHelp(t *testing.T) {
	for _, arg := range []string{"-h", "--help"} {
		if _, err := Load([]string{"--storage=s3", arg}, env(nil)); !errors.Is(err, flag.ErrHelp) {
			t.Errorf("Load(%s) err = %v, want flag.ErrHelp", arg, err)
		}
	}
}

// The storage flags survive the way through the command line of a sidecar
// pod, and the credentials are not on it.
func TestStorageArgs(t *testing.T) {
	secrets := env(map[string]string{EnvFTPPassword: "pw-secret", EnvS3AccessKey: "ak-secret", EnvS3SecretKey: "sk-secret"})
	for name, args := range map[string][]string{
		"ftp": {"--ftp_addr=ftp:21", "--ftp_user=u", "--ftp_folder=/b", "--ftp_tls", "--ftp_timeout=5s"},
		"s3":  {"--storage=s3", "--s3_endpoint=e", "--s3_bucket=b", "--s3_prefix=p", "--s3_region=r", "--s3_insecure", "--s3_part_size=16"},
	} {
		image := "--sidecar_image=i"
		cfg, err := Load(append([]string{image}, args...), secrets)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		rendered := cfg.StorageArgs()
		if strings.Contains(strings.Join(rendered, " "), "secret") {
			t.Errorf("%s: credentials in %v", name, rendered)
		}
		creds := cfg.StorageSecrets()
		again, err := Load(append([]string{image}, rendered...), env(creds))
		if err != nil || again.Storage != cfg.Storage || again.FTP != cfg.FTP || again.S3 != cfg.S3 {
			t.Errorf("%s: got %+v, %v; want %+v", name, again, err, cfg)
		}
		if want := map[string]int{"ftp": 1, "s3": 2}[name]; len(creds) != want {
			t.Errorf("%s: %d credentials, want %d", name, len(creds), want)
		}
	}
}
