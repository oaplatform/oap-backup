// Package config parses and validates command-line configuration for the
// oap-backup binary.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"
)

// Storage backend names accepted by --storage.
const (
	StorageFTP = "ftp"
	StorageS3  = "s3"
)

// Environment variables holding storage credentials. Secrets are read from
// the environment only (never from flags) so they do not show up in the pod
// spec args or in `ps` output.
const (
	EnvFTPPassword = "FTP_PASSWORD"
	EnvS3AccessKey = "S3_ACCESS_KEY"
	EnvS3SecretKey = "S3_SECRET_KEY"
)

// FTP holds the FTP storage configuration.
type FTP struct {
	Addr     string
	User     string
	Password string
	Folder   string
	TLS      bool
	Timeout  time.Duration
}

// S3 holds the S3-compatible storage configuration.
type S3 struct {
	Endpoint  string
	Bucket    string
	Prefix    string
	Region    string
	Insecure  bool
	AccessKey string
	SecretKey string
	// PartSize is the size in bytes of the parts of a multipart upload. Each
	// running upload keeps one part in memory.
	PartSize int64
}

// DefaultS3PartSize is the default S3.PartSize. With at most 10000 parts it
// allows files of up to 625 GiB.
const DefaultS3PartSize = 64 << 20

// S3 limits the size of a part to 5 MiB - 5 GiB.
const (
	minS3PartSizeMiB = 5
	maxS3PartSizeMiB = 5 << 10
)

// Config holds fully parsed and validated oap-backup configuration.
type Config struct {
	// Refresh is how often pods are re-listed and cron entries reconciled.
	Refresh time.Duration
	// Namespace restricts pod discovery to one namespace; empty means all.
	Namespace string
	// DefaultSchedule is used for pods without the oap/backup-schedule annotation.
	DefaultSchedule string
	// Timezone is the default location for cron schedules (overridable per
	// pod with a CRON_TZ= prefix in the schedule annotation).
	Timezone *time.Location

	MaxConcurrent int
	Retries       int
	RetryDelay    time.Duration
	BackupTimeout time.Duration
	HelperTimeout time.Duration
	// StaleUploadAge is the age at which retention pruning takes an
	// unfinished upload for an abandoned one. It exceeds BackupTimeout, so
	// an upload that is still running is never touched.
	StaleUploadAge time.Duration
	// SidecarImage is the oap-backup image that uploads the backups: it runs
	// in the backup pods, next to the backup command.
	SidecarImage string
	// ShutdownTimeout is how long running backups may continue after
	// SIGTERM before they are cancelled.
	ShutdownTimeout time.Duration

	Storage string
	FTP     FTP
	S3      S3

	MetricsPort int
	LogLevel    string
}

// Load parses command-line arguments into a Config, returning an error for
// malformed or inconsistent flags. args should not include the program name
// (i.e. os.Args[1:]). getenv supplies secrets; pass os.Getenv in production.
// It prints nothing; for -h / --help it returns flag.ErrHelp (see Usage).
func Load(args []string, getenv func(string) string) (Config, error) {
	return load(args, getenv, nil)
}

// Usage writes the service flags, one per line with type, description and
// default, sorted by name.
func Usage(w io.Writer) {
	_, _ = load(nil, nil, func(fs *flag.FlagSet) {
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fs.VisitAll(func(f *flag.Flag) {
			kind, usage := flag.UnquoteUsage(f)
			name := "--" + f.Name
			if kind != "" {
				name += " " + kind
			}
			if f.DefValue != "" && f.DefValue != "false" {
				usage += fmt.Sprintf(" (default %s)", f.DefValue)
			}
			fmt.Fprintf(tw, "  %s\t%s\n", name, usage)
		})
		_ = tw.Flush()
	})
}

// load defines the flags and parses args. With describe set it instead
// passes the defined flags to describe and returns, so that Load and Usage
// share one list of flags and defaults.
func load(args []string, getenv func(string) string, describe func(*flag.FlagSet)) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	fs := flag.NewFlagSet("oap-backup", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	refresh := fs.Duration("refresh", 60*time.Second, "how often to re-list pods and reconcile backup schedules")
	namespace := fs.String("namespace", "", "only discover pods in this namespace (default: all namespaces)")
	defaultSchedule := fs.String("default_schedule", "@daily", "cron schedule for pods without the oap/backup-schedule annotation")
	timezone := fs.String("timezone", "UTC", "default time zone for cron schedules (IANA name, e.g. Europe/Kyiv)")

	maxConcurrent := fs.Int("max_concurrent", 2, "maximum number of backups running at the same time")
	retries := fs.Int("retries", 2, "how many times a failed backup is retried")
	retryDelay := fs.Duration("retry_delay", 5*time.Minute, "delay between backup retries")
	backupTimeout := fs.Duration("backup_timeout", time.Hour, "timeout of a single backup attempt (backup command and upload); with oap/backup-parts: of listing the parts and of every part")
	helperTimeout := fs.Duration("helper_timeout", 2*time.Minute, "how long to wait for the containers of a backup pod to start")
	staleUploadAge := fs.Duration("stale_upload_age", 48*time.Hour, "delete unfinished uploads (ftp: .tmp files, s3: multipart uploads) older than this; must exceed --backup_timeout")
	sidecarImage := fs.String("sidecar_image", "", "oap-backup image for the backup pods, where it uploads the output of the backup command (required)")
	shutdownTimeout := fs.Duration("shutdown_timeout", 30*time.Second, "on SIGTERM, how long running backups may finish before they are cancelled")

	loadStorage := StorageFlags(fs)

	metricsPort := fs.Int("metrics_port", 9090, "TCP port for /metrics, /healthz and /run")
	logLevel := fs.String("loglevel", "info", "log level: debug, info, warn, or error")

	if describe != nil {
		describe(fs)
		return Config{}, nil
	}
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	if *refresh <= 0 {
		return Config{}, fmt.Errorf("--refresh must be positive, got %s", *refresh)
	}
	if strings.TrimSpace(*defaultSchedule) == "" {
		return Config{}, fmt.Errorf("--default_schedule must not be empty")
	}
	loc, err := time.LoadLocation(*timezone)
	if err != nil {
		return Config{}, fmt.Errorf("invalid --timezone %q: %w", *timezone, err)
	}
	if *maxConcurrent <= 0 {
		return Config{}, fmt.Errorf("--max_concurrent must be positive, got %d", *maxConcurrent)
	}
	if *retries < 0 {
		return Config{}, fmt.Errorf("--retries must not be negative, got %d", *retries)
	}
	if *retryDelay < 0 {
		return Config{}, fmt.Errorf("--retry_delay must not be negative, got %s", *retryDelay)
	}
	if *backupTimeout <= 0 {
		return Config{}, fmt.Errorf("--backup_timeout must be positive, got %s", *backupTimeout)
	}
	if *helperTimeout <= 0 {
		return Config{}, fmt.Errorf("--helper_timeout must be positive, got %s", *helperTimeout)
	}
	if *staleUploadAge <= *backupTimeout {
		return Config{}, fmt.Errorf("--stale_upload_age (%s) must be greater than --backup_timeout (%s), or uploads could be deleted while they run",
			*staleUploadAge, *backupTimeout)
	}
	if *shutdownTimeout < 0 {
		return Config{}, fmt.Errorf("--shutdown_timeout must not be negative, got %s", *shutdownTimeout)
	}
	if *metricsPort <= 0 || *metricsPort > 65535 {
		return Config{}, fmt.Errorf("--metrics_port must be between 1 and 65535, got %d", *metricsPort)
	}

	cfg := Config{
		ShutdownTimeout: *shutdownTimeout,
		Refresh:         *refresh,
		Namespace:       *namespace,
		DefaultSchedule: *defaultSchedule,
		Timezone:        loc,
		MaxConcurrent:   *maxConcurrent,
		Retries:         *retries,
		RetryDelay:      *retryDelay,
		BackupTimeout:   *backupTimeout,
		HelperTimeout:   *helperTimeout,
		StaleUploadAge:  *staleUploadAge,
		SidecarImage:    strings.TrimSpace(*sidecarImage),
		MetricsPort:     *metricsPort,
		LogLevel:        *logLevel,
	}

	if err := loadStorage(&cfg, getenv); err != nil {
		return Config{}, err
	}
	if cfg.SidecarImage == "" {
		return Config{}, errors.New("--sidecar_image is required: the oap-backup image, normally the one of this service")
	}
	if cfg.Storage == StorageS3 && (cfg.S3.AccessKey == "" || cfg.S3.SecretKey == "") {
		return Config{}, fmt.Errorf("$%s and $%s are required with --storage=s3: the backup pods do not have this service's IAM role",
			EnvS3AccessKey, EnvS3SecretKey)
	}
	return cfg, nil
}

// StorageFlags defines the flags that select and configure the storage on
// fs. Once fs is parsed, the returned function validates them and stores the
// result in cfg; getenv supplies the credentials.
func StorageFlags(fs *flag.FlagSet) func(cfg *Config, getenv func(string) string) error {
	storage := fs.String("storage", StorageFTP, "backup storage backend: ftp or s3")

	ftpAddr := fs.String("ftp_addr", "", "ftp: server address host:port")
	ftpUser := fs.String("ftp_user", "", "ftp: user name (password from $"+EnvFTPPassword+")")
	ftpFolder := fs.String("ftp_folder", "/", "ftp: root folder for backups")
	ftpTLS := fs.Bool("ftp_tls", false, "ftp: use explicit TLS (AUTH TLS)")
	ftpTimeout := fs.Duration("ftp_timeout", 30*time.Second, "ftp: dial/command timeout")

	s3Endpoint := fs.String("s3_endpoint", "", "s3: endpoint host[:port], e.g. s3.amazonaws.com or minio:9000")
	s3Bucket := fs.String("s3_bucket", "", "s3: bucket name")
	s3Prefix := fs.String("s3_prefix", "", "s3: key prefix (root folder) for backups")
	s3Region := fs.String("s3_region", "", "s3: region (optional)")
	s3Insecure := fs.Bool("s3_insecure", false, "s3: use plain HTTP instead of HTTPS")
	s3PartSize := fs.Int("s3_part_size", DefaultS3PartSize>>20, "s3: part size of uploads in `MiB`; every running backup keeps one part in memory, and a file can have 10000 parts")

	return func(cfg *Config, getenv func(string) string) error {
		cfg.Storage = strings.ToLower(*storage)
		switch cfg.Storage {
		case StorageFTP:
			if *ftpAddr == "" {
				return fmt.Errorf("--ftp_addr is required with --storage=ftp")
			}
			if *ftpTimeout <= 0 {
				return fmt.Errorf("--ftp_timeout must be positive, got %s", *ftpTimeout)
			}
			cfg.FTP = FTP{
				Addr:     *ftpAddr,
				User:     *ftpUser,
				Password: getenv(EnvFTPPassword),
				Folder:   *ftpFolder,
				TLS:      *ftpTLS,
				Timeout:  *ftpTimeout,
			}
		case StorageS3:
			if *s3Endpoint == "" {
				return fmt.Errorf("--s3_endpoint is required with --storage=s3")
			}
			if *s3Bucket == "" {
				return fmt.Errorf("--s3_bucket is required with --storage=s3")
			}
			if *s3PartSize < minS3PartSizeMiB || *s3PartSize > maxS3PartSizeMiB {
				return fmt.Errorf("--s3_part_size must be between %d and %d (MiB), got %d", minS3PartSizeMiB, maxS3PartSizeMiB, *s3PartSize)
			}
			cfg.S3 = S3{
				Endpoint:  *s3Endpoint,
				Bucket:    *s3Bucket,
				Prefix:    *s3Prefix,
				Region:    *s3Region,
				Insecure:  *s3Insecure,
				AccessKey: getenv(EnvS3AccessKey),
				SecretKey: getenv(EnvS3SecretKey),
				PartSize:  int64(*s3PartSize) << 20,
			}
		default:
			return fmt.Errorf("--storage must be %q or %q, got %q", StorageFTP, StorageS3, *storage)
		}
		return nil
	}
}

// StorageArgs renders the storage configuration as the flags that
// StorageFlags defines. Credentials are not part of it; see StorageSecrets.
func (c Config) StorageArgs() []string {
	if c.Storage == StorageS3 {
		return []string{
			"--storage=" + StorageS3,
			"--s3_endpoint=" + c.S3.Endpoint,
			"--s3_bucket=" + c.S3.Bucket,
			"--s3_prefix=" + c.S3.Prefix,
			"--s3_region=" + c.S3.Region,
			fmt.Sprintf("--s3_insecure=%t", c.S3.Insecure),
			fmt.Sprintf("--s3_part_size=%d", c.S3.PartSize>>20),
		}
	}
	return []string{
		"--storage=" + StorageFTP,
		"--ftp_addr=" + c.FTP.Addr,
		"--ftp_user=" + c.FTP.User,
		"--ftp_folder=" + c.FTP.Folder,
		fmt.Sprintf("--ftp_tls=%t", c.FTP.TLS),
		fmt.Sprintf("--ftp_timeout=%s", c.FTP.Timeout),
	}
}

// StorageSecrets returns the configured storage credentials by the name of
// their environment variable; credentials that are not set are left out.
func (c Config) StorageSecrets() map[string]string {
	out := map[string]string{}
	for name, value := range map[string]string{
		EnvFTPPassword: c.FTP.Password,
		EnvS3AccessKey: c.S3.AccessKey,
		EnvS3SecretKey: c.S3.SecretKey,
	} {
		if value != "" {
			out[name] = value
		}
	}
	return out
}
