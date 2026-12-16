// Package pgtest starts a throwaway PostgreSQL cluster for tests and the
// benchmark, and hands out one fresh database per caller.
//
// Two modes:
//   - TALLYFLOW_TEST_DSN set (CI with a Postgres service container): use that
//     server; Fresh creates a new database on it for every caller.
//   - otherwise: initdb a new cluster in a temporary directory, start it with
//     pg_ctl on a free 127.0.0.1 port (no Unix socket, trust auth for the local
//     test user only), and stop and delete it in Stop.
package pgtest

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// Cluster is a running Postgres server we can create databases on.
type Cluster struct {
	adminDSN string // DSN of the "postgres" maintenance database
	dataDir  string // empty when the server is external
	binDir   string
	ownsDir  bool
	counter  atomic.Int64
}

// BinDir finds the directory holding initdb and pg_ctl.
func BinDir() (string, error) {
	if d := os.Getenv("PG_BIN"); d != "" {
		return d, nil
	}
	if p, err := exec.LookPath("pg_ctl"); err == nil {
		return filepath.Dir(p), nil
	}
	for _, d := range []string{
		"/opt/homebrew/opt/postgresql@17/bin",
		"/usr/local/opt/postgresql@17/bin",
		"/usr/lib/postgresql/17/bin",
		"/usr/lib/postgresql/16/bin",
	} {
		if _, err := os.Stat(filepath.Join(d, "pg_ctl")); err == nil {
			return d, nil
		}
	}
	return "", fmt.Errorf("pg_ctl not found: set PG_BIN or TALLYFLOW_TEST_DSN")
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// Options tune a locally started cluster.
type Options struct {
	// Dir is where the cluster's data directory goes. Empty means a new
	// temporary directory, removed by Stop.
	Dir string
	// Settings are extra postgresql.conf settings (name -> value).
	Settings map[string]string
}

// Start returns a cluster: the external one named by TALLYFLOW_TEST_DSN, or a
// new local one.
func Start(opts Options) (*Cluster, error) {
	if dsn := os.Getenv("TALLYFLOW_TEST_DSN"); dsn != "" {
		return &Cluster{adminDSN: dsn}, nil
	}
	bin, err := BinDir()
	if err != nil {
		return nil, err
	}
	c := &Cluster{binDir: bin}
	if opts.Dir == "" {
		d, err := os.MkdirTemp("", "tallyflow-pg-")
		if err != nil {
			return nil, err
		}
		c.dataDir = filepath.Join(d, "data")
		c.ownsDir = true
	} else {
		if err := os.MkdirAll(opts.Dir, 0o700); err != nil {
			return nil, err
		}
		d, err := os.MkdirTemp(opts.Dir, "cluster-")
		if err != nil {
			return nil, err
		}
		c.dataDir = filepath.Join(d, "data")
		c.ownsDir = true
	}
	initdb := exec.Command(filepath.Join(bin, "initdb"),
		"-D", c.dataDir, "-U", "postgres", "--auth=trust", "--no-sync", "-E", "UTF8", "--locale=C")
	initdb.Env = cEnv()
	out, err := initdb.CombinedOutput()
	if err != nil {
		os.RemoveAll(filepath.Dir(c.dataDir))
		return nil, fmt.Errorf("initdb: %v: %s", err, out)
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	settings := []string{
		fmt.Sprintf("-p %d", port),
		"-c listen_addresses=127.0.0.1",
		"-c unix_socket_directories=''",
		"-c max_connections=300",
	}
	for k, v := range opts.Settings {
		settings = append(settings, fmt.Sprintf("-c %s=%s", k, v))
	}
	logFile := filepath.Join(filepath.Dir(c.dataDir), "postgres.log")
	start := exec.Command(filepath.Join(bin, "pg_ctl"), "-D", c.dataDir, "-l", logFile, "-w", "-t", "60",
		"-o", strings.Join(settings, " "), "start")
	start.Env = cEnv()
	out, err = start.CombinedOutput()
	if err != nil {
		log, _ := os.ReadFile(logFile)
		os.RemoveAll(filepath.Dir(c.dataDir))
		return nil, fmt.Errorf("pg_ctl start: %v: %s\n%s", err, out, log)
	}
	c.adminDSN = fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", port)
	return c, nil
}

// cEnv runs Postgres tools with the C locale. On macOS the postmaster
// refuses to start ("postmaster became multithreaded during startup") when
// the inherited locale is not valid.
func cEnv() []string { return append(os.Environ(), "LC_ALL=C", "LANG=C") }

// AdminDSN is the DSN of the maintenance database.
func (c *Cluster) AdminDSN() string { return c.adminDSN }

// Fresh creates a new, empty database and returns its DSN.
func (c *Cluster) Fresh(ctx context.Context, prefix string) (string, error) {
	name := fmt.Sprintf("%s_%d_%d", prefix, os.Getpid(), c.counter.Add(1))
	conn, err := pgx.Connect(ctx, c.adminDSN)
	if err != nil {
		return "", err
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		return "", err
	}
	u, err := url.Parse(c.adminDSN)
	if err != nil {
		return "", err
	}
	u.Path = "/" + name
	return u.String(), nil
}

// Version returns the server's version string.
func (c *Cluster) Version(ctx context.Context) (string, error) {
	conn, err := pgx.Connect(ctx, c.adminDSN)
	if err != nil {
		return "", err
	}
	defer conn.Close(ctx)
	var v string
	err = conn.QueryRow(ctx, "SHOW server_version").Scan(&v)
	return v, err
}

// Stop shuts the local server down and removes its directory. It does
// nothing for an external server.
func (c *Cluster) Stop() error {
	if c.dataDir == "" {
		return nil
	}
	stop := exec.Command(filepath.Join(c.binDir, "pg_ctl"), "-D", c.dataDir, "-m", "fast", "-w", "-t", "60", "stop")
	stop.Env = cEnv()
	out, err := stop.CombinedOutput()
	if err != nil {
		err = fmt.Errorf("pg_ctl stop: %v: %s", err, out)
	}
	if c.ownsDir {
		// Give the postmaster a moment to release files before removing them.
		time.Sleep(50 * time.Millisecond)
		os.RemoveAll(filepath.Dir(c.dataDir))
	}
	return err
}
