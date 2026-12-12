package app_test

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/nolannguyen1212/memkv/internal/app"
	"github.com/nolannguyen1212/memkv/internal/resp"
)

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")

	if err != nil {
		t.Skipf("loopback listener unavailable: %v", err)
	}

	address := listener.Addr().String()

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	return address
}

func startApplication(t *testing.T, cfg app.Config) {
	t.Helper()

	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}

	application, err := app.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- application.Run(ctx) }()

	t.Cleanup(func() {
		cancel()

		if err := <-done; err != nil {
			t.Errorf("run application: %v", err)
		}
	})
}

func command(t *testing.T, address string, parts ...string) resp.Value {
	t.Helper()
	var connection net.Conn
	var err error

	for range 100 {
		if connection, err = net.Dial("tcp", address); err == nil {
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = connection.Close() }()
	values := make([]resp.Value, len(parts))

	for index, part := range parts {
		values[index] = resp.Value{Type: resp.TypeBulkString, String: part}
	}

	if _, err := io.WriteString(connection, resp.Encode(resp.Value{Type: resp.TypeArray, Array: values})); err != nil {
		t.Fatal(err)
	}

	value, err := resp.Decode(bufio.NewReader(connection))

	if err != nil {
		t.Fatal(err)
	}

	return value
}

func TestReplicationOverTCP(t *testing.T) {
	config := app.Config{
		Server:      app.ServerConfig{Address: freeAddress(t), ReadTimeout: 30, WriteTimeout: 30},
		Replication: app.ReplicationConfig{Role: "primary", BacklogSize: 1 << 20},
		Persistence: app.PersistenceConfig{WAL: app.WALConfig{
			Enabled:         true,
			Filename:        filepath.Join(t.TempDir(), "memkv.wal"),
			RewriteInterval: 3600,
			FsyncPolicy:     "always",
		}},
		Datastructure: app.DatastructureConfig{Expiration: app.ExpirationConfig{CheckInterval: 1}},
	}
	startApplication(t, config)
	primary := config.Server.Address

	if value := command(t, primary, "SET", "before", "snapshot"); value.String != "OK" {
		t.Fatalf("SET = %#v", value)
	}

	config.Server.Address = freeAddress(t)
	config.Replication = app.ReplicationConfig{Role: "replica", PrimaryAddress: primary, BacklogSize: 1 << 20}
	config.Persistence = app.PersistenceConfig{WAL: app.WALConfig{RewriteInterval: 3600}}
	startApplication(t, config)
	replica := config.Server.Address

	if value := command(t, primary, "SET", "after", "stream"); value.String != "OK" {
		t.Fatalf("SET = %#v", value)
	}

	deadline := time.Now().Add(5 * time.Second)

	for key, want := range map[string]string{"before": "snapshot", "after": "stream"} {
		for command(t, replica, "GET", key).String != want {
			if time.Now().After(deadline) {
				t.Fatalf("replica did not receive %q", key)
			}

			time.Sleep(10 * time.Millisecond)
		}
	}

	if value := command(t, replica, "SET", "key", "value"); value.Type != resp.TypeError {
		t.Fatalf("replica SET = %#v, want READONLY error", value)
	}
}
