package server

import (
	"bufio"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nolannguyen1212/memkv/internal/resp"
)

func startTCPServer(t testing.TB, auth string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")

	if err != nil {
		t.Skipf("loopback listener unavailable: %v", err)
	}

	startTestServer(t, auth, listener)
	return listener.Addr().String()
}

func dialServer(t testing.TB, address string) (*net.TCPConn, *bufio.Reader) {
	t.Helper()
	connection, err := net.Dial("tcp", address)

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = connection.Close() })

	if err := connection.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}

	return connection.(*net.TCPConn), bufio.NewReader(connection)
}

func encodeCommand(parts ...string) string {
	values := make([]resp.Value, len(parts))

	for index, part := range parts {
		values[index] = resp.Value{Type: resp.TypeBulkString, String: part}
	}

	return resp.Encode(resp.Value{Type: resp.TypeArray, Array: values})
}

func expectReply(t testing.TB, reader *bufio.Reader, want string) {
	t.Helper()
	value, err := resp.Decode(reader)

	if err != nil {
		t.Fatal(err)
	}

	if value.String != want {
		t.Fatalf("reply = %.60q (%d bytes), want %.60q (%d bytes)", value.String, len(value.String), want, len(want))
	}
}

func TestTCPLargePipelinedValues(t *testing.T) {
	connection, reader := dialServer(t, startTCPServer(t, ""))
	value := strings.Repeat("x", 512<<10)
	const reads = 40

	request := encodeCommand("SET", "key", value) + strings.Repeat(encodeCommand("GET", "key"), reads)
	written := writeAsync(connection, request)
	expectReply(t, reader, "OK")

	for range reads {
		expectReply(t, reader, value)
	}

	if err := <-written; err != nil {
		t.Fatal(err)
	}
}

func TestTCPRepliesBeforeHalfClose(t *testing.T) {
	connection, reader := dialServer(t, startTCPServer(t, ""))

	if _, err := io.WriteString(connection, strings.Repeat(encodeCommand("PING"), 100)); err != nil {
		t.Fatal(err)
	}

	if err := connection.CloseWrite(); err != nil {
		t.Fatal(err)
	}

	for range 100 {
		expectReply(t, reader, "PONG")
	}

	if _, err := reader.ReadByte(); err != io.EOF {
		t.Fatalf("read error = %v, want EOF", err)
	}
}

func TestTCPConcurrentClients(t *testing.T) {
	address := startTCPServer(t, "secret")
	var clients sync.WaitGroup

	for index := range 32 {
		connection, reader := dialServer(t, address)
		key := strconv.Itoa(index)

		clients.Go(func() {
			request := encodeCommand("GET", key) + encodeCommand("AUTH", "secret") +
				encodeCommand("SET", key, key) + encodeCommand("GET", key)

			if _, err := io.WriteString(connection, request); err != nil {
				t.Error(err)
				return
			}

			for _, want := range []string{"NOAUTH Authentication required.", "OK", "OK", key} {
				if value, err := resp.Decode(reader); err != nil || value.String != want {
					t.Errorf("reply = %q, error = %v, want %q", value.String, err, want)
					return
				}
			}
		})
	}

	clients.Wait()
}

func TestTCPClosesIdleAndInvalidConnections(t *testing.T) {
	address := startTCPServer(t, "")
	_, idle := dialServer(t, address)
	invalid, invalidReader := dialServer(t, address)

	if _, err := io.WriteString(invalid, encodeCommand("PING")+"garbage\r\n"); err != nil {
		t.Fatal(err)
	}

	expectReply(t, invalidReader, "PONG")

	for _, reader := range []*bufio.Reader{invalidReader, idle} {
		if _, err := reader.ReadByte(); err != io.EOF {
			t.Fatalf("read error = %v, want EOF", err)
		}
	}
}

func TestTCPClientsShareOneGoroutine(t *testing.T) {
	address := startTCPServer(t, "")
	before := 0

	for index := range 50 {
		connection, reader := dialServer(t, address)

		if _, err := io.WriteString(connection, encodeCommand("PING")); err != nil {
			t.Fatal(err)
		}

		expectReply(t, reader, "PONG")

		if index == 0 {
			before = runtime.NumGoroutine()
		}
	}

	if after := runtime.NumGoroutine(); after > before+5 {
		t.Fatalf("goroutines grew from %d to %d for 50 clients", before, after)
	}
}

func BenchmarkServerTCP(b *testing.B) {
	address := startTCPServer(b, "")

	for name, request := range map[string]string{
		"get": encodeCommand("GET", "key"),
		"set": encodeCommand("SET", "key", "value"),
	} {
		b.Run(name, func(b *testing.B) {
			b.SetParallelism(8)
			b.RunParallel(func(parallel *testing.PB) {
				connection, err := net.Dial("tcp", address)

				if err != nil {
					b.Error(err)
					return
				}

				defer func() { _ = connection.Close() }()
				reader := bufio.NewReader(connection)

				for parallel.Next() {
					if _, err := io.WriteString(connection, request); err != nil {
						b.Error(err)
						return
					}

					if _, err := resp.Decode(reader); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
