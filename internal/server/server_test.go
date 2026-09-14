package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/py-xis/flashdb/internal/db"
)

func startTestServer(t *testing.T) (string, func()) {
	t.Helper()

	store, err := db.Open(t.TempDir(), db.Config{SyncOnWrite: false})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = store.Close()
		t.Fatalf("net.Listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- New(store).Serve(ctx, ln)
	}()

	cleanup := func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve error: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	}
	return ln.Addr().String(), cleanup
}

func respCmd(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

func TestRESPCoreCommands(t *testing.T) {
	addr, cleanup := startTestServer(t)
	defer cleanup()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	r := bufio.NewReader(conn)
	send := func(raw string) {
		t.Helper()
		if _, err := conn.Write([]byte(raw)); err != nil {
			t.Fatalf("write %q: %v", raw, err)
		}
	}
	expectLine := func(want string) {
		t.Helper()
		got, err := readLine(r)
		if err != nil {
			t.Fatalf("readLine: %v", err)
		}
		if got != want {
			t.Fatalf("got line %q, want %q", got, want)
		}
	}

	// Inline PING
	send("PING\r\n")
	expectLine("+PONG")

	// RESP SET -> seq 1, SET -> seq 2
	send(respCmd("SET", "k1", "v1"))
	expectLine(":1")
	send(respCmd("PUT", "k1", "v2"))
	expectLine(":2")

	// GET latest
	send(respCmd("GET", "k1"))
	expectLine("$2")
	expectLine("v2")

	// GETAT historical seq 1
	send(respCmd("GETAT", "k1", "1"))
	expectLine("$2")
	expectLine("v1")

	// DEL -> seq 3, then GET returns null bulk string
	send(respCmd("DEL", "k1"))
	expectLine(":3")
	send(respCmd("GET", "k1"))
	expectLine("$-1")

	// GETAT seq 2 still sees v2
	send(respCmd("GETAT", "k1", "2"))
	expectLine("$2")
	expectLine("v2")

	// Unknown command returns -ERR
	send(respCmd("NOPE"))
	got, err := readLine(r)
	if err != nil || !strings.HasPrefix(got, "-ERR ") {
		t.Fatalf("expected -ERR reply, got %q (err=%v)", got, err)
	}

	send(respCmd("QUIT"))
	expectLine("+OK")
}

func TestRESPWatchStream(t *testing.T) {
	addr, cleanup := startTestServer(t)
	defer cleanup()

	watchConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial watcher: %v", err)
	}
	defer func() { _ = watchConn.Close() }()

	wr := bufio.NewReader(watchConn)
	if _, err := watchConn.Write([]byte(respCmd("WATCH", "cfg/"))); err != nil {
		t.Fatalf("write WATCH: %v", err)
	}
	if line, err := readLine(wr); err != nil || line != "+OK" {
		t.Fatalf("WATCH ack = %q (err=%v), want +OK", line, err)
	}

	// Open second client to issue writes.
	cli, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial writer: %v", err)
	}
	defer func() { _ = cli.Close() }()
	cr := bufio.NewReader(cli)

	_, _ = cli.Write([]byte(respCmd("SET", "other/x", "ignore")))
	_, _ = readLine(cr)
	_, _ = cli.Write([]byte(respCmd("SET", "cfg/a", "hello")))
	_, _ = readLine(cr)
	_, _ = cli.Write([]byte(respCmd("DEL", "cfg/a")))
	_, _ = readLine(cr)

	_ = watchConn.SetReadDeadline(time.Now().Add(2 * time.Second))

	wantPut := []string{"*4", "$3", "PUT", "$5", "cfg/a", "$5", "hello", ":2"}
	for _, want := range wantPut {
		got, err := readLine(wr)
		if err != nil || got != want {
			t.Fatalf("PUT event line = %q (err=%v), want %q", got, err, want)
		}
	}

	wantDel := []string{"*4", "$6", "DELETE", "$5", "cfg/a", "$-1", ":3"}
	for _, want := range wantDel {
		got, err := readLine(wr)
		if err != nil || got != want {
			t.Fatalf("DELETE event line = %q (err=%v), want %q", got, err, want)
		}
	}
}
