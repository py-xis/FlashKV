package bench

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/py-xis/flashdb/internal/db"
	"github.com/py-xis/flashdb/internal/server"
)

var payload64B = []byte("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

// TestStressRESP10kUsers establishes 10,000 simultaneous TCP RESP connections
// and fires concurrent 80% GET / 20% SET traffic across all 10,000 clients.
func TestStressRESP10kUsers(t *testing.T) {
	store, err := db.Open(t.TempDir(), db.Config{
		FlushThresholdBytes: 1 << 20,
		SyncOnWrite:         false,
		SparseIndexInterval: 32,
	})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}

	keys := makeKeys(1000)
	for _, k := range keys {
		if _, err := store.Put(k, payload64B); err != nil {
			t.Fatalf("seed Put: %v", err)
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = store.Close()
		t.Fatalf("net.Listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- server.New(store).Serve(ctx, ln)
	}()

	const users = 10_000
	const opsPerUser = 5

	// Connect all 10,000 sockets (bounded dial concurrency so macOS somaxconn doesn't drop SYNs).
	dialStart := time.Now()
	conns := make([]net.Conn, users)
	dialSem := make(chan struct{}, 64)
	var dialWG sync.WaitGroup
	var dialFails atomic.Int64

	for i := range users {
		dialSem <- struct{}{}
		dialWG.Add(1)
		go func(idx int) {
			defer dialWG.Done()
			defer func() { <-dialSem }()
			c, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
			if err != nil {
				dialFails.Add(1)
				return
			}
			conns[idx] = c
		}(i)
	}
	dialWG.Wait()
	dialElapsed := time.Since(dialStart)
	if failed := dialFails.Load(); failed > 0 {
		for _, c := range conns {
			if c != nil {
				_ = c.Close()
			}
		}
		cancel()
		<-srvDone
		_ = store.Close()
		t.Fatalf("failed to dial %d/%d connections", failed, users)
	}

	latencies := make([][]time.Duration, users)
	startCh := make(chan struct{})
	var readyWG sync.WaitGroup
	readyWG.Add(users)

	var wg sync.WaitGroup
	for u := range users {
		latencies[u] = make([]time.Duration, 0, opsPerUser)
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn := conns[id]
			defer func() { _ = conn.Close() }()

			r := bufio.NewReaderSize(conn, 256)
			rng := rand.New(rand.NewPCG(uint64(id+1000), 13))
			readyWG.Done()
			<-startCh

			for range opsPerUser {
				k := keys[rng.IntN(len(keys))]
				opStart := time.Now()
				if rng.IntN(5) == 0 {
					req := fmt.Sprintf("*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(k), k, len(payload64B), payload64B)
					if _, err := conn.Write([]byte(req)); err != nil {
						t.Errorf("write SET: %v", err)
						return
					}
					if _, err := r.ReadString('\n'); err != nil {
						t.Errorf("read SET reply: %v", err)
						return
					}
				} else {
					req := fmt.Sprintf("*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", len(k), k)
					if _, err := conn.Write([]byte(req)); err != nil {
						t.Errorf("write GET: %v", err)
						return
					}
					hdr, err := r.ReadString('\n')
					if err != nil {
						t.Errorf("read GET header: %v", err)
						return
					}
					if len(hdr) > 0 && hdr[0] == '$' && hdr != "$-1\r\n" {
						if _, err := r.ReadString('\n'); err != nil {
							t.Errorf("read GET body: %v", err)
							return
						}
					}
				}
				latencies[id] = append(latencies[id], time.Since(opStart))
			}
		}(u)
	}

	readyWG.Wait()
	start := time.Now()
	close(startCh)
	wg.Wait()
	elapsed := time.Since(start)

	cancel()
	if err := <-srvDone; err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	all := flattenLatencies(latencies)
	opsSec := float64(len(all)) / elapsed.Seconds()
	p50, p95, p99 := percentiles(all)
	t.Logf("RESP TCP 10K Users (10,000 live sockets connected in %v, 80R/20W): %d ops in %v | %.0f ops/sec | p50=%v p95=%v p99=%v",
		dialElapsed.Round(time.Millisecond), len(all), elapsed.Round(time.Millisecond), opsSec, p50, p95, p99)
}

func makeKeys(n int) []string {
	keys := make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("key-%06d", i)
	}
	return keys
}

func flattenLatencies(groups [][]time.Duration) []time.Duration {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	all := make([]time.Duration, 0, total)
	for _, g := range groups {
		all = append(all, g...)
	}
	slices.Sort(all)
	return all
}

func percentiles(sorted []time.Duration) (p50, p95, p99 time.Duration) {
	if len(sorted) == 0 {
		return 0, 0, 0
	}
	at := func(p float64) time.Duration {
		idx := int(float64(len(sorted)-1) * p)
		return sorted[idx]
	}
	return at(0.50), at(0.95), at(0.99)
}
