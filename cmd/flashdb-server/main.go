// Command flashdb-server runs the FlashDB RESP TCP server, optional pprof
// endpoint, and graceful shutdown lifecycle.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/py-xis/flashdb/internal/db"
	"github.com/py-xis/flashdb/internal/server"
)

func main() {
	addr := flag.String("addr", ":6379", "RESP TCP listen address")
	dataDir := flag.String("data", "./data", "database directory")
	pprofAddr := flag.String("pprof", "", "optional pprof HTTP listen address (e.g. :6060)")
	syncOnWrite := flag.Bool("sync", true, "fsync WAL on every write")
	flushBytes := flag.Uint64("flush-bytes", 4<<20, "memtable flush threshold in bytes")
	sparseIndexInterval := flag.Int("sparse-index-interval", 200, "index every Nth key in SSTables")
	flag.Parse()

	store, err := db.Open(*dataDir, db.Config{
		FlushThresholdBytes: *flushBytes,
		SyncOnWrite:         *syncOnWrite,
		SparseIndexInterval: *sparseIndexInterval,
	})
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			log.Printf("close db: %v", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *pprofAddr != "" {
		pprofSrv := &http.Server{Addr: *pprofAddr}
		go func() {
			log.Printf("pprof listening on %s", *pprofAddr)
			if err := pprofSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("pprof server error: %v", err)
			}
		}()
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = pprofSrv.Shutdown(shutCtx)
		}()
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}
	log.Printf("flashdb-server (RESP) listening on %s (data=%s, sync=%v)", ln.Addr(), *dataDir, *syncOnWrite)

	srv := server.New(store)
	if err := srv.Serve(ctx, ln); err != nil {
		log.Fatalf("serve: %v", err)
	}
	log.Println("flashdb-server stopped cleanly")
}
