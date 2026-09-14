// Package server implements a Redis-compatible RESP2 TCP server for FlashDB.
package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/py-xis/flashdb/internal/db"
	"github.com/py-xis/flashdb/internal/wal"
)

type Server struct {
	db *db.DB
}

func New(store *db.DB) *Server {
	return &Server{db: store}
}

// Serve accepts RESP client connections on ln until ctx is canceled, then waits
// for active connections to close cleanly.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		conns = make(map[net.Conn]struct{})
	)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
		mu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				wg.Wait()
				return nil
			}
			wg.Wait()
			return fmt.Errorf("accept: %w", err)
		}

		mu.Lock()
		if ctx.Err() != nil {
			mu.Unlock()
			_ = conn.Close()
			continue
		}
		conns[conn] = struct{}{}
		mu.Unlock()

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer func() {
				mu.Lock()
				delete(conns, c)
				mu.Unlock()
				_ = c.Close()
			}()
			s.handleConn(ctx, c)
		}(conn)
	}
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	for {
		args, err := readCommand(r)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				_ = writeError(w, err.Error())
				_ = w.Flush()
			}
			return
		}
		if len(args) == 0 {
			continue
		}

		cmd := strings.ToUpper(args[0])
		if cmd == "WATCH" {
			prefix := ""
			if len(args) > 2 {
				_ = writeError(w, "wrong number of arguments for 'WATCH'")
				if w.Flush() != nil {
					return
				}
				continue
			}
			if len(args) == 2 {
				prefix = args[1]
			}
			s.handleWatch(ctx, r, w, prefix)
			return
		}

		quit := s.dispatch(w, cmd, args[1:])
		if err := w.Flush(); err != nil || quit {
			return
		}
	}
}

func (s *Server) dispatch(w *bufio.Writer, cmd string, args []string) bool {
	switch cmd {
	case "PING":
		if len(args) == 0 {
			_ = writeSimpleString(w, "PONG")
		} else {
			_ = writeBulkBytes(w, []byte(args[0]))
		}
	case "COMMAND":
		_ = writeArrayHeader(w, 0)
	case "QUIT":
		_ = writeSimpleString(w, "OK")
		return true
	case "SET", "PUT":
		if len(args) != 2 {
			_ = writeError(w, "wrong number of arguments for 'SET'")
			return false
		}
		seq, err := s.db.Put(args[0], []byte(args[1]))
		if err != nil {
			_ = writeError(w, err.Error())
			return false
		}
		_ = writeInteger(w, seq)
	case "GET":
		if len(args) != 1 {
			_ = writeError(w, "wrong number of arguments for 'GET'")
			return false
		}
		val, _, found, err := s.db.Get(args[0])
		if err != nil {
			_ = writeError(w, err.Error())
			return false
		}
		if !found {
			_ = writeNullBulk(w)
			return false
		}
		_ = writeBulkBytes(w, val)
	case "GETAT":
		if len(args) != 2 {
			_ = writeError(w, "wrong number of arguments for 'GETAT'")
			return false
		}
		seq, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil {
			_ = writeError(w, "invalid sequence number")
			return false
		}
		val, _, found, err := s.db.GetAt(args[0], seq)
		if err != nil {
			_ = writeError(w, err.Error())
			return false
		}
		if !found {
			_ = writeNullBulk(w)
			return false
		}
		_ = writeBulkBytes(w, val)
	case "DEL", "DELETE":
		if len(args) != 1 {
			_ = writeError(w, "wrong number of arguments for 'DEL'")
			return false
		}
		seq, err := s.db.Delete(args[0])
		if err != nil {
			_ = writeError(w, err.Error())
			return false
		}
		_ = writeInteger(w, seq)
	default:
		_ = writeError(w, fmt.Sprintf("unknown command '%s'", cmd))
	}
	return false
}

func (s *Server) handleWatch(ctx context.Context, r *bufio.Reader, w *bufio.Writer, prefix string) {
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := s.db.Watch(watchCtx, prefix)
	if err := writeSimpleString(w, "OK"); err != nil || w.Flush() != nil {
		return
	}

	// Cancel subscription if the client closes the connection.
	go func() {
		_, _ = r.ReadByte()
		cancel()
	}()

	for ev := range ch {
		if err := writeWatchEvent(w, ev); err != nil {
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

func writeWatchEvent(w *bufio.Writer, ev db.WatchEvent) error {
	if err := writeArrayHeader(w, 4); err != nil {
		return err
	}
	if err := writeBulkBytes(w, []byte(ev.Type.String())); err != nil {
		return err
	}
	if err := writeBulkBytes(w, []byte(ev.Key)); err != nil {
		return err
	}
	if ev.Type == wal.OpDelete {
		if err := writeNullBulk(w); err != nil {
			return err
		}
	} else {
		if err := writeBulkBytes(w, ev.Value); err != nil {
			return err
		}
	}
	return writeInteger(w, ev.Seq)
}
