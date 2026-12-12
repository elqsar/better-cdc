package wal

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgproto3"
	"go.uber.org/zap"
)

// newPipePgConn returns a PgConn whose socket is one end of a synchronous
// in-memory pipe: every write blocks until the peer end reads it, which models
// a PostgreSQL server that has stopped reading.
func newPipePgConn(t *testing.T) (*pgconn.PgConn, net.Conn) {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	conn, err := pgconn.Construct(&pgconn.HijackedConn{
		Conn:              client,
		ParameterStatuses: map[string]string{},
		TxStatus:          'I',
		Config: &pgconn.Config{
			BuildFrontend: func(r io.Reader, w io.Writer) *pgproto3.Frontend {
				return pgproto3.NewFrontend(r, w)
			},
			BuildContextWatcherHandler: func(pc *pgconn.PgConn) ctxwatch.Handler {
				return &pgconn.DeadlineContextWatcherHandler{Conn: pc.Conn()}
			},
		},
	})
	if err != nil {
		t.Fatalf("construct pgconn: %v", err)
	}
	return conn, server
}

func TestPGReader_sendStandbyStatus_WriteDeadlineUnblocksStalledPeer(t *testing.T) {
	conn, _ := newPipePgConn(t) // peer never reads

	r := NewPGReader(SlotConfig{}, 0, zap.NewNop())
	r.conn = conn
	r.setAckedLSN(pglogrepl.LSN(0x42))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- r.sendStandbyStatus(ctx, true, false) }()

	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("expected write deadline exceeded, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("standby status write blocked past its deadline")
	}
}

func TestSendStandbyStatusUpdateWithDeadline_ClearsDeadlineAfterWrite(t *testing.T) {
	conn, server := newPipePgConn(t)

	received := make(chan []byte, 2)
	readErr := make(chan error, 1)
	go func() {
		backend := pgproto3.NewBackend(server, server)
		for {
			msg, err := backend.Receive()
			if err != nil {
				if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) {
					readErr <- err
				}
				return
			}
			cd, ok := msg.(*pgproto3.CopyData)
			if !ok {
				readErr <- errors.New("expected CopyData")
				return
			}
			received <- append([]byte(nil), cd.Data...)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	if err := sendStandbyStatusUpdateWithDeadline(ctx, conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: 0x10}); err != nil {
		cancel()
		t.Fatalf("first send: %v", err)
	}
	cancel()

	// Outlive the first deadline: a deadline left on the socket would now
	// fail this deadline-free write immediately.
	time.Sleep(100 * time.Millisecond)
	if err := sendStandbyStatusUpdateWithDeadline(context.Background(), conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: 0x20}); err != nil {
		t.Fatalf("second send after deadline expired: %v", err)
	}

	for i := range 2 {
		select {
		case data := <-received:
			if len(data) == 0 || data[0] != pglogrepl.StandbyStatusUpdateByteID {
				t.Fatalf("message %d: expected standby status update, got %v", i, data)
			}
		case err := <-readErr:
			t.Fatalf("peer read: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatalf("message %d not received", i)
		}
	}
}

func TestSendStandbyStatusUpdateWithDeadline_CanceledContextSkipsWrite(t *testing.T) {
	conn, _ := newPipePgConn(t) // a write would block forever

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sendStandbyStatusUpdateWithDeadline(ctx, conn, pglogrepl.StandbyStatusUpdate{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context canceled, got %v", err)
	}
}
