package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"time"

	"better-cdc/internal/model"

	"github.com/jackc/pgx/v5/pgconn"
)

const slotLoadTimeout = 10 * time.Second

var ErrSlotNotFound = errors.New("replication slot not found")

// SlotStore reads the checkpoint from the PostgreSQL replication slot's
// confirmed_flush_lsn. Save is a no-op because the StandbyStatusUpdate
// heartbeat already persists the position in Postgres.
type SlotStore struct {
	databaseURL string
	slotName    string
}

func NewSlotStore(databaseURL, slotName string) *SlotStore {
	return &SlotStore{
		databaseURL: databaseURL,
		slotName:    slotName,
	}
}

func (s *SlotStore) Load(ctx context.Context) (model.WALPosition, error) {
	loadCtx, cancel := context.WithTimeout(ctx, slotLoadTimeout)
	defer cancel()

	conn, err := pgconn.Connect(loadCtx, s.databaseURL)
	if err != nil {
		return model.WALPosition{}, fmt.Errorf("slot store connect: %w", err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
		defer closeCancel()
		_ = conn.Close(closeCtx)
	}()

	result := conn.ExecParams(
		loadCtx,
		"SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
		[][]byte{[]byte(s.slotName)},
		nil, // paramOIDs
		nil, // resultFormats (text)
		nil, // resultFormatCodes
	)

	var (
		lsn   string
		found bool
	)
	for result.NextRow() {
		found = true
		if val := result.Values()[0]; val != nil {
			lsn = string(val)
		}
	}
	if _, err := result.Close(); err != nil {
		return model.WALPosition{}, fmt.Errorf("slot store query: %w", err)
	}

	return positionFromSlotRow(found, lsn, s.slotName)
}

func (s *SlotStore) Save(_ context.Context, _ model.WALPosition) error {
	return nil
}

func positionFromSlotRow(found bool, lsn string, slotName string) (model.WALPosition, error) {
	if !found {
		return model.WALPosition{}, fmt.Errorf("%w: %s", ErrSlotNotFound, slotName)
	}
	if lsn == "" {
		return model.WALPosition{}, nil
	}
	return model.WALPosition{LSN: lsn}, nil
}
