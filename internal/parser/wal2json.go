package parser

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"go.uber.org/zap"

	"better-cdc/internal/budget"
	"better-cdc/internal/metrics"
	"better-cdc/internal/model"
)

// Wal2JSONConfig configures wal2json parsing.
type Wal2JSONConfig struct {
	TableFilter    map[string]struct{} // schema.table allowlist; empty means all
	Logger         *zap.Logger
	MaxBufferBytes int64
	BufferSize     int // Output channel buffer size for throughput optimization
}

// Wal2JSONParser decodes wal2json plugin output into WALEvents.
type Wal2JSONParser struct {
	tableFilter    map[string]struct{}
	logger         *zap.Logger
	maxBufferBytes int64
	bufferSize     int
	promMetrics    *metrics.Metrics

	mu       sync.Mutex
	fatalErr error
}

func NewWal2JSONParser(cfg Wal2JSONConfig) *Wal2JSONParser {
	logger := cfg.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	return &Wal2JSONParser{
		tableFilter:    cfg.TableFilter,
		logger:         logger,
		bufferSize:     cfg.BufferSize,
		maxBufferBytes: cfg.MaxBufferBytes,
		promMetrics:    metrics.GlobalMetrics,
	}
}

func (p *Wal2JSONParser) Parse(ctx context.Context, stream <-chan *RawMessage) (<-chan *model.WALEvent, error) {
	out := make(chan *model.WALEvent, p.bufferSize)
	go func() {
		defer close(out)
		limit := p.maxBufferBytes
		if limit <= 0 {
			limit = 64 << 20
		}
		bytesBudget := budget.New(limit)
		var inTx bool
		var seq uint32
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-stream:
				if !ok {
					return
				}
				if msg == nil {
					continue
				}
				if msg.Reset {
					inTx = false
					seq = 0
					continue
				}
				if msg.Plugin != PluginWal2JSON && msg.Plugin != "" {
					if msg.ReleaseBytes != nil {
						msg.ReleaseBytes()
					}
					continue
				}
				events, err := decodeWal2JSON(uint64(msg.WALStart), msg.Data, p.tableFilter)
				if msg.ReleaseBytes != nil {
					msg.ReleaseBytes()
				}
				if err == nil {
					for _, evt := range events {
						if evt.Begin {
							if inTx {
								err = fmt.Errorf("nested begin")
							}
							inTx = true
							seq = 0
						} else if evt.Commit {
							if !inTx {
								err = fmt.Errorf("commit without begin")
							}
							inTx = false
						} else if !inTx {
							err = fmt.Errorf("change outside transaction")
						}
						if !evt.Begin && !evt.Commit {
							evt.SeqInTx = seq
							seq++
							evt.Recovery.SeqInTx = evt.SeqInTx
						}
					}
				}
				if err != nil {
					p.promMetrics.DecodeErrors.Inc()
					fatal := fmt.Errorf("decode wal2json failed: %w", err)
					p.setFatalError(fatal)
					p.logger.Error("decode wal2json failed", zap.Error(fatal))
					return
				}
				for _, evt := range events {
					if !evt.CommitTime.IsZero() {
						lag := time.Since(evt.CommitTime).Milliseconds()
						p.promMetrics.ReplicationLag.Set(lag)
					}
					if p.logger != nil {
						p.logger.Debug("wal2json event", zap.String("lsn", evt.LSN), zap.Uint64("txid", evt.TxID), zap.String("table", evt.Table), zap.String("op", string(evt.Operation)))
					}
					n := int64(len(msg.Data))*4 + 512
					if bytesBudget.Oversized(n) {
						metrics.OversizedRecords.Inc()
						p.logger.Warn("event exceeds PARSED_EVENT_BUFFER_BYTES; admitting it alone",
							zap.Int64("accounted_bytes", n), zap.Int64("budget_bytes", bytesBudget.Limit()),
							zap.String("schema", evt.Schema), zap.String("table", evt.Table), zap.Uint64("txid", evt.TxID))
					}
					release, err := bytesBudget.Acquire(ctx, n)
					if err != nil {
						model.ReleaseWALEvent(evt)
						if ctx.Err() == nil {
							p.setFatalError(err)
						}
						return
					}
					evt.ReleaseBytes = release
					select {
					case <-ctx.Done():
						model.ReleaseWALEvent(evt)
						return
					case out <- evt:
					}
				}
			}
		}
	}()
	return out, nil
}

func (p *Wal2JSONParser) setFatalError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fatalErr == nil {
		p.fatalErr = err
	}
}

// Err returns the fatal parse error that caused the parser to stop, or nil.
func (p *Wal2JSONParser) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fatalErr
}

// decodeWal2JSON converts wal2json format-version 2 message into a WALEvent.
// Format v2 sends separate messages per action (B=Begin, C=Commit, I=Insert, U=Update, D=Delete).
func decodeWal2JSON(walStart uint64, data []byte, tableFilter map[string]struct{}) ([]*model.WALEvent, error) {
	var msg wal2JSONMessageV2
	if err := decodeExactJSON(data, &msg); err != nil {
		return nil, fmt.Errorf("unmarshal wal2json: %w", err)
	}

	switch msg.Action {
	case "I", "U", "D", "T":
		if msg.Schema == "" || msg.Table == "" {
			return nil, fmt.Errorf("row action requires schema and table")
		}
	}
	position := model.WALPosition{LSN: pglogrepl.LSN(walStart).String()}
	txID := strconv.FormatInt(msg.XID, 10)

	evt := model.AcquireWALEvent()
	evt.Position = position
	evt.LSN = position.LSN
	evt.Timestamp = msg.Timestamp.Time
	evt.CommitTime = msg.Timestamp.Time
	evt.TransactionID = txID
	evt.TxID = uint64(msg.XID)
	evt.Schema = msg.Schema
	evt.Table = msg.Table

	switch msg.Action {
	case "B": // Begin
		evt.Begin = true
	case "C": // Commit
		evt.Commit = true
	case "I": // Insert
		if isTableFiltered(msg.Schema, msg.Table, tableFilter) {
			model.ReleaseWALEvent(evt)
			return nil, nil
		}
		evt.Operation = model.OperationInsert
		populateMapFromColumns(evt.NewValues, msg.Columns)
	case "U": // Update
		if isTableFiltered(msg.Schema, msg.Table, tableFilter) {
			model.ReleaseWALEvent(evt)
			return nil, nil
		}
		evt.Operation = model.OperationUpdate
		populateMapFromColumns(evt.NewValues, msg.Columns)
		populateMapFromColumns(evt.OldValues, msg.Identity)
	case "D": // Delete
		if isTableFiltered(msg.Schema, msg.Table, tableFilter) {
			model.ReleaseWALEvent(evt)
			return nil, nil
		}
		evt.Operation = model.OperationDelete
		populateMapFromColumns(evt.OldValues, msg.Identity)
	case "T": // Truncate
		if isTableFiltered(msg.Schema, msg.Table, tableFilter) {
			model.ReleaseWALEvent(evt)
			return nil, nil
		}
		evt.Operation = model.OperationDDL
	default:
		model.ReleaseWALEvent(evt)
		return nil, fmt.Errorf("unsupported wal2json action %q", msg.Action)
	}

	if !evt.Begin && !evt.Commit {
		evt.Recovery = &model.RecoveryChange{Version: 1, Plugin: string(PluginWal2JSON), Data: append([]byte(nil), data...), WALStart: walStart, LSN: evt.LSN, Position: evt.Position, TxID: evt.TxID, CommitTime: evt.CommitTime}
	}
	return []*model.WALEvent{evt}, nil
}

// isTableFiltered returns true if the table should be filtered out.
func isTableFiltered(schema, table string, filter map[string]struct{}) bool {
	if len(filter) == 0 {
		return false
	}
	_, ok := filter[schema+"."+table]
	return !ok
}

// pgTime handles PostgreSQL timestamp format (space separator instead of T).
type pgTime struct {
	time.Time
}

func (t *pgTime) UnmarshalJSON(data []byte) error {
	// Handle JSON null (unquoted)
	if bytes.Equal(data, []byte("null")) {
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("timestamp must be a JSON string: %w", err)
	}
	if s == "" || s == "null" {
		return nil
	}

	// Try RFC3339 first, then PostgreSQL format
	formats := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999-07:00",
		"2006-01-02 15:04:05.999999-07",
		"2006-01-02 15:04:05.999999Z07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05-07",
		"2006-01-02 15:04:05Z07:00",
	}

	var err error
	for _, format := range formats {
		t.Time, err = time.Parse(format, s)
		if err == nil {
			return nil
		}
	}
	return fmt.Errorf("cannot parse timestamp %q", s)
}

// wal2JSONMessageV2 matches wal2json format-version 2 output.
// Each message is a separate JSON object with an action field.
type wal2JSONMessageV2 struct {
	Action    string           `json:"action"` // B=Begin, C=Commit, I=Insert, U=Update, D=Delete, T=Truncate
	XID       int64            `json:"xid"`
	Timestamp pgTime           `json:"timestamp"`
	Schema    string           `json:"schema,omitempty"`
	Table     string           `json:"table,omitempty"`
	Columns   []wal2JSONColumn `json:"columns,omitempty"`  // New values for I/U
	Identity  []wal2JSONColumn `json:"identity,omitempty"` // Old key values for U/D
}

// wal2JSONColumn represents a column in format-version 2.
type wal2JSONColumn struct {
	Name  string      `json:"name"`
	Type  string      `json:"type"`
	Value interface{} `json:"value"`
}

// populateMapFromColumns populates an existing map with column data.
// Returns the populated map, or nil if cols is empty.
func populateMapFromColumns(m map[string]interface{}, cols []wal2JSONColumn) map[string]interface{} {
	if len(cols) == 0 {
		return nil
	}
	for _, col := range cols {
		m[col.Name] = col.Value
	}
	return m
}

// decodeExactJSON preserves numbers at every nesting level and rejects trailing input.
func decodeExactJSON(data []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := d.Decode(out); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON: %v", err)
	}
	return nil
}
