package publisher

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"better-cdc/internal/metrics"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
)

// JetStreamPublisher publishes messages to NATS JetStream with ack handling.
// Implements both Publisher and BatchPublisher interfaces.
type JetStreamPublisher struct {
	metricsCancel context.CancelFunc
	metricsDone   chan struct{}
	connected     atomic.Bool
	objects       nats.ObjectStore
	opts          JetStreamOptions
	nc            *nats.Conn
	js            nats.JetStreamContext
	logger        *zap.Logger
	promMetrics   *metrics.Metrics
}

type JetStreamOptions struct {
	EnableDLQ                               bool
	DLQStream, DLQBucket, DLQSubjectPrefix  string
	DLQMaxBytes, DLQIndexMaxBytes           int64
	DLQTimeout                              time.Duration // Deadline for one quarantine write (default: 1m)
	CredentialsFile, TLSCA, TLSCert, TLSKey string

	URLs                   []string
	Username               string
	Password               string
	ConnectTimeout         time.Duration
	PublishTimeout         time.Duration
	PublishAsyncMaxPending int
	StreamName             string
	StreamSubjects         []string
	StreamStorage          string        // "file" or "memory" (default: file)
	StreamReplicas         int           // Number of replicas (default: 1)
	StreamMaxAge           time.Duration // Max age for messages (default: 72h)
	DuplicateWindow        time.Duration // De-duplication window (default: 10m)
}

func NewJetStreamPublisher(opts JetStreamOptions, logger *zap.Logger) *JetStreamPublisher {
	if logger == nil {
		logger = zap.NewNop()
	}
	if opts.StreamName == "" {
		opts.StreamName = "CDC"
	}
	if opts.StreamReplicas <= 0 {
		opts.StreamReplicas = 1
	}
	if opts.DuplicateWindow <= 0 {
		opts.DuplicateWindow = 10 * time.Minute
	}
	if opts.DLQTimeout <= 0 {
		opts.DLQTimeout = time.Minute
	}
	if opts.DLQStream == "" {
		opts.DLQStream = opts.StreamName + "_DLQ"
	}
	if opts.DLQBucket == "" {
		opts.DLQBucket = opts.StreamName + "_RECOVERY"
	}
	if opts.DLQSubjectPrefix == "" {
		opts.DLQSubjectPrefix = "cdc_dlq"
	}
	if opts.DLQMaxBytes <= 0 {
		opts.DLQMaxBytes = 1 << 30
	}
	if opts.DLQIndexMaxBytes <= 0 {
		opts.DLQIndexMaxBytes = 64 << 20
	}
	return &JetStreamPublisher{
		opts:        opts,
		logger:      logger,
		promMetrics: metrics.GlobalMetrics,
	}
}

func (p *JetStreamPublisher) connectNATS() error {
	if len(p.opts.URLs) == 0 {
		return fmt.Errorf("no NATS URLs provided")
	}
	natsOpts := []nats.Option{
		nats.Timeout(p.opts.ConnectTimeout),
		nats.Name("better-cdc-publisher"),
		nats.MaxReconnects(-1), // Retry forever
		nats.ReconnectWait(2 * time.Second),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			p.logger.Warn("NATS disconnected", zap.Error(err))
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			p.logger.Info("NATS reconnected", zap.String("url", redactURL(nc.ConnectedUrl())))
		}),
	}
	if p.opts.CredentialsFile != "" {
		natsOpts = append(natsOpts, nats.UserCredentials(p.opts.CredentialsFile))
	}
	if p.opts.TLSCA != "" || p.opts.TLSCert != "" {
		natsOpts = append(natsOpts, nats.Secure(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	if p.opts.TLSCA != "" {
		natsOpts = append(natsOpts, nats.RootCAs(p.opts.TLSCA))
	}
	if p.opts.TLSCert != "" {
		natsOpts = append(natsOpts, nats.ClientCert(p.opts.TLSCert, p.opts.TLSKey))
	}
	if p.opts.Username != "" {
		natsOpts = append(natsOpts, nats.UserInfo(p.opts.Username, p.opts.Password))
	}

	connectURL := strings.Join(p.opts.URLs, ",")
	nc, err := nats.Connect(connectURL, natsOpts...)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	js, err := nc.JetStream(nats.PublishAsyncMaxPending(p.publishAsyncMaxPending()))
	if err != nil {
		_ = nc.Drain()
		return fmt.Errorf("jetstream: %w", err)
	}
	p.nc = nc
	p.js = js
	return nil
}

func (p *JetStreamPublisher) cleanupFailedConnect() {
	if p.nc != nil {
		_ = p.nc.Drain()
	}
	p.nc = nil
	p.js = nil
	p.objects = nil
}

func (p *JetStreamPublisher) Connect() error {
	if err := p.connectNATS(); err != nil {
		return err
	}
	if err := p.ensureStream(); err != nil {
		p.cleanupFailedConnect()
		return err
	}
	if err := p.ensureQuarantine(); err != nil {
		p.cleanupFailedConnect()
		return err
	}
	p.connected.Store(true)
	if p.opts.EnableDLQ {
		metricsCtx, cancel := context.WithCancel(context.Background())
		p.metricsCancel = cancel
		p.metricsDone = make(chan struct{})
		go func() {
			defer close(p.metricsDone)
			tick := time.NewTicker(5 * time.Second)
			defer tick.Stop()
			for {
				pollCtx, done := context.WithTimeout(metricsCtx, p.publishTimeout())
				_ = p.Ready(pollCtx)
				done()
				select {
				case <-metricsCtx.Done():
					return
				case <-tick.C:
				}
			}
		}()
	}
	p.logger.Info("connected to nats jetstream", zap.String("stream", p.streamName()))
	return nil
}

// ConnectDLQReadOnly connects to existing DLQ index and object store resources
// without creating streams/buckets, touching the live CDC stream, or spawning
// background metric polling goroutines.
func (p *JetStreamPublisher) ConnectDLQReadOnly(ctx context.Context) error {
	if err := p.connectNATS(); err != nil {
		return err
	}
	if err := p.openExistingQuarantine(ctx); err != nil {
		p.cleanupFailedConnect()
		return err
	}
	p.connected.Store(true)
	return nil
}

// ConnectForRedrive connects to an existing live stream and existing DLQ
// resources for redrive without creating missing streams/buckets or spawning
// background metric polling goroutines.
func (p *JetStreamPublisher) ConnectForRedrive(ctx context.Context) error {
	if err := p.connectNATS(); err != nil {
		return err
	}
	expected := p.expectedStreamConfig()
	info, err := p.js.StreamInfo(expected.Name, nats.Context(ctx))
	if err != nil {
		p.cleanupFailedConnect()
		return fmt.Errorf("lookup live stream %q: %w", expected.Name, err)
	}
	if err := validateStreamConfig(&info.Config, expected); err != nil {
		p.cleanupFailedConnect()
		return fmt.Errorf("existing stream %q does not match configuration: %w", expected.Name, err)
	}
	if err := p.openExistingQuarantine(ctx); err != nil {
		p.cleanupFailedConnect()
		return err
	}
	p.connected.Store(true)
	return nil
}

func (p *JetStreamPublisher) Publish(ctx context.Context, subject string, data []byte, eventID string) error {
	if p.js == nil {
		return fmt.Errorf("jetstream not connected")
	}
	pubCtx, cancel := context.WithTimeout(ctx, p.publishTimeout())
	defer cancel()

	opts := []nats.PubOpt{nats.ExpectStream(p.streamName()), nats.Context(pubCtx)}
	if eventID != "" {
		opts = append(opts, nats.MsgId(eventID))
	}
	ack, err := p.js.Publish(subject, data, opts...)
	if err != nil {
		p.promMetrics.JetstreamAckFailure.Inc()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("publish: %w", err)
	}
	p.promMetrics.JetstreamPublished.Inc()
	p.logger.Debug("published to jetstream", zap.String("subject", subject), zap.String("stream", ack.Stream), zap.Uint64("seq", ack.Sequence))
	return nil
}

func (p *JetStreamPublisher) PublishWithRetries(ctx context.Context, subject string, data []byte, maxRetries int, eventID string) error {
	var lastErr error
	for i := 0; i <= maxRetries; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff(i - 1)):
			}
		}
		if err := p.Publish(ctx, subject, data, eventID); err != nil {
			lastErr = err
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if IsPermanentPublishError(err) {
				return fmt.Errorf("permanent publish failure: %w", err)
			}
			continue
		}
		return nil
	}
	return fmt.Errorf("publish failed after retries: %w", lastErr)
}

func (p *JetStreamPublisher) Close() error {
	p.connected.Store(false)
	if p.metricsCancel != nil {
		p.metricsCancel()
		<-p.metricsDone
	}
	if p.nc != nil {
		p.logger.Info("closing nats connection")
		return p.nc.Drain()
	}
	return nil
}

func (p *JetStreamPublisher) Ready(ctx context.Context) error {
	if !p.connected.Load() {
		return fmt.Errorf("publisher is not active")
	}
	if p.nc == nil || p.js == nil {
		return fmt.Errorf("jetstream not connected")
	}
	if !p.nc.IsConnected() {
		return fmt.Errorf("nats connection status is %s", p.nc.Status().String())
	}
	// Re-validate on every probe so out-of-band stream edits (duplicate window,
	// retention, storage, subjects) fail readiness instead of drifting silently.
	live, err := p.js.StreamInfo(p.streamName(), nats.Context(ctx))
	if err != nil {
		return err
	}
	if err := validateStreamConfig(&live.Config, p.expectedStreamConfig()); err != nil {
		return fmt.Errorf("stream %q no longer matches configuration: %w", p.streamName(), err)
	}
	if p.opts.EnableDLQ {
		index, err := p.js.StreamInfo(p.opts.DLQStream, nats.Context(ctx))
		if err != nil {
			return err
		}
		if err := validateQuarantineStream(&index.Config, p.expectedQuarantineStreamConfig()); err != nil {
			return err
		}
		metrics.Pilot.DLQRecords.Set(int64(index.State.Msgs))
		if index.State.Msgs > 0 {
			metrics.Pilot.DLQOldest.Set(index.State.FirstTime.Unix())
		} else {
			metrics.Pilot.DLQOldest.Set(0)
		}
		if int64(index.State.Bytes) >= p.opts.DLQIndexMaxBytes {
			return fmt.Errorf("DLQ index capacity exhausted")
		}
		bucket, err := p.js.StreamInfo("OBJ_"+p.opts.DLQBucket, nats.Context(ctx))
		if err != nil {
			return err
		}
		if err := p.validateQuarantineBucket(&bucket.Config); err != nil {
			return err
		}
		metrics.Pilot.DLQBytes.Set(int64(bucket.State.Bytes))
		if int64(bucket.State.Bytes) >= p.opts.DLQMaxBytes {
			return fmt.Errorf("DLQ bucket capacity exhausted")
		}
	}
	return nil
}

func backoff(attempt int) time.Duration {
	if attempt < 0 {
		return time.Second
	}
	const maxAttempt = 3 // cap at 8 seconds (2^3)
	if attempt > maxAttempt {
		attempt = maxAttempt
	}
	return time.Duration(1<<attempt) * time.Second
}

func (p *JetStreamPublisher) publishAsyncMaxPending() int {
	if p.opts.PublishAsyncMaxPending > 0 {
		return p.opts.PublishAsyncMaxPending
	}
	return 256
}

func (p *JetStreamPublisher) publishTimeout() time.Duration {
	if p.opts.PublishTimeout > 0 {
		return p.opts.PublishTimeout
	}
	return 5 * time.Second
}

func (p *JetStreamPublisher) ensureStream() error {
	if p.js == nil {
		return fmt.Errorf("jetstream not initialized")
	}
	expected := p.expectedStreamConfig()
	streamName := expected.Name

	if info, err := p.js.StreamInfo(streamName); err == nil {
		if err := validateStreamConfig(&info.Config, expected); err != nil {
			return fmt.Errorf("existing stream %q does not match configuration: %w", streamName, err)
		}
		p.logger.Debug("stream already exists", zap.String("stream", streamName))
		return nil
	} else if !errors.Is(err, nats.ErrStreamNotFound) {
		return fmt.Errorf("lookup stream: %w", err)
	}

	if _, err := p.js.AddStream(expected); err != nil {
		return fmt.Errorf("create stream: %w", err)
	}
	p.logger.Info("created jetstream stream",
		zap.String("stream", streamName),
		zap.Strings("subjects", expected.Subjects),
		zap.String("storage", p.opts.StreamStorage),
		zap.Int("replicas", expected.Replicas),
		zap.Duration("max_age", expected.MaxAge),
		zap.Duration("duplicate_window", expected.Duplicates))
	return nil
}

func (p *JetStreamPublisher) streamName() string {
	if p.opts.StreamName != "" {
		return p.opts.StreamName
	}
	return "CDC"
}

func (p *JetStreamPublisher) expectedStreamConfig() *nats.StreamConfig {
	subjects := append([]string(nil), p.opts.StreamSubjects...)
	if len(subjects) == 0 {
		subjects = []string{"cdc.>"}
	}

	storage := nats.FileStorage
	if strings.EqualFold(p.opts.StreamStorage, "memory") {
		storage = nats.MemoryStorage
	}
	replicas := p.opts.StreamReplicas
	if replicas < 1 {
		replicas = 1
	}
	maxAge := p.opts.StreamMaxAge
	if maxAge <= 0 {
		maxAge = 72 * time.Hour
	}
	dupWindow := p.opts.DuplicateWindow
	if dupWindow <= 0 {
		dupWindow = 10 * time.Minute
	}

	return &nats.StreamConfig{
		Name:       p.streamName(),
		Subjects:   subjects,
		Retention:  nats.LimitsPolicy,
		Storage:    storage,
		Replicas:   replicas,
		MaxAge:     maxAge,
		Duplicates: dupWindow,
	}
}

func validateStreamConfig(actual *nats.StreamConfig, expected *nats.StreamConfig) error {
	if actual == nil {
		return fmt.Errorf("stream config is nil")
	}
	if expected == nil {
		return fmt.Errorf("expected stream config is nil")
	}
	if actual.Name != expected.Name {
		return fmt.Errorf("name mismatch: got %q want %q", actual.Name, expected.Name)
	}
	if !sameSubjects(actual.Subjects, expected.Subjects) {
		return fmt.Errorf("subjects mismatch: got %v want %v", actual.Subjects, expected.Subjects)
	}
	if actual.Retention != expected.Retention {
		return fmt.Errorf("retention mismatch: got %v want %v", actual.Retention, expected.Retention)
	}
	if actual.Storage != expected.Storage {
		return fmt.Errorf("storage mismatch: got %v want %v", actual.Storage, expected.Storage)
	}
	if actual.Replicas != expected.Replicas {
		return fmt.Errorf("replicas mismatch: got %d want %d", actual.Replicas, expected.Replicas)
	}
	if actual.MaxAge != expected.MaxAge {
		return fmt.Errorf("max age mismatch: got %v want %v", actual.MaxAge, expected.MaxAge)
	}
	if actual.Duplicates != expected.Duplicates {
		return fmt.Errorf("duplicate window mismatch: got %v want %v (set DUPLICATE_WINDOW=%v or edit the stream)", actual.Duplicates, expected.Duplicates, actual.Duplicates)
	}
	return nil
}

func sameSubjects(actual []string, expected []string) bool {
	a := append([]string(nil), actual...)
	e := append([]string(nil), expected...)
	sort.Strings(a)
	sort.Strings(e)
	return slices.Equal(a, e)
}

// PublishBatchAsync sends multiple messages asynchronously without waiting for acks.
// Returns immediately with pending acks to monitor.
func (p *JetStreamPublisher) PublishBatchAsync(ctx context.Context, items []PublishItem) ([]*PendingAck, error) {
	if p.js == nil {
		return nil, fmt.Errorf("jetstream not connected")
	}

	pending := make([]*PendingAck, 0, len(items))

	for _, item := range items {
		select {
		case <-ctx.Done():
			return pending, ctx.Err()
		default:
		}

		pend := &PendingAck{
			Subject: item.Subject,
			EventID: item.EventID,
			TxID:    item.TxID,
			done:    make(chan struct{}),
		}

		opts := []nats.PubOpt{nats.ExpectStream(p.streamName())}
		if item.EventID != "" {
			opts = append(opts, nats.MsgId(item.EventID))
		}
		pa, err := p.js.PublishAsync(item.Subject, item.Data, opts...)
		if err != nil {
			pend.complete(false, err)
			pending = append(pending, pend)
			p.promMetrics.JetstreamAckFailure.Inc()
			continue
		}

		pending = append(pending, pend)

		// Launch goroutine to await this specific ack
		go p.awaitPendingAck(pend, pa, item.Subject)
	}

	return pending, nil
}

func (p *JetStreamPublisher) awaitPendingAck(pend *PendingAck, pa nats.PubAckFuture, subject string) {
	select {
	case ack := <-pa.Ok():
		if ack != nil {
			pend.complete(true, nil)
			p.promMetrics.JetstreamPublished.Inc()
			p.logger.Debug("async ack received",
				zap.String("subject", subject),
				zap.Uint64("seq", ack.Sequence))
			return
		}
		pend.complete(false, fmt.Errorf("nil ack"))
		p.promMetrics.JetstreamAckFailure.Inc()
	case err := <-pa.Err():
		pend.complete(false, err)
		p.promMetrics.JetstreamAckFailure.Inc()
	case <-time.After(p.publishTimeout()):
		pend.complete(false, fmt.Errorf("ack timeout"))
		p.promMetrics.JetstreamAckFailure.Inc()
	}
}

// WaitForAcks blocks until all pending acks are resolved or timeout.
// Returns a BatchResult with detailed per-item status.
func (p *JetStreamPublisher) WaitForAcks(ctx context.Context, pending []*PendingAck, items []PublishItem, timeout time.Duration) (*BatchResult, error) {
	result := &BatchResult{
		Total:       len(pending),
		FailedItems: make([]int, 0),
	}

	if len(pending) == 0 {
		return result, nil
	}

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	// Track which items completed (vs timed out)
	completed := make([]bool, len(pending))

	for i, pend := range pending {
		select {
		case <-ctx.Done():
			// Context cancelled - count what we have so far
			result.FirstError = ctx.Err()
			p.countResults(pending, completed, result)
			return result, ctx.Err()
		case <-deadline.C:
			// Timeout - tally actual results, then build error with accurate counts
			p.countResults(pending, completed, result)
			result.FirstError = fmt.Errorf("timeout waiting for acks: %d/%d resolved", result.Succeeded, len(pending))
			return result, result.FirstError
		case <-pend.done:
			completed[i] = true
			if pend.IsAcked() {
				result.Succeeded++
			} else {
				result.Failed++
				result.FailedItems = append(result.FailedItems, i)
				if pend.Err != nil && result.FirstError == nil {
					result.FirstError = pend.Err
				}
			}
		}
	}

	// All completed
	return result, result.FirstError
}

// countResults tallies the final results after timeout/cancellation.
func (p *JetStreamPublisher) countResults(pending []*PendingAck, completed []bool, result *BatchResult) {
	result.Succeeded = 0
	result.Failed = 0
	result.FailedItems = result.FailedItems[:0]

	for i, pend := range pending {
		if pend.IsAcked() {
			result.Succeeded++
		} else {
			result.Failed++
			result.FailedItems = append(result.FailedItems, i)
		}
		// Mark incomplete items as failed
		if !completed[i] && !pend.IsAcked() {
			if result.FirstError == nil {
				result.FirstError = fmt.Errorf("item %d did not complete", i)
			}
		}
	}
}

func (p *JetStreamPublisher) AckTimeout() time.Duration { return p.publishTimeout() }
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "[invalid URL]"
	}
	u.User = nil
	u.RawQuery = ""
	return u.String()
}
