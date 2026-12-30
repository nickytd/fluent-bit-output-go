// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

// Package queue is the on-disk persistent queue that buffers marshalled
// plog.Logs between Fluent Bit's FLBPluginFlushCtx and the OTLP consumer
// goroutine. It uses a single-file bbolt B+ tree with monotonic 8-byte
// big-endian keys, giving lexicographic FIFO ordering. On startup the
// in-memory sequence counter is reseeded from the bucket's last key so a
// restart with un-drained items never overwrites them.
//
// Each plugin output instance owns its own bbolt file (<queue_dir>/<id>.db)
// so that concurrent bolt.Open calls from multiple instances do not contend
// on bbolt's exclusive file lock.
package queue

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	bolt "go.etcd.io/bbolt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/nickytd/fluent-bit-output-go/internal/exporter"
)

var bucketName = []byte("logs")

// Queue is the per-instance persistent FIFO backed by a bbolt file. Create one
// with New; call Shutdown when the plugin instance exits.
type Queue struct {
	db         *bolt.DB
	writeSeq   atomic.Uint64
	mu         sync.Mutex
	cond       *sync.Cond
	cancelFn   context.CancelFunc
	done       chan struct{}
	shutdown   sync.Once
	closed     atomic.Bool // set true in Shutdown before db.Close; guards Depth()
	instanceID string

	// rejectStreak counts permanent rejections in a row since the last export
	// success (see maxConsecutiveRejections). Only the consumer goroutine
	// uses it.
	rejectStreak int

	// OTel instruments — created from the MeterProvider passed to New.
	enqueued    metric.Int64Counter
	exports     metric.Int64Counter
	attrEnqueue metric.MeasurementOption // pre-built {instance} attr for Enqueue hot path
	attrSuccess metric.MeasurementOption // pre-built {instance, status=success}
	attrFailure metric.MeasurementOption // pre-built {instance, status=failure}
	attrDropped metric.MeasurementOption // pre-built {instance, status=dropped}

	// depthReg is the handle for the depth-gauge callback. Because the plugin's
	// MeterProvider is a process-wide singleton that outlives individual queue
	// instances (it survives Fluent Bit hot-reloads), the callback must be
	// unregistered in Shutdown — otherwise each reload would stack another
	// closure capturing a dead Queue on the same meter.
	depthReg metric.Registration
}

// New opens the bbolt file under dir, spawns the consumer goroutine, and wires
// exp as the drain target. mp is used to register queue depth and throughput
// metrics; pass noop.NewMeterProvider() to disable instrumentation.
func New(logger *slog.Logger, dir string, exp exporter.Exporter, mp metric.MeterProvider) (*Queue, error) {
	return newWithID(logger, dir, exp, mp, "")
}

// NewWithID is like New but sets the instanceID used as a metric label.
func NewWithID(logger *slog.Logger, dir, instanceID string, exp exporter.Exporter, mp metric.MeterProvider) (*Queue, error) {
	return newWithID(logger, dir, exp, mp, instanceID)
}

func newWithID(logger *slog.Logger, dir string, exp exporter.Exporter, mp metric.MeterProvider, instanceID string) (*Queue, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create queue dir: %w", err)
	}
	dbFile := filepath.Join(dir, instanceID+".db")
	if instanceID == "" {
		dbFile = filepath.Join(dir, "queue.db")
	}
	d, err := bolt.Open(dbFile, 0o600, nil)
	if err != nil {
		return nil, fmt.Errorf("open bbolt: %w", err)
	}
	if err := d.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(bucketName)
		return err
	}); err != nil {
		_ = d.Close()
		return nil, fmt.Errorf("create bucket: %w", err)
	}

	q := &Queue{
		db:         d,
		done:       make(chan struct{}),
		instanceID: instanceID,
	}
	q.cond = sync.NewCond(&q.mu)

	// Reseed writeSeq from the last key already on disk so a restart with
	// un-drained items does not overwrite them by starting again from seq=1.
	if err := d.View(func(tx *bolt.Tx) error {
		k, _ := tx.Bucket(bucketName).Cursor().Last()
		if len(k) == 8 {
			q.writeSeq.Store(binary.BigEndian.Uint64(k))
		}
		return nil
	}); err != nil {
		_ = d.Close()
		return nil, fmt.Errorf("seed writeSeq: %w", err)
	}

	q.initMetrics(mp, logger)

	ctx, cancel := context.WithCancel(context.Background())
	q.cancelFn = cancel
	go runConsumer(ctx, q, logger, exp)

	return q, nil
}

// initMetrics registers OTel instruments and the observable depth gauge.
// Errors from instrument creation are non-fatal — the queue works without them.
func (q *Queue) initMetrics(mp metric.MeterProvider, logger *slog.Logger) {
	meter := mp.Meter("flbgoout/queue")

	// Pre-build attribute options once so hot-path callers (Enqueue, consumer)
	// don't allocate on every call.
	q.attrEnqueue = metric.WithAttributes(attribute.String("instance", q.instanceID))
	q.attrSuccess = metric.WithAttributes(
		attribute.String("instance", q.instanceID),
		attribute.String("status", "success"),
	)
	q.attrFailure = metric.WithAttributes(
		attribute.String("instance", q.instanceID),
		attribute.String("status", "failure"),
	)
	q.attrDropped = metric.WithAttributes(
		attribute.String("instance", q.instanceID),
		attribute.String("status", "dropped"),
	)

	var err error
	q.enqueued, err = meter.Int64Counter(
		"flbgoout.queue.enqueued",
		metric.WithDescription("Total log batches written to the bbolt queue."),
		metric.WithUnit("{batch}"),
	)
	if err != nil {
		logger.Warn("queue: failed to create enqueued counter", "err", err)
	}

	q.exports, err = meter.Int64Counter(
		"flbgoout.queue.exports",
		metric.WithDescription("Total queue drain attempts by outcome: success, failure (kept for retry), or dropped (undecodable or permanently rejected by the backend)."),
		metric.WithUnit("{attempt}"),
	)
	if err != nil {
		logger.Warn("queue: failed to create export counter", "err", err)
	}

	// Register an observable gauge that reads the live bucket key count on
	// each scrape. RegisterCallback (not the instrument-level WithInt64Callback)
	// is used so the callback can be Unregister'd in Shutdown — the shared
	// MeterProvider outlives this Queue, so a leaked closure would keep
	// observing a dead queue on every scrape. The closure captures q; Depth()
	// guards against closed DB.
	depthGauge, err := meter.Int64ObservableGauge(
		"flbgoout.queue.depth",
		metric.WithDescription("Current number of un-drained log batches in the bbolt queue."),
		metric.WithUnit("{batch}"),
	)
	if err != nil {
		logger.Warn("queue: failed to create depth gauge", "err", err)
		return
	}
	q.depthReg, err = meter.RegisterCallback(
		func(_ context.Context, o metric.Observer) error {
			o.ObserveInt64(depthGauge, q.Depth(), q.attrEnqueue)
			return nil
		},
		depthGauge,
	)
	if err != nil {
		logger.Warn("queue: failed to register depth callback", "err", err)
	}
}

// Enqueue writes one marshalled plog.Logs batch to the bbolt bucket under the
// next monotonically-increasing key and signals the consumer.
func (q *Queue) Enqueue(data []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed.Load() {
		return fmt.Errorf("bbolt put: queue is shut down")
	}
	seq := q.writeSeq.Add(1)
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], seq)
	if err := q.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketName).Put(key[:], data)
	}); err != nil {
		return fmt.Errorf("bbolt put: %w", err)
	}
	if q.enqueued != nil {
		q.enqueued.Add(context.Background(), 1, q.attrEnqueue)
	}
	q.cond.Signal()
	return nil
}

// Depth returns the number of keys currently in the bbolt bucket via
// BucketStats.KeyN (O(1)). Returns 0 when the DB is closed.
func (q *Queue) Depth() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed.Load() {
		return 0
	}
	var n int64
	if err := q.db.View(func(tx *bolt.Tx) error {
		n = int64(tx.Bucket(bucketName).Stats().KeyN)
		return nil
	}); err != nil {
		return 0
	}
	return n
}

// Shutdown cancels the consumer, waits for it to exit, then marks the DB
// closed and closes it. closed is set before db.Close so Depth() never
// calls View on a closing handle.
func (q *Queue) Shutdown() {
	q.shutdown.Do(func() {
		q.mu.Lock()
		q.closed.Store(true)
		q.cancelFn()
		q.cond.Broadcast()
		q.mu.Unlock()

		<-q.done

		// Remove the depth-gauge callback from the shared meter so it stops
		// being invoked on future scrapes once this queue's DB is closed.
		if q.depthReg != nil {
			_ = q.depthReg.Unregister()
		}

		q.mu.Lock()
		defer q.mu.Unlock()
		_ = q.db.Close()
	})
}
