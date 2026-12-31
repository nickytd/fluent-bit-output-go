// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	bolt "go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/metric"

	"github.com/nickytd/fluent-bit-output-go/internal/exporter"
)

// Bounds for the export-failure backoff. On repeated Export errors the drain
// loop would otherwise spin at full CPU because hasItems() stays true — one
// key surviving the drain is enough to satisfy the wake condition immediately.
// The backoff doubles from exportBackoffInitial up to exportBackoffMax, and
// each sleep is jittered within [backoff/2, backoff) (see retrySleep), so no
// backoff sleep exceeds exportBackoffMax.
const (
	exportBackoffInitial = 500 * time.Millisecond
	exportBackoffMax     = 30 * time.Second
)

// maxConsecutiveRejections is the circuit breaker for permanent rejections.
// A backend that rejects this many entries in a row, with no success in
// between, is more likely misconfigured (or behind a proxy that rejects
// everything) than receiving that many bad batches. The consumer then stops
// dropping: it keeps the rejected entry and backs off until an export
// succeeds. This caps what a misconfiguration can drop at this many entries.
const maxConsecutiveRejections = 3

// maxRetryDelay caps the delay that a backend can request (HTTP Retry-After,
// gRPC RetryInfo), so a bad header cannot stall the queue for hours.
// retrySleep adds up to delayJitterFraction on top of the capped value, so
// the longest such sleep is maxRetryDelay * (1 + delayJitterFraction) = 6 min.
const maxRetryDelay = 5 * time.Minute

// delayJitterFraction is the jitter added on top of a backend-requested delay.
const delayJitterFraction = 0.2

// retrySleep returns how long to wait before retrying a failed export, for a
// random value r in [0, 1). Jitter spreads the retries of a fleet of pods
// that failed in the same outage, so they do not hit the recovering backend
// in lockstep.
//   - The backoff uses "equal jitter": a sleep in [backoff/2, backoff). It
//     never exceeds the backoff, and so never exceeds exportBackoffMax.
//   - A delay that the backend asked for is a minimum (the OTLP spec says to
//     wait at least that long). It is capped at maxRetryDelay, then gets 0 to
//     +delayJitterFraction on top, so it is never shortened and pods that all
//     hit the cap do not wake up together.
//
// The longer of the two wins.
func retrySleep(backoff, requested time.Duration, r float64) time.Duration {
	half := backoff / 2
	jittered := half + time.Duration(float64(backoff-half)*r)
	if requested <= 0 {
		return jittered
	}
	floor := min(requested, maxRetryDelay)
	return max(jittered, time.Duration(float64(floor)*(1+delayJitterFraction*r)))
}

// jitteredRetrySleep is retrySleep with a random r.
func jitteredRetrySleep(backoff, requested time.Duration) time.Duration {
	return retrySleep(backoff, requested, rand.Float64()) // #nosec G404 -- jitter for retry timing, not a security value
}

// Bounds for one drain batch. The consumer copies at most this many entries,
// or this many payload bytes, out of bbolt in a short read txn. It exports
// them with no txn open, then deletes them. This keeps read txns short, so
// Enqueue never waits on a network call to remap the file, and caps the
// crash-replay window at one batch. The byte cap bounds the copied protobuf
// payloads only: one entry larger than the cap is still read on its own, and
// each entry is decoded into plog.Logs one at a time during export.
const (
	batchMaxEntries = 100
	batchMaxBytes   = 4 << 20
)

// entry is one queue item copied out of bbolt. The bytes that bbolt returns
// are only valid inside the txn, so readBatch copies them.
type entry struct {
	key  []byte
	data []byte
}

func runConsumer(ctx context.Context, q *Queue, logger *slog.Logger, exp exporter.Exporter) {
	defer close(q.done)
	// Use context.Background() for shutdown: ctx is already cancelled when this
	// defer fires, so passing it would cause the exporter to abort immediately.
	defer func() { _ = exp.Shutdown(context.Background()) }()

	backoff := exportBackoffInitial

	for {
		q.mu.Lock()
		hasItems, err := q.hasItems()
		for err == nil && !hasItems && ctx.Err() == nil {
			q.cond.Wait()
			hasItems, err = q.hasItems()
		}
		q.mu.Unlock()

		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logger.Error("consumer: check queue contents", "err", err)
			if !sleepCtx(ctx, jitteredRetrySleep(backoff, 0)) {
				return
			}
			backoff = min(backoff*2, exportBackoffMax)
			continue
		}

		// Drain bounded batches back to back until the queue is empty. No
		// bbolt txn is open while Export runs, so Enqueue can grow and remap
		// the file meanwhile. Only an empty queue goes back to the q.mu /
		// cond.Wait check above, so a backlog does not contend with Enqueue
		// on q.mu once per batch.
		for ctx.Err() == nil {
			n, failed, requested := q.drainBatch(ctx, logger, exp)
			if failed {
				if !sleepCtx(ctx, jitteredRetrySleep(backoff, requested)) {
					return
				}
				backoff = min(backoff*2, exportBackoffMax)
				break
			}
			backoff = exportBackoffInitial
			if n == 0 {
				break
			}
		}
	}
}

// drainBatch reads one bounded batch, exports it, and deletes the entries
// that it handled. It returns the number of entries read (0 means the queue
// is empty), whether the caller must back off, and the retry delay that the
// backend asked for (0 if none).
func (q *Queue) drainBatch(
	ctx context.Context,
	logger *slog.Logger,
	exp exporter.Exporter,
) (int, bool, time.Duration) {
	batch, err := q.readBatch(batchMaxEntries, batchMaxBytes)
	if err != nil {
		logger.Error("consumer: read queue", "err", err)
		return 0, true, 0
	}
	res := q.exportBatch(ctx, logger, exp, batch)
	if err := q.deleteKeys(res.keys); err != nil {
		logger.Error("consumer: delete exported payloads", "err", err)
		return len(batch), true, 0
	}
	return len(batch), res.failed, res.retryDelay
}

// batchResult is the outcome of exportBatch.
type batchResult struct {
	keys       [][]byte      // entries to delete: exported or permanently rejected
	failed     bool          // an Export failed with a retryable error
	retryDelay time.Duration // delay the backend asked for, 0 if none
}

// exportBatch exports the entries in batch in order. Each entry's stored
// bytes go to the exporter as they are; the consumer does not decode them.
// It stops at the first retryable failure, so retries keep FIFO order. An
// entry that the backend permanently rejects is dropped: it would never
// succeed, and keeping it would block the queue behind it forever. A corrupt
// entry is caught the same way, because the backend (or the stdout
// exporter) cannot decode it and rejects it permanently.
// exportBatch also stops when ctx is cancelled. The remaining entries stay
// queued for the next start, and a shutdown is not logged or counted as an
// export failure.
func (q *Queue) exportBatch(
	ctx context.Context,
	logger *slog.Logger,
	exp exporter.Exporter,
	batch []entry,
) batchResult {
	res := batchResult{keys: make([][]byte, 0, len(batch))}
	for _, e := range batch {
		if ctx.Err() != nil {
			return res
		}
		if err := exp.Export(ctx, e.data); err != nil {
			if ctx.Err() != nil {
				return res
			}
			if exporter.IsPermanent(err) {
				if q.rejectStreak < maxConsecutiveRejections {
					q.rejectStreak++
					logger.Error("consumer: backend permanently rejected payload, dropping it",
						"err", err, "log_records", logRecordCount(e.data))
					q.countExport(ctx, q.attrDropped)
					res.keys = append(res.keys, e.key)
					continue
				}
				// Circuit breaker: keep the entry and back off like any
				// retryable failure until an export succeeds.
				logger.Error("consumer: backend rejected every recent payload and looks misconfigured; keeping payloads until an export succeeds",
					"err", err, "rejected_in_a_row", q.rejectStreak)
				q.countExport(ctx, q.attrFailure)
				res.failed = true
				return res
			}
			logger.Error("consumer: export error, preserving payload for retry", "err", err)
			q.countExport(ctx, q.attrFailure)
			res.failed = true
			res.retryDelay, _ = exporter.RetryDelay(err)
			// Stop on the first failure: further keys are almost certainly
			// going to hit the same error, and deleting later successes
			// while leaving earlier failures would reorder retries.
			return res
		}
		q.countExport(ctx, q.attrSuccess)
		q.rejectStreak = 0
		res.keys = append(res.keys, e.key)
	}
	return res
}

// logRecordCount decodes payload only to count its records for a log line,
// on the rare drop path. It returns -1 if the payload cannot be decoded.
func logRecordCount(payload []byte) int {
	logs, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(payload)
	if err != nil {
		return -1
	}
	return logs.LogRecordCount()
}

// countExport adds one export attempt with the given outcome attributes.
func (q *Queue) countExport(ctx context.Context, outcome metric.MeasurementOption) {
	if q.exports != nil {
		q.exports.Add(ctx, 1, outcome)
	}
}

// deleteKeys removes keys from the queue in one write txn.
func (q *Queue) deleteKeys(keys [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	return q.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName)
		for _, k := range keys {
			if err := b.Delete(k); err != nil {
				return fmt.Errorf("delete key: %w", err)
			}
		}
		return nil
	})
}

// sleepCtx blocks for d or until ctx is cancelled. Returns false if ctx was
// cancelled, so the caller can exit its loop promptly on shutdown.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// readBatch copies up to maxEntries entries, or maxBytes of payload (value
// bytes), from the front of the queue in one short read txn. It always
// returns the first entry when the queue is not empty, even if that entry
// alone exceeds maxBytes or maxEntries is below 1, so the queue cannot stall.
func (q *Queue) readBatch(maxEntries, maxBytes int) ([]entry, error) {
	maxEntries = max(maxEntries, 1)
	var batch []entry
	err := q.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketName).Cursor()
		size := 0
		for k, v := c.First(); k != nil && len(batch) < maxEntries; k, v = c.Next() {
			if len(batch) > 0 && size+len(v) > maxBytes {
				break
			}
			batch = append(batch, entry{key: bytes.Clone(k), data: bytes.Clone(v)})
			size += len(v)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read batch: %w", err)
	}
	return batch, nil
}

func (q *Queue) hasItems() (bool, error) {
	var hasItems bool
	err := q.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketName).Cursor()
		k, _ := c.First()
		hasItems = k != nil
		return nil
	})
	return hasItems, err
}
