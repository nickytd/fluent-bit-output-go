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
// or this many payload bytes, out of bbolt in a short read txn, and exports
// them as one merged request with no txn open, then deletes them. This keeps read
// txns short, so Enqueue never waits on a network call to remap the file,
// and caps the crash-replay window at one batch.
//
// The byte cap is also the request size cap: 3 MiB leaves headroom under the
// 4 MiB that gRPC servers accept by default. One entry larger than the cap is
// still read, and sent, on its own.
const (
	batchMaxEntries = 100
	batchMaxBytes   = 3 << 20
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

	unmarshaler := &plog.ProtoUnmarshaler{}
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
			n, failed, requested := q.drainBatch(ctx, logger, exp, unmarshaler)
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
	unmarshaler plog.Unmarshaler,
) (int, bool, time.Duration) {
	batch, err := q.readBatch(batchMaxEntries, batchMaxBytes)
	if err != nil {
		logger.Error("consumer: read queue", "err", err)
		return 0, true, 0
	}
	res := q.exportBatch(ctx, logger, exp, unmarshaler, batch)
	if err := q.deleteKeys(res.keys); err != nil {
		logger.Error("consumer: delete exported payloads", "err", err)
		return len(batch), true, 0
	}
	return len(batch), res.failed, res.retryDelay
}

// batchResult is the outcome of exportBatch.
type batchResult struct {
	keys       [][]byte      // entries to delete: exported, corrupt, or permanently rejected
	failed     bool          // an Export failed with a retryable error
	retryDelay time.Duration // delay the backend asked for, 0 if none
}

// exportBatch exports batch as one request. Each entry is decoded on its
// own first: that is the corruption check, and a corrupt entry is dropped
// here (a merged decode could miss it, because a truncated entry can borrow
// bytes from the next one). The decoded entries are then merged into one
// request, in order.
//
// If the backend rejects the request permanently, the batch is split in half
// and each half is sent the same way, the first half first, so FIFO order
// holds. Splitting ends at single entries, which go through the circuit
// breaker (see dropRejected). It stops at the first retryable failure and
// leaves the rest queued.
//
// exportBatch also stops when ctx is cancelled. The remaining entries stay
// queued for the next start, and a shutdown is not logged or counted as an
// export failure.
func (q *Queue) exportBatch(
	ctx context.Context,
	logger *slog.Logger,
	exp exporter.Exporter,
	unmarshaler plog.Unmarshaler,
	batch []entry,
) batchResult {
	res := batchResult{keys: make([][]byte, 0, len(batch))}
	group := make([]entry, 0, len(batch))
	request := plog.NewLogs()
	for _, e := range batch {
		logs, err := unmarshaler.UnmarshalLogs(e.data)
		if err != nil {
			// A payload we cannot decode will never succeed on retry, so
			// drop it rather than pin the queue on a poison entry.
			logger.Error("consumer: corrupt payload, dropping it", "err", err)
			q.countExport(ctx, q.attrDropped, 1)
			res.keys = append(res.keys, e.key)
			continue
		}
		logs.ResourceLogs().MoveAndAppendTo(request.ResourceLogs())
		group = append(group, e)
	}
	if len(group) > 0 {
		q.exportGroup(ctx, logger, exp, unmarshaler, group, request, &res)
	}
	return res
}

// exportGroup sends request, the merged entries of group. It returns false
// when the caller must stop: a retryable failure, the circuit breaker, or
// shutdown.
func (q *Queue) exportGroup(
	ctx context.Context,
	logger *slog.Logger,
	exp exporter.Exporter,
	unmarshaler plog.Unmarshaler,
	group []entry,
	request plog.Logs,
	res *batchResult,
) bool {
	if ctx.Err() != nil {
		return false
	}
	if len(group) > 1 && q.rejectStreak >= maxConsecutiveRejections {
		// The breaker has tripped: probe with the first entry alone. If the
		// backend accepts it, the streak resets and the rest goes out as
		// usual; if not, it is kept and the consumer backs off. That is one
		// request per backoff, and a batch that mixes good and rejected
		// entries cannot stay pinned behind the breaker.
		return q.exportSplit(ctx, logger, exp, unmarshaler, group, 1, res)
	}
	records := request.LogRecordCount()
	err := exp.Export(ctx, request)
	switch {
	case err == nil:
		q.countExport(ctx, q.attrSuccess, len(group))
		q.rejectStreak = 0
		for _, e := range group {
			res.keys = append(res.keys, e.key)
		}
		return true
	case ctx.Err() != nil:
		return false
	case exporter.IsPermanent(err) && len(group) > 1:
		logger.Warn("consumer: backend rejected a request; splitting it to find the rejected entry",
			"err", err, "entries", len(group))
		return q.exportSplit(ctx, logger, exp, unmarshaler, group, len(group)/2, res)
	case exporter.IsPermanent(err):
		return q.dropRejected(ctx, logger, err, group, records, res)
	default:
		logger.Error("consumer: export error, preserving payloads for retry", "err", err, "entries", len(group))
		q.countExport(ctx, q.attrFailure, len(group))
		res.failed = true
		res.retryDelay, _ = exporter.RetryDelay(err)
		return false
	}
}

// exportSplit sends group[:at], then group[at:]. Each part is decoded again
// from its stored bytes: exportGroup's request was moved out of the entries,
// and splitting only happens on the rare rejection path.
func (q *Queue) exportSplit(
	ctx context.Context,
	logger *slog.Logger,
	exp exporter.Exporter,
	unmarshaler plog.Unmarshaler,
	group []entry,
	at int,
	res *batchResult,
) bool {
	for _, half := range [][]entry{group[:at], group[at:]} {
		request, err := decodeGroup(unmarshaler, half)
		if err != nil {
			// Cannot happen: exportBatch decoded every entry already.
			logger.Error("consumer: decode entries for a split request", "err", err)
			res.failed = true
			return false
		}
		if !q.exportGroup(ctx, logger, exp, unmarshaler, half, request, res) {
			return false
		}
	}
	return true
}

// dropRejected handles a permanently rejected single entry. It is dropped
// while the circuit breaker allows it. Otherwise it is kept and a failure is
// reported, so the consumer backs off until an export succeeds.
func (q *Queue) dropRejected(ctx context.Context, logger *slog.Logger, err error, group []entry, records int, res *batchResult) bool {
	if q.rejectStreak < maxConsecutiveRejections {
		q.rejectStreak++
		logger.Error("consumer: backend permanently rejected payload, dropping it",
			"err", err, "log_records", records)
		q.countExport(ctx, q.attrDropped, 1)
		res.keys = append(res.keys, group[0].key)
		return true
	}
	logger.Error("consumer: backend rejected every recent payload and looks misconfigured; keeping payloads until an export succeeds",
		"err", err, "rejected_in_a_row", q.rejectStreak, "entries", len(group))
	q.countExport(ctx, q.attrFailure, len(group))
	res.failed = true
	return false
}

// decodeGroup decodes the entries of group and merges them into one request.
func decodeGroup(unmarshaler plog.Unmarshaler, group []entry) (plog.Logs, error) {
	request := plog.NewLogs()
	for _, e := range group {
		logs, err := unmarshaler.UnmarshalLogs(e.data)
		if err != nil {
			return plog.Logs{}, fmt.Errorf("decode entry: %w", err)
		}
		logs.ResourceLogs().MoveAndAppendTo(request.ResourceLogs())
	}
	return request, nil
}

// countExport adds n entries to the exports counter for the given outcome.
func (q *Queue) countExport(ctx context.Context, outcome metric.MeasurementOption, n int) {
	if q.exports != nil {
		q.exports.Add(ctx, int64(n), outcome)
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
