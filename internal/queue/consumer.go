// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"time"

	bolt "go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/nickytd/fluent-bit-output-go/internal/exporter"
)

// Bounds for the export-failure backoff. On repeated Export errors the drain
// loop would otherwise spin at full CPU because hasItems() stays true — one
// key surviving the drain is enough to satisfy the wake condition immediately.
const (
	exportBackoffInitial = 500 * time.Millisecond
	exportBackoffMax     = 30 * time.Second
)

// Bounds for one drain batch. The consumer copies at most this much out of
// bbolt in a short read txn, exports it with no txn open, then deletes it.
// This keeps read txns short, so Enqueue never waits on a network call to
// remap the file, and caps the crash-replay window at one batch.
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
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, exportBackoffMax)
			continue
		}

		// Drain one bounded batch per iteration. No bbolt txn is open while
		// Export runs, so Enqueue can grow and remap the file meanwhile.
		exportFailed := q.drainBatch(ctx, logger, exp, unmarshaler)

		if exportFailed {
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, exportBackoffMax)
		} else {
			backoff = exportBackoffInitial
		}
	}
}

// drainBatch reads one bounded batch, exports it, and deletes the entries
// that it handled. It returns true when the caller must back off.
func (q *Queue) drainBatch(
	ctx context.Context,
	logger *slog.Logger,
	exp exporter.Exporter,
	unmarshaler plog.Unmarshaler,
) bool {
	batch, err := q.readBatch(batchMaxEntries, batchMaxBytes)
	if err != nil {
		logger.Error("consumer: read queue", "err", err)
		return true
	}
	keys, failed := q.exportBatch(ctx, logger, exp, unmarshaler, batch)
	if err := q.deleteKeys(keys); err != nil {
		logger.Error("consumer: delete exported payloads", "err", err)
		return true
	}
	return failed
}

// exportBatch exports the entries in batch in order. It returns the keys to
// delete (exported and undecodable entries) and whether an Export failed. It
// stops at the first failure, so retries keep FIFO order.
func (q *Queue) exportBatch(
	ctx context.Context,
	logger *slog.Logger,
	exp exporter.Exporter,
	unmarshaler plog.Unmarshaler,
	batch []entry,
) ([][]byte, bool) {
	keys := make([][]byte, 0, len(batch))
	for _, e := range batch {
		logs, err := unmarshaler.UnmarshalLogs(e.data)
		if err != nil {
			// A payload we cannot decode will never succeed on retry,
			// so drop it rather than pin the queue on a poison record.
			logger.Error("consumer: unmarshal error, dropping payload", "err", err)
			keys = append(keys, e.key)
			continue
		}

		if err := exp.Export(ctx, logs); err != nil {
			logger.Error("consumer: export error, preserving payload for retry", "err", err)
			if q.exports != nil {
				q.exports.Add(ctx, 1, q.attrFailure)
			}
			// Stop on the first failure: further keys are almost certainly
			// going to hit the same error, and deleting later successes
			// while leaving earlier failures would reorder retries.
			return keys, true
		}
		if q.exports != nil {
			q.exports.Add(ctx, 1, q.attrSuccess)
		}
		keys = append(keys, e.key)
	}
	return keys, false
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

// readBatch copies up to maxEntries entries, or maxBytes of payload, from the
// front of the queue in one short read txn. It always returns the first entry
// when the queue is not empty, even if that entry alone exceeds maxBytes, so
// one large entry cannot stall the queue.
func (q *Queue) readBatch(maxEntries, maxBytes int) ([]entry, error) {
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
