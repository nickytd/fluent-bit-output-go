// Copyright 2026 nickytd
// SPDX-License-Identifier: Apache-2.0

package queue

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/nickytd/fluent-bit-output-go/internal/exporter"
)

// stubExporter counts Export calls and can be programmed to fail the first
// failUntil calls before succeeding, or to always fail.
type stubExporter struct {
	mu         sync.Mutex
	calls      int
	failUntil  int
	alwaysFail bool
	lastLogs   plog.Logs
	seen       []plog.Logs
}

func (e *stubExporter) Export(_ context.Context, logs plog.Logs) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	e.seen = append(e.seen, logs)
	e.lastLogs = logs
	if e.alwaysFail {
		return errors.New("stub: forced failure")
	}
	if e.calls <= e.failUntil {
		return errors.New("stub: transient failure")
	}
	return nil
}

func (e *stubExporter) Shutdown(context.Context) error { return nil }

func (e *stubExporter) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func bucketKeyCount(t *testing.T, d *bolt.DB) int {
	t.Helper()
	n := 0
	if err := d.View(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("logs")).Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			n++
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
	return n
}

func newLogsWithBody(body string) plog.Logs {
	logs := plog.NewLogs()
	rl := logs.ResourceLogs().AppendEmpty()
	lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	lr.Body().SetStr(body)
	return logs
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newTestQueue creates a Queue backed by a temp dir and registers cleanup.
func newTestQueue(t *testing.T, exp exporter.Exporter) *Queue {
	t.Helper()
	return newTestQueueWithLogger(t, exp, quietLogger())
}

func newTestQueueWithLogger(t *testing.T, exp exporter.Exporter, logger *slog.Logger) *Queue {
	t.Helper()
	q, err := New(logger, t.TempDir(), exp, noop.NewMeterProvider())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(q.Shutdown)
	return q
}

// TestConsumerPreservesKeyOnExportError is the regression test for fix #2.
// Before the fix, the consumer appended the bbolt key to the delete list
// regardless of Export's error, so a failing endpoint would silently drop
// data. This test enqueues one payload, runs the consumer with an exporter
// that fails 3 times then succeeds, and asserts the key survives every
// failure and is only deleted after Export returns nil.
func TestConsumerPreservesKeyOnExportError(t *testing.T) {
	exp := &stubExporter{failUntil: 3}
	q := newTestQueue(t, exp)

	marshaler := &plog.ProtoMarshaler{}
	data, err := marshaler.MarshalLogs(newLogsWithBody("payload"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := q.Enqueue(data); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Wait for the consumer to reach Export at least four times (three
	// failures + one success) or for the bucket to drain.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if bucketKeyCount(t, q.db) == 0 && exp.callCount() >= 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := exp.callCount(); got < 4 {
		t.Fatalf("expected at least 4 Export calls (3 fail + 1 success), got %d", got)
	}
	if n := bucketKeyCount(t, q.db); n != 0 {
		t.Fatalf("expected empty bucket after successful export, got %d keys", n)
	}
}

// TestConsumerWakesOnEnqueueAfterIdle is the regression test for the lost
// wake-up race. The consumer's predicate (hasItems) reads bbolt, and Enqueue
// mutates it then signals; if the Signal is delivered without holding q.mu it
// can slip between the consumer's hasItems() check and its cond.Wait(), leaving
// the batch undrained until the next Enqueue or shutdown. Each iteration here
// drains the queue to empty (so the consumer parks in cond.Wait), then enqueues
// a single fresh batch and requires it to drain promptly — repeated to make the
// narrow interleaving likely to surface.
func TestConsumerWakesOnEnqueueAfterIdle(t *testing.T) {
	exp := &stubExporter{}
	q := newTestQueue(t, exp)

	marshaler := &plog.ProtoMarshaler{}
	data, err := marshaler.MarshalLogs(newLogsWithBody("wake"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	const rounds = 50
	for i := range rounds {
		if err := q.Enqueue(data); err != nil {
			t.Fatalf("Enqueue round %d: %v", i, err)
		}
		// The batch must drain (bucket empties) well within the backoff-free
		// happy path. A lost wake-up would leave it parked past this deadline.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && bucketKeyCount(t, q.db) != 0 {
			time.Sleep(time.Millisecond)
		}
		if n := bucketKeyCount(t, q.db); n != 0 {
			t.Fatalf("round %d: batch not drained after enqueue — consumer missed wake-up (bucket has %d keys)", i, n)
		}
	}

	if got := exp.callCount(); got < rounds {
		t.Fatalf("expected at least %d Export calls, got %d", rounds, got)
	}
}

func TestEnqueueRejectsWritesAfterShutdown(t *testing.T) {
	exp := &stubExporter{}
	q, err := New(quietLogger(), t.TempDir(), exp, noop.NewMeterProvider())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	q.Shutdown()

	if err := q.Enqueue([]byte("after shutdown")); err == nil {
		t.Fatal("Enqueue after Shutdown returned nil")
	}
}

// TestConsumerRetainsKeysWhileEndpointDown verifies that during a sustained
// export outage the bbolt bucket keeps every enqueued payload — the durability
// promise that the pre-fix consumer silently broke.
func TestConsumerRetainsKeysWhileEndpointDown(t *testing.T) {
	exp := &stubExporter{alwaysFail: true}
	q := newTestQueue(t, exp)

	marshaler := &plog.ProtoMarshaler{}
	data, err := marshaler.MarshalLogs(newLogsWithBody("payload"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for range 5 {
		if err := q.Enqueue(data); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}

	// Give the consumer time to fail a few times and enter backoff.
	time.Sleep(300 * time.Millisecond)

	if exp.callCount() == 0 {
		t.Fatal("expected consumer to attempt Export at least once")
	}
	if n := bucketKeyCount(t, q.db); n != 5 {
		t.Fatalf("all 5 keys should be preserved during outage, got %d", n)
	}
}

// TestConsumerBackoffCappedAndInterruptible checks that the export-failure
// backoff does not spin (calls stay bounded over a short window) and that
// ctx cancellation interrupts a pending backoff sleep so shutdown is prompt.
func TestConsumerBackoffCappedAndInterruptible(t *testing.T) {
	exp := &stubExporter{alwaysFail: true}
	// Build the Queue manually so we can time the Shutdown call ourselves.
	dir := t.TempDir()
	q, err := New(quietLogger(), dir, exp, noop.NewMeterProvider())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	marshaler := &plog.ProtoMarshaler{}
	data, err := marshaler.MarshalLogs(newLogsWithBody("payload"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := q.Enqueue(data); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	start := time.Now()

	// Let a couple of failures happen. With exportBackoffInitial=500ms,
	// 200ms is enough for at most one call.
	time.Sleep(200 * time.Millisecond)
	firstWave := exp.callCount()
	if firstWave == 0 {
		t.Fatal("expected at least one Export attempt in 200ms")
	}

	// Shutdown must return promptly even if the consumer is inside sleepCtx.
	done := make(chan struct{})
	go func() {
		q.Shutdown()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Shutdown did not return within 2s (backoff not interruptible)")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("consumer took too long to exit: %v", elapsed)
	}
}

// TestConsumerDeletesUnmarshalablePayload verifies that a corrupt payload is
// dropped instead of pinning the queue on it forever. This is the one place
// where deleting-on-error remains correct behavior.
func TestConsumerDeletesUnmarshalablePayload(t *testing.T) {
	exp := &stubExporter{}
	q := newTestQueue(t, exp)

	// Write raw bytes that are not a valid plog.Logs proto.
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], 1)
	if err := q.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("logs")).Put(key[:], []byte("not a valid proto"))
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	// Signal the consumer so it wakes without waiting for a full Enqueue.
	q.cond.Signal()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if bucketKeyCount(t, q.db) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if n := bucketKeyCount(t, q.db); n != 0 {
		t.Fatalf("corrupt payload should be dropped, bucket still has %d keys", n)
	}
	if exp.callCount() != 0 {
		t.Fatalf("corrupt payload must not reach Export, got %d calls", exp.callCount())
	}
}

// blockingExporter succeeds immediately for the first passThrough calls, then
// blocks every later call until release is closed or ctx is cancelled. It
// signals on blocked the first time a call starts blocking.
type blockingExporter struct {
	passThrough int
	release     chan struct{}
	blocked     chan struct{}
	once        sync.Once
	mu          sync.Mutex
	calls       int
}

func newBlockingExporter(passThrough int) *blockingExporter {
	return &blockingExporter{
		passThrough: passThrough,
		release:     make(chan struct{}),
		blocked:     make(chan struct{}),
	}
}

func (e *blockingExporter) Export(ctx context.Context, _ plog.Logs) error {
	e.mu.Lock()
	e.calls++
	n := e.calls
	e.mu.Unlock()
	if n <= e.passThrough {
		return nil
	}
	e.once.Do(func() { close(e.blocked) })
	select {
	case <-e.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *blockingExporter) Shutdown(context.Context) error { return nil }

func waitBlocked(t *testing.T, exp *blockingExporter) {
	t.Helper()
	select {
	case <-exp.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("exporter never reached the blocking call")
	}
}

// TestConsumerDeletesPerBatch verifies that the consumer deletes exported
// keys after each bounded batch, not at the end of the whole backlog. A crash
// mid-drain therefore replays at most one batch.
func TestConsumerDeletesPerBatch(t *testing.T) {
	const total = 2*batchMaxEntries + 50
	exp := newBlockingExporter(1) // the first batch is one coalesced request

	// Write the whole backlog in one txn, then wake the consumer, so the
	// drain starts with every entry already present.
	q := newTestQueue(t, exp)
	data, err := (&plog.ProtoMarshaler{}).MarshalLogs(newLogsWithBody("batch"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := q.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName)
		for i := range total {
			var key [8]byte
			binary.BigEndian.PutUint64(key[:], uint64(i+1))
			if err := b.Put(key[:], data); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	q.mu.Lock()
	q.cond.Signal()
	q.mu.Unlock()

	// The first batch exports as one request, then the second batch blocks.
	// By then the first batch must already be deleted.
	waitBlocked(t, exp)
	if n := bucketKeyCount(t, q.db); n != total-batchMaxEntries {
		t.Fatalf("expected %d keys after first batch, got %d", total-batchMaxEntries, n)
	}

	close(exp.release)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && bucketKeyCount(t, q.db) != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if n := bucketKeyCount(t, q.db); n != 0 {
		t.Fatalf("expected empty bucket after release, got %d keys", n)
	}
}

// TestEnqueueNotBlockedBySlowExport verifies that a slow Export does not
// block Enqueue, even when Enqueue must grow (and remap) the bbolt file. An
// open read txn holds bbolt's mmap read lock, and a remap needs the write
// lock, so the consumer must not hold a txn across Export.
func TestEnqueueNotBlockedBySlowExport(t *testing.T) {
	exp := newBlockingExporter(0)
	q := newTestQueue(t, exp)

	small, err := (&plog.ProtoMarshaler{}).MarshalLogs(newLogsWithBody("slow"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := q.Enqueue(small); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	waitBlocked(t, exp)
	sizeBefore := fileSize(t, q.db.Path())

	// Large payloads force the file (and mmap) to grow several times.
	big := make([]byte, 4<<20)
	done := make(chan error, 1)
	go func() {
		for range 8 {
			if err := q.Enqueue(big); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(exp.release) // unblock so cleanup can finish
		t.Fatal("Enqueue blocked while Export was in flight")
	}
	close(exp.release)

	// Guard against a vacuous pass: the writes must have grown the file
	// past its starting mmap, which forces bbolt to remap. Without growth,
	// a read txn held across Export would not block Enqueue at all.
	if sizeAfter := fileSize(t, q.db.Path()); sizeAfter < sizeBefore+16<<20 {
		t.Fatalf("file did not grow enough to force a remap: %d -> %d bytes", sizeBefore, sizeAfter)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	return fi.Size()
}

// TestShutdownDuringExportIsNotAFailure verifies that cancelling the
// consumer while an Export is in flight leaves the entry queued and does not
// log an export error.
func TestShutdownDuringExportIsNotAFailure(t *testing.T) {
	exp := newBlockingExporter(0)
	var logBuf syncBuffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	q, err := New(logger, t.TempDir(), exp, noop.NewMeterProvider())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	data, err := (&plog.ProtoMarshaler{}).MarshalLogs(newLogsWithBody("shutdown"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := q.Enqueue(data); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	waitBlocked(t, exp)

	// Stop the consumer, but keep the DB open to inspect it.
	q.cancelFn()
	<-q.done
	if n := bucketKeyCount(t, q.db); n != 1 {
		t.Fatalf("entry must stay queued after shutdown, got %d keys", n)
	}
	q.Shutdown()

	if out := logBuf.String(); strings.Contains(out, "export error") {
		t.Fatalf("shutdown was logged as an export error:\n%s", out)
	}
}

// syncBuffer is a bytes.Buffer that is safe for concurrent use by the
// consumer goroutine (writer) and the test (reader).
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestReadBatchRespectsLimits checks the entry and byte caps, and that a
// single entry larger than the byte cap is still returned on its own so the
// queue cannot stall on it.
func TestReadBatchRespectsLimits(t *testing.T) {
	q := newTestQueue(t, &stubExporter{alwaysFail: true})
	// Stop the consumer so it does not race with the direct reads below.
	q.cancelFn()
	<-q.done

	put := func(seq uint64, size int) {
		t.Helper()
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], seq)
		if err := q.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketName).Put(key[:], make([]byte, size))
		}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}

	put(1, 10)
	put(2, 10)
	put(3, 10)
	put(4, 100)
	put(5, 10)

	tests := []struct {
		name       string
		maxEntries int
		maxBytes   int
		wantSeqs   []uint64
	}{
		{name: "entry cap", maxEntries: 2, maxBytes: 1 << 20, wantSeqs: []uint64{1, 2}},
		{name: "byte cap", maxEntries: 10, maxBytes: 25, wantSeqs: []uint64{1, 2}},
		{name: "byte cap exact", maxEntries: 10, maxBytes: 30, wantSeqs: []uint64{1, 2, 3}},
		{name: "oversized first entry", maxEntries: 10, maxBytes: 5, wantSeqs: []uint64{1}},
		{name: "zero entries clamps to one", maxEntries: 0, maxBytes: 1 << 20, wantSeqs: []uint64{1}},
		{name: "all", maxEntries: 10, maxBytes: 1 << 20, wantSeqs: []uint64{1, 2, 3, 4, 5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			batch, err := q.readBatch(tt.maxEntries, tt.maxBytes)
			if err != nil {
				t.Fatalf("readBatch: %v", err)
			}
			if len(batch) != len(tt.wantSeqs) {
				t.Fatalf("got %d entries, want %d", len(batch), len(tt.wantSeqs))
			}
			for i, e := range batch {
				if got := binary.BigEndian.Uint64(e.key); got != tt.wantSeqs[i] {
					t.Fatalf("entry %d: got seq %d, want %d", i, got, tt.wantSeqs[i])
				}
			}
		})
	}
}

// scriptedExporter returns errs[i] from call i (nil once errs runs out) and
// records when each call happened.
type scriptedExporter struct {
	mu    sync.Mutex
	errs  []error
	calls []time.Time
}

func (e *scriptedExporter) Export(context.Context, plog.Logs) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := len(e.calls)
	e.calls = append(e.calls, time.Now())
	if n < len(e.errs) {
		return e.errs[n]
	}
	return nil
}

func (e *scriptedExporter) Shutdown(context.Context) error { return nil }

func (e *scriptedExporter) callTimes() []time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.calls)
}

func enqueueBodies(t *testing.T, q *Queue, n int) {
	t.Helper()
	data, err := (&plog.ProtoMarshaler{}).MarshalLogs(newLogsWithBody("x"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for range n {
		if err := q.Enqueue(data); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
}

func waitEmpty(t *testing.T, q *Queue, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if bucketKeyCount(t, q.db) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("queue not empty after %v: %d keys", within, bucketKeyCount(t, q.db))
}

// contentExporter rejects, with a PermanentError, any request that contains
// a record whose body starts with "bad" (unless acceptAll is set), and
// records the bodies of every request it accepts. Rejecting by content keeps
// the tests independent of how a coalesced request is split.
type contentExporter struct {
	mu        sync.Mutex
	acceptAll bool
	accepted  [][]string // bodies per accepted request
	calls     []time.Time
}

func (e *contentExporter) Export(_ context.Context, logs plog.Logs) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, time.Now())
	bodies := logBodies(logs)
	if !e.acceptAll {
		for _, b := range bodies {
			if strings.HasPrefix(b, "bad") {
				return &exporter.PermanentError{Err: errors.New("status 400: bad record")}
			}
		}
	}
	e.accepted = append(e.accepted, bodies)
	return nil
}

func (e *contentExporter) Shutdown(context.Context) error { return nil }

func (e *contentExporter) setAcceptAll() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.acceptAll = true
}

// delivered returns every accepted body, in order.
func (e *contentExporter) delivered() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for _, r := range e.accepted {
		out = append(out, r...)
	}
	return out
}

func (e *contentExporter) requests() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.accepted)
}

func (e *contentExporter) callTimes() []time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.calls)
}

func logBodies(logs plog.Logs) []string {
	var out []string
	for i := range logs.ResourceLogs().Len() {
		sls := logs.ResourceLogs().At(i).ScopeLogs()
		for j := range sls.Len() {
			lrs := sls.At(j).LogRecords()
			for k := range lrs.Len() {
				out = append(out, lrs.At(k).Body().Str())
			}
		}
	}
	return out
}

// putEntries writes payloads into the bucket in one txn, then wakes the
// consumer, so the first drain sees all of them (Enqueue would wake the
// consumer after the first entry).
func putEntries(t *testing.T, q *Queue, payloads ...[]byte) {
	t.Helper()
	if err := q.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName)
		for _, p := range payloads {
			var key [8]byte
			binary.BigEndian.PutUint64(key[:], q.writeSeq.Add(1))
			if err := b.Put(key[:], p); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	q.mu.Lock()
	q.cond.Signal()
	q.mu.Unlock()
}

func bodyPayloads(t *testing.T, bodies ...string) [][]byte {
	t.Helper()
	out := make([][]byte, 0, len(bodies))
	for _, b := range bodies {
		data, err := (&plog.ProtoMarshaler{}).MarshalLogs(newLogsWithBody(b))
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		out = append(out, data)
	}
	return out
}

// TestConsumerCoalescesBatchIntoOneRequest verifies that the entries of one
// drain batch are sent in a single Export call, in order.
func TestConsumerCoalescesBatchIntoOneRequest(t *testing.T) {
	exp := &contentExporter{}
	q := newTestQueue(t, exp)
	bodies := []string{"r0", "r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8", "r9"}
	putEntries(t, q, bodyPayloads(t, bodies...)...)

	waitEmpty(t, q, 5*time.Second)
	if n := exp.requests(); n != 1 {
		t.Fatalf("got %d requests, want 1 for one batch", n)
	}
	if got := exp.delivered(); !slices.Equal(got, bodies) {
		t.Fatalf("delivered %v, want %v", got, bodies)
	}
}

// TestConsumerDropsPermanentlyRejectedEntry verifies that when the backend
// rejects a coalesced request, the consumer splits it, drops only the
// rejected entry, delivers the others in order, and does not back off.
func TestConsumerDropsPermanentlyRejectedEntry(t *testing.T) {
	exp := &contentExporter{}
	var logBuf syncBuffer
	q := newTestQueueWithLogger(t, exp, slog.New(slog.NewTextHandler(&logBuf, nil)))
	putEntries(t, q, bodyPayloads(t, "g1", "g2", "bad", "g3", "g4")...)

	waitEmpty(t, q, 5*time.Second)
	if got, want := exp.delivered(), []string{"g1", "g2", "g3", "g4"}; !slices.Equal(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
	// Splits are visible in the log.
	if !strings.Contains(logBuf.String(), "splitting") {
		t.Fatalf("no split log line:\n%s", logBuf.String())
	}
	calls := exp.callTimes()
	if gap := calls[len(calls)-1].Sub(calls[0]); gap >= exportBackoffInitial/2 {
		t.Fatalf("calls spread over %v, want no backoff after the drop", gap)
	}
}

// TestConsumerStopsDroppingWhenEverythingIsRejected verifies the circuit
// breaker with splitting: when the backend rejects everything, only
// maxConsecutiveRejections single entries are dropped. The rest are kept,
// with backoff, until the backend accepts again; then they are delivered.
func TestConsumerStopsDroppingWhenEverythingIsRejected(t *testing.T) {
	exp := &contentExporter{}
	q := newTestQueue(t, exp)
	const total = 2*maxConsecutiveRejections + 1
	var bodies []string
	for i := range total {
		bodies = append(bodies, fmt.Sprintf("bad%d", i))
	}
	putEntries(t, q, bodyPayloads(t, bodies...)...)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && bucketKeyCount(t, q.db) > total-maxConsecutiveRejections {
		time.Sleep(5 * time.Millisecond)
	}
	// Once the breaker has tripped, each retry is one request (no split
	// cascade), and retries are spaced by the backoff (at least 250 ms).
	before := len(exp.callTimes())
	time.Sleep(exportBackoffInitial)
	if extra := len(exp.callTimes()) - before; extra > 2 {
		t.Fatalf("%d requests in %v after the breaker tripped, want at most 2 (one per backoff)", extra, exportBackoffInitial)
	}
	if n := bucketKeyCount(t, q.db); n != total-maxConsecutiveRejections {
		t.Fatalf("got %d keys, want %d (only %d dropped)", n, total-maxConsecutiveRejections, maxConsecutiveRejections)
	}

	exp.setAcceptAll()
	waitEmpty(t, q, 5*time.Second)
	if got, want := exp.delivered(), bodies[maxConsecutiveRejections:]; !slices.Equal(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// TestConsumerRejectionStreakResetsOnSuccess verifies that an export success
// between rejections resets the circuit breaker, so isolated bad entries keep
// being dropped even when there are more than maxConsecutiveRejections.
func TestConsumerRejectionStreakResetsOnSuccess(t *testing.T) {
	exp := &contentExporter{}
	q := newTestQueue(t, exp)
	var bodies, good []string
	for i := range maxConsecutiveRejections + 1 {
		g := fmt.Sprintf("g%d", i)
		bodies = append(bodies, g, fmt.Sprintf("bad%d", i))
		good = append(good, g)
	}
	putEntries(t, q, bodyPayloads(t, bodies...)...)

	waitEmpty(t, q, 5*time.Second)
	if got := exp.delivered(); !slices.Equal(got, good) {
		t.Fatalf("delivered %v, want %v", got, good)
	}
	calls := exp.callTimes()
	if gap := calls[len(calls)-1].Sub(calls[0]); gap >= exportBackoffInitial/2 {
		t.Fatalf("calls spread over %v, want no backoff", gap)
	}
}

// TestConsumerRecoversAfterBreakerTripsInBatch verifies that a tripped
// circuit breaker does not pin a batch that mixes good and rejected entries:
// the consumer sends the first entry alone, its success resets the breaker,
// and the rejected entries after it are dropped again.
func TestConsumerRecoversAfterBreakerTripsInBatch(t *testing.T) {
	exp := &contentExporter{}
	q := newTestQueue(t, exp)
	var bodies []string
	for i := range maxConsecutiveRejections {
		bodies = append(bodies, fmt.Sprintf("bad%d", i))
	}
	bodies = append(bodies, "g0", "bad-late", "g1")
	putEntries(t, q, bodyPayloads(t, bodies...)...)

	waitEmpty(t, q, 5*time.Second)
	if got, want := exp.delivered(), []string{"g0", "g1"}; !slices.Equal(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// TestConsumerDropsCorruptEntriesInBatch verifies that corrupt entries in a
// coalesced batch are found by the per-entry decode and dropped before the
// request is sent, the good entries are delivered in order, and corrupt
// entries do not count toward the circuit breaker (more than
// maxConsecutiveRejections of them in a row are all dropped).
func TestConsumerDropsCorruptEntriesInBatch(t *testing.T) {
	exp := &contentExporter{}
	q := newTestQueue(t, exp)
	good := bodyPayloads(t, "g1", "g2")
	payloads := [][]byte{good[0]}
	for range maxConsecutiveRejections + 2 {
		payloads = append(payloads, []byte{0x0a, 0xff, 0xff, 0xff, 0xff, 0x0f}) // field 1, impossible length
	}
	payloads = append(payloads, good[1])
	putEntries(t, q, payloads...)

	waitEmpty(t, q, 5*time.Second)
	if got, want := exp.delivered(), []string{"g1", "g2"}; !slices.Equal(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// TestConsumerHonorsRetryDelay verifies that the consumer waits at least the
// delay that the backend asked for, even when it is longer than the backoff.
func TestConsumerHonorsRetryDelay(t *testing.T) {
	const delay = 700 * time.Millisecond // longer than the 500 ms initial backoff
	exp := &scriptedExporter{errs: []error{&exporter.RetryAfterError{Err: errors.New("status 429"), Delay: delay}}}
	q := newTestQueue(t, exp)
	enqueueBodies(t, q, 1)

	waitEmpty(t, q, 5*time.Second)
	calls := exp.callTimes()
	if len(calls) != 2 {
		t.Fatalf("got %d Export calls, want 2", len(calls))
	}
	if gap := calls[1].Sub(calls[0]); gap < delay {
		t.Fatalf("retried after %v, want at least %v", gap, delay)
	}
}

func TestRetrySleep(t *testing.T) {
	const (
		low  = 0.0   // smallest random value
		mid  = 0.5   // middle of the range
		high = 0.999 // close to the largest random value
	)
	tests := []struct {
		name    string
		backoff time.Duration
		delay   time.Duration
		r       float64
		want    time.Duration
	}{
		// Equal jitter: [backoff/2, backoff).
		{name: "backoff lowest is half", backoff: time.Second, r: low, want: 500 * time.Millisecond},
		{name: "backoff middle", backoff: time.Second, r: mid, want: 750 * time.Millisecond},
		{name: "backoff highest stays below backoff", backoff: time.Second, r: high, want: 999500 * time.Microsecond},
		{name: "backoff at the cap never exceeds it", backoff: exportBackoffMax, r: high, want: exportBackoffMax - 15*time.Millisecond},
		{name: "shorter delay uses backoff", backoff: 2 * time.Second, delay: time.Second, r: mid, want: 1500 * time.Millisecond},
		// The backend's delay is a floor: jitter on the backoff must not fall
		// below it, and jitter on the delay only ever adds to it.
		{name: "delay just below backoff is still a floor", backoff: 2 * time.Second, delay: 1900 * time.Millisecond, r: low, want: 1900 * time.Millisecond},
		{name: "longer delay is never shortened", backoff: time.Second, delay: 10 * time.Second, r: low, want: 10 * time.Second},
		{name: "longer delay gets up to +20%", backoff: time.Second, delay: 10 * time.Second, r: mid, want: 11 * time.Second},
		// Cap first, then jitter: with r=mid, jitter-then-cap would give 5m.
		{name: "delay is capped before jitter", backoff: time.Second, delay: time.Hour, r: mid, want: maxRetryDelay * 11 / 10},
		{name: "capped delay without jitter", backoff: time.Second, delay: time.Hour, r: low, want: maxRetryDelay},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := retrySleep(tt.backoff, tt.delay, tt.r)
			// float64 -> Duration truncates, so allow 1 µs.
			if diff := got - tt.want; diff < -time.Microsecond || diff > time.Microsecond {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// TestJitterSpreadsSleeps checks that the real random source keeps the
// backoff within [backoff/2, backoff) and does not produce the same value
// every time, so a fleet of pods does not retry in lockstep.
func TestJitterSpreadsSleeps(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 100 {
		d := jitteredRetrySleep(10*time.Second, 0)
		if d < 5*time.Second || d >= 10*time.Second {
			t.Fatalf("sleep %v outside [5s, 10s)", d)
		}
		seen[d] = true
	}
	if len(seen) < 50 {
		t.Fatalf("only %d distinct sleeps in 100 draws, want spread", len(seen))
	}
}

// TestConsumerSendsNoEmptyRequest verifies that draining the queue to empty
// does not send an empty request: the consumer reads one more (empty) batch
// to see that the queue is empty.
func TestConsumerSendsNoEmptyRequest(t *testing.T) {
	exp := &contentExporter{}
	q := newTestQueue(t, exp)
	putEntries(t, q, bodyPayloads(t, "only")...)

	waitEmpty(t, q, 5*time.Second)
	time.Sleep(100 * time.Millisecond) // let the consumer read the empty queue
	if n := len(exp.callTimes()); n != 1 {
		t.Fatalf("got %d Export calls, want 1 (no empty request)", n)
	}
}

// TestConsumerDropsTruncatedEntryFollowedByGoodOne covers the case where a
// merged decode would not catch corruption: a truncated entry whose last
// field runs past its end can borrow bytes from the next entry, so the
// concatenation may still decode. Each entry is therefore decoded on its own:
// the truncated one is dropped and the next one is delivered intact.
func TestConsumerDropsTruncatedEntryFollowedByGoodOne(t *testing.T) {
	p := bodyPayloads(t, "g1", "truncated entry with a longer body", "g2")
	u := &plog.ProtoUnmarshaler{}
	// Cut the middle entry so that it fails alone but its concatenation with
	// the next entry still decodes: the case a merged decode would miss.
	var truncated []byte
	for cut := 1; cut < len(p[1]); cut++ {
		tr := p[1][:len(p[1])-cut]
		if _, err := u.UnmarshalLogs(tr); err == nil {
			continue
		}
		if _, err := u.UnmarshalLogs(append(slices.Clone(tr), p[2]...)); err == nil {
			truncated = tr
			break
		}
	}
	if truncated == nil {
		t.Fatal("test setup: no truncation that decodes only when merged")
	}

	exp := &contentExporter{}
	q := newTestQueue(t, exp)
	putEntries(t, q, p[0], truncated, p[2])

	waitEmpty(t, q, 5*time.Second)
	if got, want := exp.delivered(), []string{"g1", "g2"}; !slices.Equal(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}
