package logger

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"gotest.tools/v3/assert"
	is "gotest.tools/v3/assert/cmp"
)

type mockLogger struct{ c chan *Message }

func (l *mockLogger) Log(msg *Message) error {
	l.c <- msg
	return nil
}

func (l *mockLogger) Name() string {
	return "mock"
}

func (l *mockLogger) Close() error {
	return nil
}

func TestRingLogger(t *testing.T) {
	mockLog := &mockLogger{make(chan *Message)} // no buffer on this channel
	ring := newRingLogger(mockLog, Info{}, 1)
	defer ring.Close()

	// this should never block
	ring.Log(&Message{Line: []byte("1")})
	ring.Log(&Message{Line: []byte("2")})
	ring.Log(&Message{Line: []byte("3")})

	select {
	case msg := <-mockLog.c:
		if string(msg.Line) != "1" {
			t.Fatalf("got unexpected msg: %q", string(msg.Line))
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("timeout reading log message")
	}

	select {
	case msg := <-mockLog.c:
		t.Fatalf("expected no more messages in the queue, got: %q", string(msg.Line))
	default:
	}
}

func TestRingCap(t *testing.T) {
	r := newRing(5)
	for i := range 10 {
		// queue messages with "0" to "10"
		// the "5" to "10" messages should be dropped since we only allow 5 bytes in the buffer
		if err := r.Enqueue(&Message{Line: []byte(strconv.Itoa(i))}); err != nil {
			t.Fatal(err)
		}
	}

	// should have messages in the queue for "0" to "4"
	for i := range 5 {
		m, err := r.Dequeue()
		if err != nil {
			t.Fatal(err)
		}
		if string(m.Line) != strconv.Itoa(i) {
			t.Fatalf("got unexpected message for iter %d: %s", i, string(m.Line))
		}
	}

	// queue a message that's bigger than the buffer cap
	if err := r.Enqueue(&Message{Line: []byte("hello world")}); err != nil {
		t.Fatal(err)
	}

	// queue another message that's bigger than the buffer cap
	if err := r.Enqueue(&Message{Line: []byte("eat a banana")}); err != nil {
		t.Fatal(err)
	}

	m, err := r.Dequeue()
	if err != nil {
		t.Fatal(err)
	}
	if string(m.Line) != "hello world" {
		t.Fatalf("got unexpected message: %s", string(m.Line))
	}
	if r.count != 0 {
		t.Fatalf("expected queue to be empty, got: %d", r.count)
	}
}

func TestRingClose(t *testing.T) {
	r := newRing(1)
	if err := r.Enqueue(&Message{Line: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
	r.Close()
	if err := r.Enqueue(&Message{}); !errors.Is(err, errClosed) {
		t.Fatalf("expected errClosed, got: %v", err)
	}
	if r.count != 1 {
		t.Fatalf("expected 1 queued message, got: %d", r.count)
	}
	if m, err := r.Dequeue(); err == nil || m != nil {
		t.Fatal("expected err on Dequeue after close")
	}

	ls := r.Drain()
	if len(ls) != 1 {
		t.Fatalf("expected one message: %v", ls)
	}
	if string(ls[0].Line) != "hello" {
		t.Fatalf("got unexpected message: %s", string(ls[0].Line))
	}
}

func TestRingDrain(t *testing.T) {
	r := newRing(5)
	for i := range 5 {
		if err := r.Enqueue(&Message{Line: []byte(strconv.Itoa(i))}); err != nil {
			t.Fatal(err)
		}
	}

	ls := r.Drain()
	if len(ls) != 5 {
		t.Fatal("got unexpected length after drain")
	}

	for i := range 5 {
		if string(ls[i].Line) != strconv.Itoa(i) {
			t.Fatalf("got unexpected message at position %d: %s", i, string(ls[i].Line))
		}
	}
	if r.sizeBytes != 0 {
		t.Fatalf("expected buffer size to be 0 after drain, got: %d", r.sizeBytes)
	}

	ls = r.Drain()
	if len(ls) != 0 {
		t.Fatalf("expected 0 messages on 2nd drain: %v", ls)
	}
}

func assertQueuePointersCleared(t *testing.T, r *messageRing) {
	t.Helper()
	for i, slot := range r.queue {
		if slot != nil {
			t.Fatalf("expected slot %d to be cleared, got %p", i, slot)
		}
	}
}

func TestRingWraparoundAndReuse(t *testing.T) {
	r := newRing(defaultRingMaxSize)
	initialCap := len(r.queue)
	const prefill = 500
	const cycles = 4000

	for i := range prefill {
		assert.NilError(t, r.Enqueue(&Message{Line: []byte(strconv.Itoa(i))}))
	}

	for i := range cycles {
		next := prefill + i
		assert.NilError(t, r.Enqueue(&Message{Line: []byte(strconv.Itoa(next))}))
		prevHead := r.head
		msg, err := r.Dequeue()
		assert.NilError(t, err)
		assert.Check(t, is.Equal(string(msg.Line), strconv.Itoa(i)))
		// Popped slot must be cleared immediately so the ring does not retain dequeued messages.
		assert.Check(t, r.queue[prevHead] == nil)
	}

	// Steady-state alternating traffic must reuse the existing backing slice without growing.
	assert.Check(t, is.Equal(len(r.queue), initialCap))
	assert.Check(t, is.Equal(r.count, prefill))

	// Drain remaining messages in FIFO order.
	for i := range prefill {
		msg, err := r.Dequeue()
		assert.NilError(t, err)
		assert.Check(t, is.Equal(string(msg.Line), strconv.Itoa(cycles+i)))
	}
	assert.Check(t, is.Equal(r.count, 0))
	assert.Check(t, is.Equal(r.head, 0))
	assert.Check(t, is.Equal(r.sizeBytes, int64(0)))
	assertQueuePointersCleared(t, r)
}

func TestRingSteadyStateZeroAllocs(t *testing.T) {
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	for _, depth := range []int{0, 64} {
		t.Run("depth="+strconv.Itoa(depth), func(t *testing.T) {
			r := newRing(defaultRingMaxSize)
			for range depth {
				assert.NilError(t, r.Enqueue(msg))
			}
			// Warm past initial capacity to prove steady-state reuse.
			for range 2048 {
				assert.NilError(t, r.Enqueue(msg))
				_, err := r.Dequeue()
				assert.NilError(t, err)
			}

			allocs := testing.AllocsPerRun(1000, func() {
				if err := r.Enqueue(msg); err != nil {
					t.Fatal(err)
				}
				if _, err := r.Dequeue(); err != nil {
					t.Fatal(err)
				}
			})
			assert.Check(t, is.Equal(allocs, float64(0)))
		})
	}
}

func TestRingGrowWrappedAndUnwrapped(t *testing.T) {
	t.Run("wrapped growth", func(t *testing.T) {
		r := newRing(5000)
		initialCap := len(r.queue)
		assert.Assert(t, initialCap > 10)

		// Advance head into the middle of the backing slice.
		const advance = 400
		for i := range advance + 200 {
			assert.NilError(t, r.Enqueue(&Message{Source: strconv.Itoa(i), Line: []byte("a")}))
		}
		for i := range advance {
			m, err := r.Dequeue()
			assert.NilError(t, err)
			assert.Check(t, is.Equal(m.Source, strconv.Itoa(i)))
		}
		assert.Check(t, is.Equal(r.head, advance))

		// Enqueue enough messages to wrap around and exceed initialCap, triggering grow().
		const extra = 1200
		for i := range extra {
			id := advance + 200 + i
			assert.NilError(t, r.Enqueue(&Message{Source: strconv.Itoa(id), Line: []byte("a")}))
		}
		assert.Check(t, len(r.queue) >= 200+extra)
		assert.Check(t, is.Equal(r.count, 200+extra))
		assert.Check(t, is.Equal(r.sizeBytes, int64(200+extra)))

		// Verify exact FIFO order across the grown slice.
		for i := range 200 + extra {
			m, err := r.Dequeue()
			assert.NilError(t, err)
			assert.Check(t, is.Equal(m.Source, strconv.Itoa(advance+i)))
		}
		assert.Check(t, is.Equal(r.count, 0))
		assert.Check(t, is.Equal(r.sizeBytes, int64(0)))
		assertQueuePointersCleared(t, r)
	})

	t.Run("zero-byte messages with maxBytes=0 and 1", func(t *testing.T) {
		for _, maxBytes := range []int64{0, 1} {
			r := newRing(maxBytes)
			assert.Check(t, is.Equal(len(r.queue), 1))

			// Empty lines have 0 bytes, so multiple can be queued and must grow the ring.
			for i := range 10 {
				assert.NilError(t, r.Enqueue(&Message{Source: strconv.Itoa(i)}))
			}
			assert.Check(t, is.Equal(r.count, 10))
			assert.Check(t, is.Equal(r.sizeBytes, int64(0)))

			for i := range 10 {
				m, err := r.Dequeue()
				assert.NilError(t, err)
				assert.Check(t, is.Equal(m.Source, strconv.Itoa(i)))
			}
			assertQueuePointersCleared(t, r)
		}
	})
}

func TestRingDrainWrappedAndClearsPointers(t *testing.T) {
	r := newRing(5000)
	initialCap := len(r.queue)

	// Move head near the end of the backing slice so subsequent enqueues wrap around.
	advance := initialCap - 3
	for i := range advance + 2 {
		assert.NilError(t, r.Enqueue(&Message{Source: strconv.Itoa(i), Line: []byte("x")}))
	}
	for i := range advance {
		m, err := r.Dequeue()
		assert.NilError(t, err)
		assert.Check(t, is.Equal(m.Source, strconv.Itoa(i)))
	}
	assert.Check(t, is.Equal(r.head, advance))

	// Enqueue 5 more: 1 goes to end of slice, 4 wrap to indices 0..3.
	for i := range 5 {
		id := advance + 2 + i
		assert.NilError(t, r.Enqueue(&Message{Source: strconv.Itoa(id), Line: []byte("x")}))
	}
	assert.Check(t, r.head+r.count > len(r.queue))

	drained := r.Drain()
	assert.Assert(t, is.Len(drained, 7))
	for i, m := range drained {
		assert.Check(t, is.Equal(m.Source, strconv.Itoa(advance+i)))
	}
	assert.Check(t, is.Equal(r.count, 0))
	assert.Check(t, is.Equal(r.head, 0))
	assert.Check(t, is.Equal(r.sizeBytes, int64(0)))
	assertQueuePointersCleared(t, r)

	// Ring remains usable after Drain when not closed.
	assert.NilError(t, r.Enqueue(&Message{Line: []byte("after-drain")}))
	m, err := r.Dequeue()
	assert.NilError(t, err)
	assert.Check(t, is.Equal(string(m.Line), "after-drain"))
	assertQueuePointersCleared(t, r)
}

func TestRingOversizedAndByteCapBoundaries(t *testing.T) {
	r := newRing(5)

	// Oversized message accepted when empty.
	assert.NilError(t, r.Enqueue(&Message{Line: []byte("0123456789")}))
	assert.Check(t, is.Equal(r.count, 1))
	assert.Check(t, is.Equal(r.sizeBytes, int64(10)))

	// Even a 0-byte message is dropped while an oversized message occupies the buffer.
	assert.NilError(t, r.Enqueue(&Message{Line: nil}))
	assert.Check(t, is.Equal(r.count, 1))

	m, err := r.Dequeue()
	assert.NilError(t, err)
	assert.Check(t, is.Equal(string(m.Line), "0123456789"))
	assert.Check(t, is.Equal(r.sizeBytes, int64(0)))

	// Exact byte cap boundary: 2 + 3 == 5 accepted, +1 byte dropped, +0 byte accepted.
	assert.NilError(t, r.Enqueue(&Message{Line: []byte("ab")}))
	assert.NilError(t, r.Enqueue(&Message{Line: []byte("cde")}))
	assert.NilError(t, r.Enqueue(&Message{Line: []byte("f")})) // dropped (6 > 5)
	assert.NilError(t, r.Enqueue(&Message{Line: []byte("")}))  // accepted (5 <= 5)

	ls := r.Drain()
	assert.Assert(t, is.Len(ls, 3))
	assert.Check(t, is.Equal(string(ls[0].Line), "ab"))
	assert.Check(t, is.Equal(string(ls[1].Line), "cde"))
	assert.Check(t, is.Equal(string(ls[2].Line), ""))
	assertQueuePointersCleared(t, r)
}

func TestRingCloseWakesMultipleWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRing(defaultRingMaxSize)
		for range 4 {
			go func() {
				m, err := r.Dequeue()
				assert.Check(t, m == nil)
				assert.Check(t, errors.Is(err, errClosed))
			}()
		}
		synctest.Wait()
		r.Close()
		r.Close()
	})
}

func TestRingConcurrentProducerConsumer(t *testing.T) {
	r := newRing(4096)
	const (
		producers   = 4
		perProducer = 2000
	)

	lastSeen := make([]int, producers)
	for i := range lastSeen {
		lastSeen[i] = -1
	}
	var consumed int
	var consumerWG sync.WaitGroup
	consumerWG.Go(func() {
		for {
			m, err := r.Dequeue()
			if errors.Is(err, errClosed) {
				break
			}
			if err != nil {
				t.Errorf("unexpected dequeue error: %v", err)
				return
			}
			pid, err := strconv.Atoi(m.Source)
			if err != nil {
				t.Errorf("invalid producer id %q: %v", m.Source, err)
				return
			}
			seq, err := strconv.Atoi(string(m.Line))
			if err != nil {
				t.Errorf("invalid sequence %q: %v", string(m.Line), err)
				return
			}
			// Messages from a given producer must remain strictly ordered despite drops.
			if seq <= lastSeen[pid] {
				t.Errorf("out-of-order message for producer %d: %d <= %d", pid, seq, lastSeen[pid])
				return
			}
			lastSeen[pid] = seq
			consumed++
		}
	})

	var producerWG sync.WaitGroup
	for pid := range producers {
		producerWG.Go(func() {
			src := strconv.Itoa(pid)
			for seq := range perProducer {
				if err := r.Enqueue(&Message{Source: src, Line: []byte(strconv.Itoa(seq))}); err != nil {
					t.Errorf("unexpected enqueue error: %v", err)
					return
				}
			}
		})
	}

	producerWG.Wait()
	r.Close()
	consumerWG.Wait()

	drained := r.Drain()
	for _, m := range drained {
		pid, err := strconv.Atoi(m.Source)
		assert.NilError(t, err)
		seq, err := strconv.Atoi(string(m.Line))
		assert.NilError(t, err)
		assert.Assert(t, seq > lastSeen[pid], "out-of-order drained message for producer %d: %d <= %d", pid, seq, lastSeen[pid])
		lastSeen[pid] = seq
	}
	assert.Check(t, consumed+len(drained) > 0)
	assert.Check(t, is.Equal(r.count, 0))
	assert.Check(t, is.Equal(r.sizeBytes, int64(0)))
	assertQueuePointersCleared(t, r)
}

type nopLogger struct{}

func (nopLogger) Name() string       { return "nopLogger" }
func (nopLogger) Close() error       { return nil }
func (nopLogger) Log(*Message) error { return nil }

func BenchmarkMessageRingAlternating(b *testing.B) {
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	for _, depth := range []int{0, 64} {
		b.Run("depth="+strconv.Itoa(depth), func(b *testing.B) {
			r := newRing(defaultRingMaxSize)
			for range depth {
				if err := r.Enqueue(msg); err != nil {
					b.Fatal(err)
				}
			}
			// Warm past the initial backing slice capacity so b.Loop measures steady state.
			for range 1024 {
				if err := r.Enqueue(msg); err != nil {
					b.Fatal(err)
				}
				if _, err := r.Dequeue(); err != nil {
					b.Fatal(err)
				}
			}
			b.SetBytes(int64(len(msg.Line)))
			b.ReportAllocs()

			for b.Loop() {
				if err := r.Enqueue(msg); err != nil {
					b.Fatal(err)
				}
				if _, err := r.Dequeue(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkRingLoggerThroughputNoReceiver(b *testing.B) {
	mockLog := &mockLogger{make(chan *Message)}
	defer mockLog.Close()
	l := NewRingLogger(mockLog, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRingLoggerThroughputWithReceiverDelay0(b *testing.B) {
	l := NewRingLogger(nopLogger{}, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func consumeWithDelay(delay time.Duration, c <-chan *Message) (cancel func()) {
	started := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		close(started)
		ticker := time.NewTicker(delay)
		for range ticker.C {
			select {
			case <-ctx.Done():
				ticker.Stop()
				return
			case <-c:
			}
		}
	}()
	<-started
	return cancel
}

func BenchmarkRingLoggerThroughputConsumeDelay1(b *testing.B) {
	mockLog := &mockLogger{make(chan *Message)}
	defer mockLog.Close()
	l := NewRingLogger(mockLog, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	cancel := consumeWithDelay(1*time.Millisecond, mockLog.c)
	defer cancel()

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRingLoggerThroughputConsumeDelay10(b *testing.B) {
	mockLog := &mockLogger{make(chan *Message)}
	defer mockLog.Close()
	l := NewRingLogger(mockLog, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	cancel := consumeWithDelay(10*time.Millisecond, mockLog.c)
	defer cancel()

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRingLoggerThroughputConsumeDelay50(b *testing.B) {
	mockLog := &mockLogger{make(chan *Message)}
	defer mockLog.Close()
	l := NewRingLogger(mockLog, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	cancel := consumeWithDelay(50*time.Millisecond, mockLog.c)
	defer cancel()

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRingLoggerThroughputConsumeDelay100(b *testing.B) {
	mockLog := &mockLogger{make(chan *Message)}
	defer mockLog.Close()
	l := NewRingLogger(mockLog, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	cancel := consumeWithDelay(100*time.Millisecond, mockLog.c)
	defer cancel()

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRingLoggerThroughputConsumeDelay300(b *testing.B) {
	mockLog := &mockLogger{make(chan *Message)}
	defer mockLog.Close()
	l := NewRingLogger(mockLog, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	cancel := consumeWithDelay(300*time.Millisecond, mockLog.c)
	defer cancel()

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRingLoggerThroughputConsumeDelay500(b *testing.B) {
	mockLog := &mockLogger{make(chan *Message)}
	defer mockLog.Close()
	l := NewRingLogger(mockLog, Info{}, -1)
	msg := &Message{Line: []byte("hello humans and everyone else!")}
	b.SetBytes(int64(len(msg.Line)))

	cancel := consumeWithDelay(500*time.Millisecond, mockLog.c)
	defer cancel()

	for b.Loop() {
		if err := l.Log(msg); err != nil {
			b.Fatal(err)
		}
	}
}
