package pipe

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSmallUploadThenDownload(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 1 << 20,
		MaxActive: 4,
		MaxMemory: 4 << 20,
		WaitTTL:   5 * time.Second,
		IDLength:  4,
	})
	defer s.Close()

	payload := []byte("hello pipebin world\n")
	p, err := s.Create("", "", int64(len(payload)))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if len(p.Token()) != 32 {
		t.Fatalf("Token length = %d, want 32", len(p.Token()))
	}

	n, err := p.Upload(context.Background(), bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if n != int64(len(payload)) {
		t.Fatalf("Upload n = %d, want %d", n, len(payload))
	}

	gotPipe, err := s.Lookup("", p.ID())
	if err != nil || gotPipe != p {
		t.Fatalf("Lookup: got (%v, %v), want (%v, nil)", gotPipe, err, p)
	}

	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	meta, err := r.Meta(context.Background())
	if err != nil {
		t.Fatalf("Meta: %v", err)
	}
	if meta.Name != p.ID()+".txt" {
		t.Fatalf("Meta.Name = %q, want %q", meta.Name, p.ID()+".txt")
	}
	if meta.Total != int64(len(payload)) {
		t.Fatalf("Meta.Total = %d, want %d", meta.Total, len(payload))
	}

	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %q, want %q", got, payload)
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := p.Err(); err != nil {
		t.Fatalf("Pipe.Err() = %v, want nil", err)
	}

	select {
	case <-p.Done():
	default:
		t.Fatal("Done() not closed after completed transfer and Close")
	}

	if _, err := s.Lookup("", p.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup after transfer = %v, want ErrNotFound", err)
	}
	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats = (%d, %d), want (0, 0)", active, reserved)
	}
}

func TestLargeConcurrentStreaming(t *testing.T) {
	const maxBuf = 128 << 10
	const totalSize = 5*maxBuf + 1337 // > 5x MaxBuffer, unaligned tail

	s := NewStore(Config{
		MaxBuffer: maxBuf,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		WaitTTL:   5 * time.Second,
		IDLength:  4,
	})
	defer s.Close()

	data := make([]byte, totalSize)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}

	p, err := s.Create("", "blob.bin", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	var uploadN int64
	var uploadErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		uploadN, uploadErr = p.Upload(context.Background(), bytes.NewReader(data), -1)
	}()

	var out bytes.Buffer
	buf := make([]byte, 17*1024) // odd read size to exercise chunk boundaries
	for {
		n, err := r.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
	}

	wg.Wait()
	if uploadErr != nil {
		t.Fatalf("Upload: %v", uploadErr)
	}
	if uploadN != totalSize {
		t.Fatalf("Upload n = %d, want %d", uploadN, totalSize)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("downloaded bytes differ (got len %d, want %d)", out.Len(), len(data))
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats = (%d, %d), want (0, 0)", active, reserved)
	}
}

type countingReader struct {
	data []byte
	pos  atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	pos := int(c.pos.Load())
	if pos >= len(c.data) {
		return 0, io.EOF
	}
	n := copy(p, c.data[pos:])
	c.pos.Add(int64(n))
	return n, nil
}

func TestBackpressure(t *testing.T) {
	const capSize = 128 << 10
	const totalSize = capSize * 3

	s := NewStore(Config{
		MaxBuffer: capSize,
		MaxActive: 2,
		MaxMemory: 1 << 20,
		WaitTTL:   5 * time.Second,
		IDLength:  4,
	})
	defer s.Close()

	src := &countingReader{data: bytes.Repeat([]byte("a"), totalSize)}
	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	uploadDone := make(chan error, 1)
	go func() {
		_, err := p.Upload(context.Background(), src, -1)
		uploadDone <- err
	}()

	// Wait for the uploader to fill the buffer up to cap plus the one-byte
	// EOF probe.
	deadline := time.Now().Add(2 * time.Second)
	for src.pos.Load() < capSize+1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := src.pos.Load(); got != capSize+1 {
		t.Fatalf("bytes read before backpressure = %d, want %d", got, capSize+1)
	}

	// Confirm the uploader remains blocked at cap while no reader drains.
	time.Sleep(30 * time.Millisecond)
	if got := src.pos.Load(); got != capSize+1 {
		t.Fatalf("bytes read exceeded cap while blocked: got %d, want %d", got, capSize)
	}
	select {
	case err := <-uploadDone:
		t.Fatalf("Upload returned early while buffer full: %v", err)
	default:
	}

	// Claim and drain: upload must resume and complete.
	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := <-uploadDone; err != nil {
		t.Fatalf("Upload after drain: %v", err)
	}
	if len(got) != totalSize {
		t.Fatalf("got %d bytes, want %d", len(got), totalSize)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestTTLExpiryKillsBlockedUpload(t *testing.T) {
	const capSize = 64 << 10
	s := NewStore(Config{
		MaxBuffer: capSize,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		WaitTTL:   60 * time.Millisecond,
		IDLength:  4,
	})
	defer s.Close()

	src := bytes.NewReader(make([]byte, capSize*3))
	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, err = p.Upload(context.Background(), src, -1)
	if !errors.Is(err, ErrExpired) {
		t.Fatalf("Upload err = %v, want ErrExpired", err)
	}
	if !errors.Is(p.Err(), ErrExpired) {
		t.Fatalf("Pipe.Err() = %v, want ErrExpired", p.Err())
	}
	if _, err := s.Lookup("", p.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup after expiry = %v, want ErrNotFound", err)
	}
	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats = (%d, %d), want (0, 0)", active, reserved)
	}
}

func TestTTLExpiryAfterCompletedUpload(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 1 << 20,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		WaitTTL:   60 * time.Millisecond,
		IDLength:  4,
	})
	defer s.Close()

	p, err := s.Create("", "", 5)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := p.Upload(context.Background(), strings.NewReader("hello"), 5); err != nil {
		t.Fatalf("Upload: %v", err)
	}

	select {
	case <-p.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("pipe did not expire within timeout")
	}

	if !errors.Is(p.Err(), ErrExpired) {
		t.Fatalf("Pipe.Err() = %v, want ErrExpired", p.Err())
	}
	if _, err := s.Lookup("", p.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup after expiry = %v, want ErrNotFound", err)
	}
	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats = (%d, %d), want (0, 0)", active, reserved)
	}
	if _, err := p.Claim(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Claim after expiry = %v, want ErrNotFound", err)
	}
}

// A claim alone must not stop the WaitTTL: a reservation that is never
// uploaded to would otherwise hold its slot while the downloader waits.
func TestClaimWithoutUploadStillExpires(t *testing.T) {
	s := NewStore(Config{MaxBuffer: 1 << 20, MaxActive: 4, MaxMemory: 4 << 20, WaitTTL: 40 * time.Millisecond, IDLength: 4})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := r.Meta(ctx); !errors.Is(err, ErrExpired) {
		t.Fatalf("Meta on claimed, never-uploaded pipe: %v, want ErrExpired", err)
	}
	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats after expiry = %d, %d; want 0, 0", active, reserved)
	}
}

func TestClaimAndUploadStopTTL(t *testing.T) {
	s := NewStore(Config{MaxBuffer: 1 << 20, MaxActive: 4, MaxMemory: 4 << 20, WaitTTL: 40 * time.Millisecond, IDLength: 4})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	pr, pw := io.Pipe()
	go p.Upload(context.Background(), pr, -1)
	pw.Write([]byte("early "))

	time.Sleep(100 * time.Millisecond)
	if err := p.Err(); err != nil {
		t.Fatalf("running transfer expired: %v", err)
	}
	pw.Write([]byte("late data"))
	pw.Close()
	got, err := io.ReadAll(r)
	if err != nil || string(got) != "early late data" {
		t.Fatalf("ReadAll = %q, %v", got, err)
	}
	r.Close()
}

func TestIdleTimeoutKillsStalledTransfer(t *testing.T) {
	s := NewStore(Config{MaxBuffer: 1 << 20, MaxActive: 4, MaxMemory: 4 << 20, WaitTTL: time.Minute, IdleTimeout: 80 * time.Millisecond, IDLength: 4})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	pr, pw := io.Pipe()
	defer pw.Close()
	upErr := make(chan error, 1)
	go func() {
		_, err := p.Upload(context.Background(), pr, -1)
		upErr <- err
	}()

	// Data moving more often than the idle timeout keeps the transfer alive.
	buf := make([]byte, 64)
	for range 5 {
		pw.Write([]byte("tick"))
		if _, err := r.Read(buf); err != nil {
			t.Fatalf("Read while active: %v", err)
		}
		time.Sleep(40 * time.Millisecond)
	}
	if err := p.Err(); err != nil {
		t.Fatalf("active transfer killed: %v", err)
	}

	// No data at all: the pipe is killed and released.
	select {
	case <-p.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("stalled transfer not killed")
	}
	if !errors.Is(p.Err(), ErrIdle) {
		t.Fatalf("Err = %v, want ErrIdle", p.Err())
	}
	if _, err := r.Read(buf); !errors.Is(err, ErrIdle) {
		t.Fatalf("Read after idle kill: %v, want ErrIdle", err)
	}
	pw.Write([]byte("x")) // unblocks the uploader's pending Read
	if err := <-upErr; !errors.Is(err, ErrIdle) {
		t.Fatalf("Upload after idle kill: %v, want ErrIdle", err)
	}
	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats after idle kill = %d, %d; want 0, 0", active, reserved)
	}
}

func TestSecondClaimReturnsErrBusy(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 1 << 20,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		IDLength:  4,
	})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	r, err := p.Claim()
	if err != nil {
		t.Fatalf("first Claim: %v", err)
	}
	if _, err := p.Claim(); !errors.Is(err, ErrBusy) {
		t.Fatalf("second Claim = %v, want ErrBusy", err)
	}
	_ = r.Close()
}

func TestReaderCloseMidStreamKillsUploader(t *testing.T) {
	const capSize = 64 << 10
	s := NewStore(Config{
		MaxBuffer: capSize,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		IDLength:  4,
	})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	uploadErrCh := make(chan error, 1)
	go func() {
		_, err := p.Upload(context.Background(), bytes.NewReader(make([]byte, capSize*4)), -1)
		uploadErrCh <- err
	}()

	buf := make([]byte, 1024)
	n, err := r.Read(buf)
	if err != nil || n == 0 {
		t.Fatalf("initial Read = (%d, %v)", n, err)
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case err := <-uploadErrCh:
		if !errors.Is(err, ErrKilled) {
			t.Fatalf("Upload err after reader Close = %v, want ErrKilled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Upload did not unblock after reader Close")
	}

	if !errors.Is(p.Err(), ErrKilled) {
		t.Fatalf("Pipe.Err() = %v, want ErrKilled", p.Err())
	}
	if _, err := s.Lookup("", p.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup after close = %v, want ErrNotFound", err)
	}
}

func TestReaderCloseUnblocksConcurrentMetaAndRead(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		IDLength:  4,
	})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	metaDone := make(chan error, 1)
	go func() {
		_, err := r.Meta(context.Background())
		metaDone <- err
	}()

	readDone := make(chan error, 1)
	go func() {
		var buf [16]byte
		_, err := r.Read(buf[:])
		readDone <- err
	}()

	time.Sleep(20 * time.Millisecond)
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	for name, ch := range map[string]chan error{"Meta": metaDone, "Read": readDone} {
		select {
		case err := <-ch:
			if !errors.Is(err, ErrKilled) {
				t.Fatalf("%s returned %v, want ErrKilled", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not unblock on Close", name)
		}
	}
}

func TestMaxActiveAndMaxMemoryAndRelease(t *testing.T) {
	t.Run("MaxActive", func(t *testing.T) {
		s := NewStore(Config{
			MaxBuffer: MinBuffer,
			MaxActive: 2,
			MaxMemory: 10 * MinBuffer,
			IDLength:  4,
		})
		defer s.Close()

		p1, err := s.Create("", "", MinBuffer)
		if err != nil {
			t.Fatalf("Create 1: %v", err)
		}
		p2, err := s.Create("", "", MinBuffer)
		if err != nil {
			t.Fatalf("Create 2: %v", err)
		}
		if _, err := s.Create("", "", MinBuffer); !errors.Is(err, ErrTooManyActive) {
			t.Fatalf("Create 3 = %v, want ErrTooManyActive", err)
		}

		p1.Kill(ErrKilled)
		if active, reserved := s.Stats(); active != 1 || reserved != MinBuffer {
			t.Fatalf("Stats after Kill = (%d, %d), want (1, %d)", active, reserved, MinBuffer)
		}

		p3, err := s.Create("", "", MinBuffer)
		if err != nil {
			t.Fatalf("Create after release: %v", err)
		}
		p2.Kill(ErrKilled)
		p3.Kill(ErrKilled)
		if active, reserved := s.Stats(); active != 0 || reserved != 0 {
			t.Fatalf("Stats after all killed = (%d, %d), want (0, 0)", active, reserved)
		}
	})

	t.Run("MaxMemory", func(t *testing.T) {
		s := NewStore(Config{
			MaxBuffer: 2 * MinBuffer,
			MaxActive: 10,
			MaxMemory: 3 * MinBuffer,
			IDLength:  4,
		})
		defer s.Close()

		// declared == -1 reserves MaxBuffer (2 * MinBuffer).
		p1, err := s.Create("", "", -1)
		if err != nil {
			t.Fatalf("Create 1: %v", err)
		}
		if active, reserved := s.Stats(); active != 1 || reserved != 2*MinBuffer {
			t.Fatalf("Stats = (%d, %d), want (1, %d)", active, reserved, 2*MinBuffer)
		}

		// Another declared == -1 needs 2 * MinBuffer -> exceeds 3 * MinBuffer.
		if _, err := s.Create("", "", -1); !errors.Is(err, ErrNoMemory) {
			t.Fatalf("Create oversized mem = %v, want ErrNoMemory", err)
		}

		// Small declared size reserves MinBuffer -> fits exactly (3 * MinBuffer).
		p2, err := s.Create("", "", 10)
		if err != nil {
			t.Fatalf("Create small: %v", err)
		}
		if active, reserved := s.Stats(); active != 2 || reserved != 3*MinBuffer {
			t.Fatalf("Stats = (%d, %d), want (2, %d)", active, reserved, 3*MinBuffer)
		}

		if _, err := s.Create("", "", 10); !errors.Is(err, ErrNoMemory) {
			t.Fatalf("Create at full mem = %v, want ErrNoMemory", err)
		}

		p1.Kill(ErrKilled)
		if active, reserved := s.Stats(); active != 1 || reserved != MinBuffer {
			t.Fatalf("Stats after kill p1 = (%d, %d), want (1, %d)", active, reserved, MinBuffer)
		}
		p3, err := s.Create("", "", -1)
		if err != nil {
			t.Fatalf("Create after release: %v", err)
		}
		p2.Kill(ErrKilled)
		p3.Kill(ErrKilled)
	})
}

func TestMaxSizeEnforcement(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		MaxSize:   100,
		IDLength:  4,
	})
	defer s.Close()

	// Declared at Create.
	if _, err := s.Create("", "", 101); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Create(declared=101) = %v, want ErrTooLarge", err)
	}

	// Declared at Upload (e.g. reserved pipe with declared=-1).
	p1, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create p1: %v", err)
	}
	if _, err := p1.Upload(context.Background(), bytes.NewReader(make([]byte, 101)), 101); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Upload(size=101) = %v, want ErrTooLarge", err)
	}
	if _, err := s.Lookup("", p1.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup p1 after ErrTooLarge = %v, want ErrNotFound", err)
	}

	// Streamed past MaxSize with unknown size (-1).
	p2, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create p2: %v", err)
	}
	r2, err := p2.Claim()
	if err != nil {
		t.Fatalf("Claim p2: %v", err)
	}
	if _, err := p2.Upload(context.Background(), bytes.NewReader(make([]byte, 101)), -1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("streamed Upload(101 bytes) = %v, want ErrTooLarge", err)
	}
	if _, err := io.ReadAll(r2); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Reader after oversize upload = %v, want ErrTooLarge", err)
	}
	_ = r2.Close()

	// Exact MaxSize succeeds.
	p3, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create p3: %v", err)
	}
	n, err := p3.Upload(context.Background(), bytes.NewReader(make([]byte, 100)), -1)
	if err != nil || n != 100 {
		t.Fatalf("exact MaxSize Upload = (%d, %v), want (100, nil)", n, err)
	}
	p3.Kill(ErrKilled)
}

func TestNamespaceIsolation(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 10,
		MaxMemory: 10 << 20,
		IDLength:  4,
	})
	defer s.Close()

	pRoot, err := s.Create("", "root.txt", 10)
	if err != nil {
		t.Fatal(err)
	}
	pA, err := s.Create("alpha", "a1.txt", 10)
	if err != nil {
		t.Fatal(err)
	}
	pB, err := s.Create("beta", "b.txt", 10)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := s.Lookup("alpha", pRoot.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup root in alpha = %v, want ErrNotFound", err)
	}
	if _, err := s.Lookup("", pA.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup alpha in root = %v, want ErrNotFound", err)
	}
	if _, err := s.Lookup("alpha", pB.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup beta in alpha = %v, want ErrNotFound", err)
	}
	if got, err := s.Lookup("alpha", pA.ID()); err != nil || got != pA {
		t.Fatalf("Lookup alpha pA = (%v, %v)", got, err)
	}
}

func TestNamedPipes(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 10,
		MaxMemory: 10 << 20,
		IDLength:  4,
	})
	defer s.Close()

	p, err := s.CreateNamed("", "notes.txt", 5)
	if err != nil {
		t.Fatal(err)
	}
	if p.ID() != "notes.txt" || p.Random() || p.Info().Name != "notes.txt" {
		t.Fatalf("named pipe: id %q random %v name %q", p.ID(), p.Random(), p.Info().Name)
	}
	if got, err := s.Lookup("", "notes.txt"); err != nil || got != p {
		t.Fatalf("Lookup named = (%v, %v)", got, err)
	}

	// A taken path is refused, even when the store is full; the same name
	// elsewhere is not.
	if _, err := s.CreateNamed("", "notes.txt", 5); !errors.Is(err, ErrNameTaken) {
		t.Fatalf("second CreateNamed = %v, want ErrNameTaken", err)
	}
	full := NewStore(Config{MaxBuffer: 64 << 10, MaxActive: 1, MaxMemory: 1 << 20})
	defer full.Close()
	if _, err := full.CreateNamed("", "x", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := full.CreateNamed("", "x", 1); !errors.Is(err, ErrNameTaken) {
		t.Fatalf("CreateNamed on a held name in a full store = %v, want ErrNameTaken", err)
	}
	other, err := s.CreateNamed("pw", "notes.txt", 5)
	if err != nil {
		t.Fatalf("same name in a namespace: %v", err)
	}
	other.Kill(ErrKilled)

	// The name is free again once its pipe is gone.
	p.Kill(ErrKilled)
	again, err := s.CreateNamed("", "notes.txt", 5)
	if err != nil {
		t.Fatalf("CreateNamed after kill: %v", err)
	}
	again.Kill(ErrKilled)
	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats after kills = (%d, %d)", active, reserved)
	}
}

// Random IDs share the key space with chosen names: a random ID never lands
// on a live name, and names count toward ID length growth.
func TestRandomIDsAvoidNames(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 64,
		MaxMemory: 64 << 20,
		IDLength:  1,
	})
	// A Create stuck in its retry loop holds the store lock, so Close would
	// block; skip it then so the test fails with its own message.
	hung := false
	defer func() {
		if !hung {
			s.Close()
		}
	}()

	names := map[string]bool{}
	for _, c := range "abcdefghijklmnopq" {
		if _, err := s.CreateNamed("", string(c), 1); err != nil {
			t.Fatal(err)
		}
		names[string(c)] = true
	}
	p, err := s.Create("", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.ID()) != 1 || names[p.ID()] {
		t.Fatalf("random ID %q: want one character, not a live name", p.ID())
	}

	// With every one-character path held by a name, Create must move on to
	// longer IDs instead of retrying forever.
	for _, c := range "rstuvwxyz0123456789" {
		if _, err := s.CreateNamed("", string(c), 1); err != nil && !errors.Is(err, ErrNameTaken) {
			t.Fatal(err)
		}
	}
	done := make(chan *Pipe, 1)
	go func() {
		p, err := s.Create("", "", 1)
		if err != nil {
			t.Error(err)
		}
		done <- p
	}()
	select {
	case p := <-done:
		if p != nil && len(p.ID()) < 2 {
			t.Fatalf("random ID %q with all one-character paths held", p.ID())
		}
	case <-time.After(2 * time.Second):
		hung = true
		t.Fatal("Create did not return with all one-character paths held")
	}
}

func TestIDLengthGrowth(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 50,
		MaxMemory: 50 << 20,
		IDLength:  1,
	})
	defer s.Close()

	seen := make(map[string]struct{})
	pipes := make([]*Pipe, 0, 25)

	isValidID := func(id string) bool {
		for i := 0; i < len(id); i++ {
			c := id[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
				return false
			}
		}
		return true
	}

	// First 18 pipes occupy <= 50% of 36^1 slots, so length must be 1.
	for i := 0; i < 18; i++ {
		ns := ""
		if i%2 == 1 {
			ns = "other"
		}
		p, err := s.Create(ns, "", 10)
		if err != nil {
			t.Fatalf("Create %d: %v", i, err)
		}
		if len(p.ID()) != 1 {
			t.Fatalf("pipe %d ID %q has len %d, want 1", i, p.ID(), len(p.ID()))
		}
		if !isValidID(p.ID()) {
			t.Fatalf("invalid ID chars: %q", p.ID())
		}
		if _, dup := seen[pathKey(ns, p.ID())]; dup {
			t.Fatalf("duplicate ID %q in namespace %q", p.ID(), ns)
		}
		seen[pathKey(ns, p.ID())] = struct{}{}
		pipes = append(pipes, p)
	}

	// After 18 live pipes (>50% of 36 would be exceeded), next IDs must have length 2.
	for i := 0; i < 5; i++ {
		p, err := s.Create("", "", 10)
		if err != nil {
			t.Fatalf("Create len2 %d: %v", i, err)
		}
		if len(p.ID()) != 2 {
			t.Fatalf("pipe after 18 live ID %q has len %d, want 2", p.ID(), len(p.ID()))
		}
		if !isValidID(p.ID()) {
			t.Fatalf("invalid ID chars: %q", p.ID())
		}
		if _, dup := seen[p.ID()]; dup {
			t.Fatalf("duplicate ID %q", p.ID())
		}
		seen[p.ID()] = struct{}{}
		pipes = append(pipes, p)
	}

	// Removing one length-1 pipe brings occupancy below 50%, so length-1 is usable again.
	pipes[0].Kill(ErrKilled)
	pReused, err := s.Create("", "", 10)
	if err != nil {
		t.Fatalf("Create after free: %v", err)
	}
	if len(pReused.ID()) != 1 {
		t.Fatalf("ID after freeing len-1 slot = %q (len %d), want len 1", pReused.ID(), len(pReused.ID()))
	}
}

func TestSniffingAndNaming(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 10,
		MaxMemory: 10 << 20,
		IDLength:  4,
	})
	defer s.Close()

	t.Run("text sniff and Info.Name before/after", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Kill(ErrKilled)

		if got := p.Info().Name; got != p.ID() {
			t.Fatalf("Info.Name before sniff = %q, want %q", got, p.ID())
		}

		pr, pw := io.Pipe()
		go func() {
			// Write fewer than SniffLen bytes first: Info.Name must remain <id>.
			_, _ = pw.Write([]byte("hello "))
			time.Sleep(20 * time.Millisecond)
			_, _ = pw.Write([]byte("world"))
			_ = pw.Close()
		}()

		uploadDone := make(chan error, 1)
		go func() {
			_, err := p.Upload(context.Background(), pr, -1)
			uploadDone <- err
		}()

		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		meta, err := r.Meta(context.Background())
		if err != nil {
			t.Fatalf("Meta: %v", err)
		}
		if meta.Name != p.ID()+".txt" {
			t.Fatalf("Meta.Name = %q, want %q", meta.Name, p.ID()+".txt")
		}
		if !strings.HasPrefix(meta.ContentType, "text/plain") {
			t.Fatalf("Meta.ContentType = %q, want text/plain*", meta.ContentType)
		}
		if got := p.Info().Name; got != p.ID()+".txt" {
			t.Fatalf("Info.Name after sniff = %q, want %q", got, p.ID()+".txt")
		}
		if err := <-uploadDone; err != nil {
			t.Fatalf("Upload: %v", err)
		}
		_, _ = io.ReadAll(r)
		_ = r.Close()
	})

	t.Run("PNG header sniff", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}

		// Standard PNG signature + padding beyond SniffLen.
		pngData := append([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}, make([]byte, SniffLen)...)
		if _, err := p.Upload(context.Background(), bytes.NewReader(pngData), int64(len(pngData))); err != nil {
			t.Fatal(err)
		}

		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		meta, err := r.Meta(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if meta.Name != p.ID()+".png" {
			t.Fatalf("Meta.Name = %q, want %q", meta.Name, p.ID()+".png")
		}
		if meta.ContentType != "image/png" {
			t.Fatalf("Meta.ContentType = %q, want image/png", meta.ContentType)
		}
		_, _ = io.ReadAll(r)
		_ = r.Close()
	})

	t.Run("uploader name with known extension kept", func(t *testing.T) {
		p, err := s.Create("", "diagram.png", -1)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.Info().Name; got != "diagram.png" {
			t.Fatalf("Info.Name = %q, want diagram.png", got)
		}

		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		pr, pw := io.Pipe()
		defer pw.Close()
		go p.Upload(context.Background(), pr, -1)
		pw.Write([]byte("x"))
		// Extension resolves content type without waiting for SniffLen bytes.
		meta, err := r.Meta(context.Background())
		if err != nil {
			t.Fatalf("Meta: %v", err)
		}
		if meta.Name != "diagram.png" {
			t.Fatalf("Meta.Name = %q, want diagram.png", meta.Name)
		}
		if meta.ContentType != "image/png" {
			t.Fatalf("Meta.ContentType = %q, want image/png", meta.ContentType)
		}
		_ = r.Close()
	})

	t.Run("uploader name without known extension falls back to sniff", func(t *testing.T) {
		p, err := s.Create("", "Makefile", -1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Upload(context.Background(), strings.NewReader("all:\n\techo hi\n"), -1); err != nil {
			t.Fatal(err)
		}
		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		meta, err := r.Meta(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if meta.Name != "Makefile" {
			t.Fatalf("Meta.Name = %q, want Makefile", meta.Name)
		}
		if !strings.HasPrefix(meta.ContentType, "text/plain") {
			t.Fatalf("Meta.ContentType = %q, want text/plain*", meta.ContentType)
		}
		_, _ = io.ReadAll(r)
		_ = r.Close()
	})

	t.Run("binary falls back to .bin", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}
		bin := []byte{0x00, 0x01, 0x02, 0x03, 0xff, 0xfe, 0x00, 0x7f}
		if _, err := p.Upload(context.Background(), bytes.NewReader(bin), int64(len(bin))); err != nil {
			t.Fatal(err)
		}
		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		meta, err := r.Meta(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if meta.Name != p.ID()+".bin" {
			t.Fatalf("Meta.Name = %q, want %q", meta.Name, p.ID()+".bin")
		}
		if meta.ContentType != "application/octet-stream" {
			t.Fatalf("Meta.ContentType = %q, want application/octet-stream", meta.ContentType)
		}
		_, _ = io.ReadAll(r)
		_ = r.Close()
	})

	t.Run("Meta with empty upload", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}
		n, err := p.Upload(context.Background(), bytes.NewReader(nil), 0)
		if err != nil || n != 0 {
			t.Fatalf("Upload empty = (%d, %v), want (0, nil)", n, err)
		}

		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		meta, err := r.Meta(context.Background())
		if err != nil {
			t.Fatalf("Meta empty: %v", err)
		}
		if meta.Name != p.ID()+".txt" {
			t.Fatalf("Meta.Name = %q, want %q", meta.Name, p.ID()+".txt")
		}
		if !strings.HasPrefix(meta.ContentType, "text/plain") {
			t.Fatalf("Meta.ContentType = %q, want text/plain*", meta.ContentType)
		}
		if meta.Total != 0 {
			t.Fatalf("Meta.Total = %d, want 0", meta.Total)
		}

		got, err := io.ReadAll(r)
		if err != nil || len(got) != 0 {
			t.Fatalf("ReadAll empty = (%d bytes, %v)", len(got), err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if p.Err() != nil {
			t.Fatalf("Pipe.Err() = %v, want nil", p.Err())
		}
		if _, err := s.Lookup("", p.ID()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Lookup after empty transfer = %v, want ErrNotFound", err)
		}
	})
}

func TestUploadEdgeCases(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 8,
		MaxMemory: 1 << 20,
		IDLength:  4,
	})
	defer s.Close()

	t.Run("second Upload returns ErrAlreadyStarted without killing pipe", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Upload(context.Background(), strings.NewReader("first"), 5); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Upload(context.Background(), strings.NewReader("second"), 6); !errors.Is(err, ErrAlreadyStarted) {
			t.Fatalf("second Upload = %v, want ErrAlreadyStarted", err)
		}
		// Original upload must still be downloadable intact.
		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		if err != nil || string(got) != "first" {
			t.Fatalf("ReadAll = (%q, %v), want (\"first\", nil)", got, err)
		}
		_ = r.Close()
	})

	t.Run("Upload context cancellation while waiting on full buffer", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(30 * time.Millisecond)
			cancel()
		}()
		_, err = p.Upload(ctx, bytes.NewReader(make([]byte, 256<<10)), -1)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Upload err = %v, want context.Canceled", err)
		}
		if !errors.Is(p.Err(), context.Canceled) {
			t.Fatalf("Pipe.Err() = %v, want context.Canceled", p.Err())
		}
	})

	t.Run("Upload read error kills pipe and unblocks reader", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}
		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		boom := errors.New("connection reset")
		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write([]byte("partial"))
			_ = pw.CloseWithError(boom)
		}()

		_, uploadErr := p.Upload(context.Background(), pr, -1)
		if !errors.Is(uploadErr, boom) {
			t.Fatalf("Upload err = %v, want %v", uploadErr, boom)
		}
		if _, err := io.ReadAll(r); !errors.Is(err, boom) {
			t.Fatalf("Reader err = %v, want %v", err, boom)
		}
		_ = r.Close()
	})

	t.Run("Meta honors context cancellation without killing pipe", func(t *testing.T) {
		p, err := s.Create("", "", -1)
		if err != nil {
			t.Fatal(err)
		}
		r, err := p.Claim()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if _, err := r.Meta(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Meta err = %v, want DeadlineExceeded", err)
		}
		if p.Err() != nil {
			t.Fatalf("Pipe.Err() = %v, want nil after Meta ctx cancel", p.Err())
		}
		_ = r.Close()
	})
}

func TestStoreCloseAndConcurrentRaces(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 64,
		MaxMemory: 16 << 20,
		WaitTTL:   15 * time.Millisecond,
		IDLength:  4,
	})

	// Race Claim, Upload, Lookup, Kill against short WaitTTL.
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		p, err := s.Create("ns", "", -1)
		if err != nil {
			t.Fatalf("Create %d: %v", i, err)
		}
		wg.Add(3)
		go func(p *Pipe) {
			defer wg.Done()
			_, _ = p.Upload(context.Background(), bytes.NewReader(make([]byte, 128<<10)), -1)
		}(p)
		go func(p *Pipe) {
			defer wg.Done()
			time.Sleep(10 * time.Millisecond)
			if r, err := p.Claim(); err == nil {
				_, _ = r.Meta(context.Background())
				_, _ = io.ReadAll(r)
				_ = r.Close()
			}
		}(p)
		go func(p *Pipe) {
			defer wg.Done()
			_, _ = s.Lookup("ns", p.ID())
		}(p)
	}

	time.Sleep(25 * time.Millisecond)
	s.Close()
	wg.Wait()

	if active, reserved := s.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats after Store.Close = (%d, %d), want (0, 0)", active, reserved)
	}
	if _, err := s.Create("", "", 10); !errors.Is(err, ErrKilled) {
		t.Fatalf("Create after Store.Close = %v, want ErrKilled", err)
	}
}

func TestKillIdempotentAndFirstCauseWins(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		IDLength:  4,
	})
	defer s.Close()

	p1, err := s.Create("", "", -1)
	if err != nil {
		t.Fatal(err)
	}
	p1.Kill(nil)
	if !errors.Is(p1.Err(), ErrKilled) {
		t.Fatalf("Kill(nil) Err() = %v, want ErrKilled", p1.Err())
	}

	p2, err := s.Create("", "", -1)
	if err != nil {
		t.Fatal(err)
	}
	pr, pw := io.Pipe()
	uploadErrCh := make(chan error, 1)
	go func() {
		_, err := p2.Upload(context.Background(), pr, -1)
		uploadErrCh <- err
	}()

	time.Sleep(15 * time.Millisecond)
	p2.Kill(ErrExpired)
	p2.Kill(ErrKilled)
	_ = pw.CloseWithError(errors.New("deadline exceeded"))

	if err := <-uploadErrCh; !errors.Is(err, ErrExpired) {
		t.Fatalf("Upload err = %v, want ErrExpired", err)
	}
	if !errors.Is(p2.Err(), ErrExpired) {
		t.Fatalf("Pipe.Err() = %v, want ErrExpired", p2.Err())
	}
}

func TestSniffSurvivesEarlyDrain(t *testing.T) {
	s := NewStore(Config{
		MaxBuffer: 64 << 10,
		MaxActive: 4,
		MaxMemory: 1 << 20,
		IDLength:  4,
	})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatal(err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatal(err)
	}

	pr, pw := io.Pipe()
	uploadDone := make(chan error, 1)
	go func() {
		_, err := p.Upload(context.Background(), pr, -1)
		uploadDone <- err
	}()

	// Write the PNG signature (< SniffLen) and let the reader drain it before EOF.
	pngSig := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	if _, err := pw.Write(pngSig); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(pngSig))
	if _, err := io.ReadFull(r, buf); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-uploadDone; err != nil {
		t.Fatalf("Upload: %v", err)
	}

	meta, err := r.Meta(context.Background())
	if err != nil {
		t.Fatalf("Meta: %v", err)
	}
	if meta.Name != p.ID()+".png" || meta.ContentType != "image/png" {
		t.Fatalf("Meta = %+v, want PNG", meta)
	}
	_, _ = io.ReadAll(r)
	_ = r.Close()
}

func TestExtForContentType(t *testing.T) {
	cases := map[string]string{
		"text/plain; charset=utf-8":    ".txt",
		"text/html; charset=utf-8":     ".html",
		"text/xml":                     ".xml",
		"application/json":             ".json",
		"image/png":                    ".png",
		"image/jpeg":                   ".jpg",
		"image/gif":                    ".gif",
		"image/webp":                   ".webp",
		"image/bmp":                    ".bmp",
		"image/x-icon":                 ".ico",
		"image/svg+xml":                ".svg",
		"application/pdf":              ".pdf",
		"application/zip":              ".zip",
		"application/x-gzip":           ".gz",
		"application/x-rar-compressed": ".rar",
		"audio/mpeg":                   ".mp3",
		"audio/wave":                   ".wav",
		"audio/ogg":                    ".ogg",
		"video/mp4":                    ".mp4",
		"video/webm":                   ".webm",
		"application/octet-stream":     ".bin",
		"application/x-unknown":        ".bin",
	}
	for ct, want := range cases {
		if got := extForContentType(ct); got != want {
			t.Errorf("extForContentType(%q) = %q, want %q", ct, got, want)
		}
	}
}

// bytes.Reader returns the last bytes with a nil error and io.EOF only on the
// next Read, like HTTP/2 request bodies.
func TestUploadExactlyFillingBufferCompletes(t *testing.T) {
	s := NewStore(Config{MaxBuffer: 1 << 20, MaxActive: 2, MaxMemory: 4 << 20, WaitTTL: 5 * time.Second, IDLength: 4})
	defer s.Close()

	for _, size := range []int{MinBuffer, 200 << 10, 1 << 20} {
		data := bytes.Repeat([]byte("x"), size)
		p, err := s.Create("", "", int64(size))
		if err != nil {
			t.Fatalf("Create(%d): %v", size, err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := p.Upload(context.Background(), bytes.NewReader(data), int64(size))
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Upload(%d): %v", size, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("Upload(%d) blocked without a downloader", size)
		}
		r, err := p.Claim()
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		got, err := io.ReadAll(r)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("ReadAll(%d): %d bytes, err %v", size, len(got), err)
		}
		r.Close()
	}
}

func TestReservedSizeIsNotAnnounced(t *testing.T) {
	s := NewStore(Config{MaxBuffer: 1 << 20, MaxActive: 4, MaxMemory: 8 << 20, WaitTTL: 5 * time.Second, IDLength: 4})
	defer s.Close()

	// Known extension: the type is known at Create, but Meta still waits
	// for data and the declared size is not announced.
	p, err := s.Create("", "foo.txt", 10)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Info().Total; got != -1 {
		t.Fatalf("Info.Total before Upload = %d, want -1", got)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, err = r.Meta(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Meta before Upload: %v, want it to wait", err)
	}
	r.Close()

	// Chunked upload into a pipe reserved with a smaller size.
	p, err = s.Create("", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("y"), 1000)
	if _, err := p.Upload(context.Background(), bytes.NewReader(data), -1); err != nil {
		t.Fatal(err)
	}
	r, err = p.Claim()
	if err != nil {
		t.Fatal(err)
	}
	m, err := r.Meta(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if m.Total != 1000 {
		t.Fatalf("Meta.Total after complete chunked upload = %d, want 1000", m.Total)
	}
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("ReadAll: %d bytes, err %v", len(got), err)
	}
	r.Close()

	// Chunked upload still in progress: total unknown.
	p, err = s.Create("", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	pr, pw := io.Pipe()
	go p.Upload(context.Background(), pr, -1)
	pw.Write(bytes.Repeat([]byte("z"), SniffLen+10))
	r, err = p.Claim()
	if err != nil {
		t.Fatal(err)
	}
	m, err = r.Meta(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if m.Total != -1 {
		t.Fatalf("Meta.Total during chunked upload = %d, want -1", m.Total)
	}
	pw.Close()
	r.Close()
}

func TestLimitArithmeticDoesNotOverflow(t *testing.T) {
	s := NewStore(Config{MaxBuffer: math.MaxInt64, MaxActive: 4, MaxMemory: math.MaxInt64, MaxSize: math.MaxInt64, WaitTTL: time.Minute, IDLength: 4})
	defer s.Close()

	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := p.Upload(context.Background(), strings.NewReader("small"), -1); err != nil {
		t.Fatalf("Upload with MaxSize=MaxInt64: %v", err)
	}
	if _, err := s.Create("", "", -1); !errors.Is(err, ErrNoMemory) {
		t.Fatalf("second full-size reservation: %v, want ErrNoMemory", err)
	}
}

// A named reservation that expires before its upload starts must fail Meta,
// so the downloader gets an error status rather than a truncated 200.
func TestNamedReservationExpiresBeforeHeaders(t *testing.T) {
	s := NewStore(Config{MaxBuffer: 1 << 20, MaxActive: 4, MaxMemory: 4 << 20, WaitTTL: 50 * time.Millisecond, IDLength: 4})
	defer s.Close()
	p, err := s.Create("", "report.pdf", 10)
	if err != nil {
		t.Fatal(err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := r.Meta(ctx); !errors.Is(err, ErrExpired) {
		t.Fatalf("Meta on expired named reservation: %v, want ErrExpired", err)
	}
}

func TestFullBufferAllocatesWithinReservation(t *testing.T) {
	b := newChunkBuf(4096)
	b.write(make([]byte, 4096))
	b.write([]byte{1})
	if b.allocated > 4097 {
		t.Fatalf("allocated %d bytes for a 4096-byte buffer plus probe", b.allocated)
	}
}

// A partly read head chunk keeps its read prefix allocated; refilling must
// not push the allocation past the reservation.
func TestPartialReadRefillStaysWithinReservation(t *testing.T) {
	const capSize = 2 * defaultChunkSize
	s := NewStore(Config{MaxBuffer: capSize, MaxActive: 2, MaxMemory: 4 * capSize, WaitTTL: time.Minute, IDLength: 4})
	defer s.Close()
	p, err := s.Create("", "", -1)
	if err != nil {
		t.Fatal(err)
	}
	r, err := p.Claim()
	if err != nil {
		t.Fatal(err)
	}
	pr, pw := io.Pipe()
	go p.Upload(context.Background(), pr, -1)
	defer pw.Close()

	allocated := func() int64 {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.buf.allocated
	}
	// Fill, drain half of the head chunk, then offer more than fits.
	go pw.Write(make([]byte, 3*capSize))
	waitFor := func(cond func() bool) {
		deadline := time.Now().Add(2 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatal("condition not reached")
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitFor(func() bool { return p.Info().Size >= capSize })
	if _, err := io.ReadFull(r, make([]byte, defaultChunkSize/2)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if got := allocated(); got > capSize+1 {
		t.Fatalf("allocated %d bytes for a %d-byte reservation", got, capSize)
	}
	r.Close()
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// Draining a full buffer one head chunk at a time and letting the upload
// refill it must not grow the number of chunks or their allocation.
func TestRefillKeepsChunkSet(t *testing.T) {
	for _, capSize := range []int64{4096, 2*defaultChunkSize + 100} {
		t.Run(strconv.FormatInt(capSize, 10), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			s := NewStore(Config{MaxBuffer: capSize, MaxActive: 1, MaxMemory: capSize, WaitTTL: time.Minute, IDLength: 4})
			defer s.Close()
			p, err := s.Create("", "", -1)
			if err != nil {
				t.Fatal(err)
			}
			r, err := p.Claim()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			go p.Upload(ctx, zeroReader{}, -1)

			// waitFull returns the unread length of the head chunk once the
			// buffer holds its capacity plus the probe byte.
			waitFull := func() int {
				p.mu.Lock()
				defer p.mu.Unlock()
				for p.buf.held() <= capSize {
					ch := p.notify
					p.mu.Unlock()
					select {
					case <-ch:
					case <-ctx.Done():
						p.mu.Lock()
						t.Fatal(ctx.Err())
					}
					p.mu.Lock()
				}
				return len(p.buf.head.data) - p.buf.head.off
			}
			buf := make([]byte, capSize)
			for range 256 {
				n := waitFull()
				if got, err := r.Read(buf[:n]); err != nil || got != n {
					t.Fatalf("Read = (%d, %v), want (%d, nil)", got, err, n)
				}
			}
			waitFull()

			p.mu.Lock()
			defer p.mu.Unlock()
			chunks := 0
			for _, list := range []*chunk{p.buf.head, p.buf.free} {
				for c := list; c != nil; c = c.next {
					chunks++
				}
			}
			maxChunks := int(capSize/defaultChunkSize) + 2
			if chunks > maxChunks || p.buf.allocated > capSize+1 {
				t.Fatalf("%d chunks, %d bytes allocated for a %d-byte buffer", chunks, p.buf.allocated, capSize)
			}
		})
	}
}
