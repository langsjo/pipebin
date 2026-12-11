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

func newTestStore(t *testing.T, opts ...func(*Config)) *Store {
	t.Helper()
	cfg := Config{
		MaxBuffer: 64 << 10,
		MaxActive: 8,
		MaxMemory: 4 << 20,
		WaitTTL:   5 * time.Second,
		IDLength:  4,
	}
	for _, fn := range opts {
		fn(&cfg)
	}
	s := NewStore(cfg)
	t.Cleanup(s.Close)
	return s
}

func mustCreate(t *testing.T, s *Store, ns, name string, declared int64) *Pipe {
	t.Helper()
	p, err := s.Create(ns, name, declared)
	if err != nil {
		t.Fatalf("Create(%q, %q, %d): %v", ns, name, declared, err)
	}
	return p
}

func mustClaim(t *testing.T, p *Pipe) *Reader {
	t.Helper()
	r, err := p.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return r
}

func assertStats(t *testing.T, s *Store, wantActive int, wantReserved int64) {
	t.Helper()
	if active, reserved := s.Stats(); active != wantActive || reserved != wantReserved {
		t.Fatalf("Stats = (%d, %d), want (%d, %d)", active, reserved, wantActive, wantReserved)
	}
}

func TestSmallUploadThenDownload(t *testing.T) {
	s := newTestStore(t, func(c *Config) { c.MaxBuffer = 1 << 20 })

	payload := []byte("hello pipebin world\n")
	p := mustCreate(t, s, "", "", int64(len(payload)))
	if len(p.Token()) != 32 {
		t.Fatalf("Token length = %d, want 32", len(p.Token()))
	}
	n, err := p.Upload(context.Background(), bytes.NewReader(payload), int64(len(payload)))
	if err != nil || n != int64(len(payload)) {
		t.Fatalf("Upload = (%d, %v), want (%d, nil)", n, err, len(payload))
	}
	if gotPipe, err := s.Lookup("", p.ID()); err != nil || gotPipe != p {
		t.Fatalf("Lookup: got (%v, %v), want (%v, nil)", gotPipe, err, p)
	}

	r := mustClaim(t, p)
	meta, err := r.Meta(context.Background())
	if err != nil || meta.Name != p.ID()+".txt" || meta.Total != int64(len(payload)) {
		t.Fatalf("Meta = (%+v, %v)", meta, err)
	}
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("ReadAll = (%q, %v), want %q", got, err, payload)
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
	assertStats(t, s, 0, 0)
}

func TestLargeConcurrentStreaming(t *testing.T) {
	const maxBuf = 128 << 10
	const totalSize = 5*maxBuf + 1337 // > 5x MaxBuffer, unaligned tail

	s := newTestStore(t, func(c *Config) { c.MaxBuffer = maxBuf })
	data := make([]byte, totalSize)
	_, _ = rand.Read(data)

	p := mustCreate(t, s, "", "blob.bin", -1)
	r := mustClaim(t, p)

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
		out.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
	}

	wg.Wait()
	if uploadErr != nil || uploadN != totalSize {
		t.Fatalf("Upload = (%d, %v), want (%d, nil)", uploadN, uploadErr, totalSize)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("downloaded bytes differ (got len %d, want %d)", out.Len(), len(data))
	}
	_ = r.Close()
	assertStats(t, s, 0, 0)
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

	s := newTestStore(t, func(c *Config) { c.MaxBuffer = capSize })
	src := &countingReader{data: bytes.Repeat([]byte("a"), totalSize)}
	p := mustCreate(t, s, "", "", -1)

	uploadDone := make(chan error, 1)
	go func() {
		_, err := p.Upload(context.Background(), src, -1)
		uploadDone <- err
	}()

	// Wait for the uploader to fill the buffer up to cap plus the one-byte EOF probe.
	deadline := time.Now().Add(2 * time.Second)
	for src.pos.Load() < capSize+1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := src.pos.Load(); got != capSize+1 {
		t.Fatalf("bytes read before backpressure = %d, want %d", got, capSize+1)
	}

	time.Sleep(30 * time.Millisecond)
	if got := src.pos.Load(); got != capSize+1 {
		t.Fatalf("bytes read exceeded cap while blocked: got %d, want %d", got, capSize+1)
	}
	select {
	case err := <-uploadDone:
		t.Fatalf("Upload returned early while buffer full: %v", err)
	default:
	}

	r := mustClaim(t, p)
	got, err := io.ReadAll(r)
	if err != nil || len(got) != totalSize {
		t.Fatalf("ReadAll = (%d bytes, %v), want %d", len(got), err, totalSize)
	}
	if err := <-uploadDone; err != nil {
		t.Fatalf("Upload after drain: %v", err)
	}
	_ = r.Close()
}

func TestTTLExpiry(t *testing.T) {
	t.Run("kills blocked upload", func(t *testing.T) {
		const capSize = 64 << 10
		s := newTestStore(t, func(c *Config) {
			c.MaxBuffer = capSize
			c.WaitTTL = 60 * time.Millisecond
		})
		p := mustCreate(t, s, "", "", -1)

		if _, err := p.Upload(context.Background(), bytes.NewReader(make([]byte, capSize*3)), -1); !errors.Is(err, ErrExpired) {
			t.Fatalf("Upload err = %v, want ErrExpired", err)
		}
		if !errors.Is(p.Err(), ErrExpired) {
			t.Fatalf("Pipe.Err() = %v, want ErrExpired", p.Err())
		}
		if _, err := s.Lookup("", p.ID()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Lookup after expiry = %v, want ErrNotFound", err)
		}
		assertStats(t, s, 0, 0)
	})

	t.Run("after completed upload", func(t *testing.T) {
		s := newTestStore(t, func(c *Config) { c.WaitTTL = 60 * time.Millisecond })
		p := mustCreate(t, s, "", "", 5)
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
		if _, err := p.Claim(); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Claim after expiry = %v, want ErrNotFound", err)
		}
		assertStats(t, s, 0, 0)
	})
}

// A claim alone must not stop the WaitTTL: a reservation that is never
// uploaded to would otherwise hold its slot while the downloader waits.
func TestClaimWithoutUploadStillExpires(t *testing.T) {
	s := newTestStore(t, func(c *Config) { c.WaitTTL = 40 * time.Millisecond })
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := r.Meta(ctx); !errors.Is(err, ErrExpired) {
		t.Fatalf("Meta on claimed, never-uploaded pipe: %v, want ErrExpired", err)
	}
	assertStats(t, s, 0, 0)
}

func TestClaimAndUploadStopTTL(t *testing.T) {
	s := newTestStore(t, func(c *Config) { c.WaitTTL = 40 * time.Millisecond })
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)

	pr, pw := io.Pipe()
	go p.Upload(context.Background(), pr, -1)
	_, _ = pw.Write([]byte("early "))

	time.Sleep(100 * time.Millisecond)
	if err := p.Err(); err != nil {
		t.Fatalf("running transfer expired: %v", err)
	}
	_, _ = pw.Write([]byte("late data"))
	_ = pw.Close()
	got, err := io.ReadAll(r)
	if err != nil || string(got) != "early late data" {
		t.Fatalf("ReadAll = %q, %v", got, err)
	}
	_ = r.Close()
}

func TestIdleTimeoutKillsStalledTransfer(t *testing.T) {
	s := newTestStore(t, func(c *Config) {
		c.WaitTTL = time.Minute
		c.IdleTimeout = 80 * time.Millisecond
	})
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)

	pr, pw := io.Pipe()
	defer pw.Close()
	upErr := make(chan error, 1)
	go func() {
		_, err := p.Upload(context.Background(), pr, -1)
		upErr <- err
	}()

	buf := make([]byte, 64)
	for range 5 {
		_, _ = pw.Write([]byte("tick"))
		if _, err := r.Read(buf); err != nil {
			t.Fatalf("Read while active: %v", err)
		}
		time.Sleep(40 * time.Millisecond)
	}
	if err := p.Err(); err != nil {
		t.Fatalf("active transfer killed: %v", err)
	}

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
	_, _ = pw.Write([]byte("x")) // unblocks the uploader's pending Read
	if err := <-upErr; !errors.Is(err, ErrIdle) {
		t.Fatalf("Upload after idle kill: %v, want ErrIdle", err)
	}
	assertStats(t, s, 0, 0)
}

func TestSecondClaimReturnsErrBusy(t *testing.T) {
	s := newTestStore(t)
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)
	if _, err := p.Claim(); !errors.Is(err, ErrBusy) {
		t.Fatalf("second Claim = %v, want ErrBusy", err)
	}
	_ = r.Close()
}

func TestReaderCloseMidStreamKillsUploader(t *testing.T) {
	const capSize = 64 << 10
	s := newTestStore(t, func(c *Config) { c.MaxBuffer = capSize })
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)

	uploadErrCh := make(chan error, 1)
	go func() {
		_, err := p.Upload(context.Background(), bytes.NewReader(make([]byte, capSize*4)), -1)
		uploadErrCh <- err
	}()

	if n, err := r.Read(make([]byte, 1024)); err != nil || n == 0 {
		t.Fatalf("initial Read = (%d, %v)", n, err)
	}
	_ = r.Close()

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
	s := newTestStore(t)
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)

	metaDone := make(chan error, 1)
	go func() { _, err := r.Meta(context.Background()); metaDone <- err }()

	readDone := make(chan error, 1)
	go func() { var buf [16]byte; _, err := r.Read(buf[:]); readDone <- err }()

	time.Sleep(20 * time.Millisecond)
	_ = r.Close()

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
		s := newTestStore(t, func(c *Config) {
			c.MaxBuffer = MinBuffer
			c.MaxActive = 2
			c.MaxMemory = 10 * MinBuffer
		})
		p1 := mustCreate(t, s, "", "", MinBuffer)
		p2 := mustCreate(t, s, "", "", MinBuffer)
		if _, err := s.Create("", "", MinBuffer); !errors.Is(err, ErrTooManyActive) {
			t.Fatalf("Create 3 = %v, want ErrTooManyActive", err)
		}
		p1.Kill(ErrKilled)
		assertStats(t, s, 1, MinBuffer)
		p3 := mustCreate(t, s, "", "", MinBuffer)
		p2.Kill(ErrKilled)
		p3.Kill(ErrKilled)
		assertStats(t, s, 0, 0)
	})

	t.Run("MaxMemory", func(t *testing.T) {
		s := newTestStore(t, func(c *Config) {
			c.MaxBuffer = 2 * MinBuffer
			c.MaxActive = 10
			c.MaxMemory = 3 * MinBuffer
		})
		p1 := mustCreate(t, s, "", "", -1)
		assertStats(t, s, 1, 2*MinBuffer)

		if _, err := s.Create("", "", -1); !errors.Is(err, ErrNoMemory) {
			t.Fatalf("Create oversized mem = %v, want ErrNoMemory", err)
		}
		p2 := mustCreate(t, s, "", "", 10)
		assertStats(t, s, 2, 3*MinBuffer)

		if _, err := s.Create("", "", 10); !errors.Is(err, ErrNoMemory) {
			t.Fatalf("Create at full mem = %v, want ErrNoMemory", err)
		}
		p1.Kill(ErrKilled)
		assertStats(t, s, 1, MinBuffer)
		p3 := mustCreate(t, s, "", "", -1)
		p2.Kill(ErrKilled)
		p3.Kill(ErrKilled)
	})
}

func TestMaxSizeEnforcement(t *testing.T) {
	s := newTestStore(t, func(c *Config) { c.MaxSize = 100 })

	if _, err := s.Create("", "", 101); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Create(declared=101) = %v, want ErrTooLarge", err)
	}

	p1 := mustCreate(t, s, "", "", -1)
	if _, err := p1.Upload(context.Background(), bytes.NewReader(make([]byte, 101)), 101); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Upload(size=101) = %v, want ErrTooLarge", err)
	}
	if _, err := s.Lookup("", p1.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Lookup p1 after ErrTooLarge = %v, want ErrNotFound", err)
	}

	p2 := mustCreate(t, s, "", "", -1)
	r2 := mustClaim(t, p2)
	if _, err := p2.Upload(context.Background(), bytes.NewReader(make([]byte, 101)), -1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("streamed Upload(101 bytes) = %v, want ErrTooLarge", err)
	}
	if _, err := io.ReadAll(r2); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Reader after oversize upload = %v, want ErrTooLarge", err)
	}
	_ = r2.Close()

	p3 := mustCreate(t, s, "", "", -1)
	if n, err := p3.Upload(context.Background(), bytes.NewReader(make([]byte, 100)), -1); err != nil || n != 100 {
		t.Fatalf("exact MaxSize Upload = (%d, %v), want (100, nil)", n, err)
	}
	p3.Kill(ErrKilled)
}

func TestNamespaceIsolation(t *testing.T) {
	s := newTestStore(t)
	pRoot := mustCreate(t, s, "", "root.txt", 10)
	pA := mustCreate(t, s, "alpha", "a1.txt", 10)
	pB := mustCreate(t, s, "beta", "b.txt", 10)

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
	s := newTestStore(t)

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

	// A taken path is refused, even when the store is full; the same name elsewhere is not.
	if _, err := s.CreateNamed("", "notes.txt", 5); !errors.Is(err, ErrNameTaken) {
		t.Fatalf("second CreateNamed = %v, want ErrNameTaken", err)
	}
	full := newTestStore(t, func(c *Config) { c.MaxActive = 1 })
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

	p.Kill(ErrKilled)
	again, err := s.CreateNamed("", "notes.txt", 5)
	if err != nil {
		t.Fatalf("CreateNamed after kill: %v", err)
	}
	again.Kill(ErrKilled)
	assertStats(t, s, 0, 0)
}

// Random IDs share the key space with chosen names: a random ID never lands
// on a live name, and names count toward ID length growth.
func TestRandomIDsAvoidNames(t *testing.T) {
	s := NewStore(Config{MaxBuffer: 64 << 10, MaxActive: 64, MaxMemory: 64 << 20, IDLength: 1})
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
	p := mustCreate(t, s, "", "", 1)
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
	s := newTestStore(t, func(c *Config) {
		c.MaxActive = 50
		c.MaxMemory = 50 << 20
		c.IDLength = 1
	})

	seen := make(map[string]bool)
	var pipes []*Pipe
	check := func(p *Pipe, wantLen int) {
		t.Helper()
		if len(p.ID()) != wantLen {
			t.Fatalf("ID %q has len %d, want %d", p.ID(), len(p.ID()), wantLen)
		}
		for _, c := range p.ID() {
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
				t.Fatalf("invalid ID chars: %q", p.ID())
			}
		}
		if seen[p.Path()] {
			t.Fatalf("duplicate path %q", p.Path())
		}
		seen[p.Path()] = true
	}

	// First 18 pipes occupy <= 50% of 36^1 slots, so length must be 1.
	for i := range 18 {
		ns := ""
		if i%2 == 1 {
			ns = "other"
		}
		p := mustCreate(t, s, ns, "", 10)
		check(p, 1)
		pipes = append(pipes, p)
	}
	for range 5 {
		p := mustCreate(t, s, "", "", 10)
		check(p, 2)
		pipes = append(pipes, p)
	}

	pipes[0].Kill(ErrKilled)
	if p := mustCreate(t, s, "", "", 10); len(p.ID()) != 1 {
		t.Fatalf("ID after freeing len-1 slot = %q, want len 1", p.ID())
	}
}

func TestSniffingAndNaming(t *testing.T) {
	s := newTestStore(t)

	t.Run("text sniff and Info.Name before/after", func(t *testing.T) {
		p := mustCreate(t, s, "", "", -1)
		defer p.Kill(ErrKilled)
		if got := p.Info().Name; got != p.ID() {
			t.Fatalf("Info.Name before sniff = %q, want %q", got, p.ID())
		}
		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write([]byte("hello "))
			time.Sleep(20 * time.Millisecond)
			_, _ = pw.Write([]byte("world"))
			_ = pw.Close()
		}()
		uploadDone := make(chan error, 1)
		go func() { _, err := p.Upload(context.Background(), pr, -1); uploadDone <- err }()

		r := mustClaim(t, p)
		meta, err := r.Meta(context.Background())
		if err != nil || meta.Name != p.ID()+".txt" || !strings.HasPrefix(meta.ContentType, "text/plain") {
			t.Fatalf("Meta = (%+v, %v)", meta, err)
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

	t.Run("uploader name with known extension kept without waiting for SniffLen", func(t *testing.T) {
		p := mustCreate(t, s, "", "diagram.png", -1)
		if got := p.Info().Name; got != "diagram.png" {
			t.Fatalf("Info.Name = %q, want diagram.png", got)
		}
		r := mustClaim(t, p)
		pr, pw := io.Pipe()
		defer pw.Close()
		go p.Upload(context.Background(), pr, -1)
		_, _ = pw.Write([]byte("x"))
		meta, err := r.Meta(context.Background())
		if err != nil || meta.Name != "diagram.png" || meta.ContentType != "image/png" {
			t.Fatalf("Meta = (%+v, %v)", meta, err)
		}
		_ = r.Close()
	})

	cases := []struct {
		label      string
		uploadName string
		data       []byte
		wantName   string // empty -> "<id>" + wantExt
		wantExt    string
		wantCTPref string
	}{
		{"PNG header", "", append([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}, make([]byte, SniffLen)...), "", ".png", "image/png"},
		{"no known ext falls back to sniff", "Makefile", []byte("all:\n\techo hi\n"), "Makefile", "", "text/plain"},
		{"binary falls back to .bin", "", []byte{0x00, 0x01, 0x02, 0x03, 0xff, 0xfe, 0x00, 0x7f}, "", ".bin", "application/octet-stream"},
		{"empty upload", "", nil, "", ".txt", "text/plain"},
	}
	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			p := mustCreate(t, s, "", tc.uploadName, -1)
			if n, err := p.Upload(context.Background(), bytes.NewReader(tc.data), int64(len(tc.data))); err != nil || n != int64(len(tc.data)) {
				t.Fatalf("Upload = (%d, %v)", n, err)
			}
			r := mustClaim(t, p)
			meta, err := r.Meta(context.Background())
			wantName := tc.wantName
			if wantName == "" {
				wantName = p.ID() + tc.wantExt
			}
			if err != nil || meta.Name != wantName || !strings.HasPrefix(meta.ContentType, tc.wantCTPref) || meta.Total != int64(len(tc.data)) {
				t.Fatalf("Meta = (%+v, %v), want name=%q ctPrefix=%q total=%d", meta, err, wantName, tc.wantCTPref, len(tc.data))
			}
			got, err := io.ReadAll(r)
			if err != nil || !bytes.Equal(got, tc.data) {
				t.Fatalf("ReadAll = (%d bytes, %v)", len(got), err)
			}
			_ = r.Close()
			if p.Err() != nil {
				t.Fatalf("Pipe.Err() = %v, want nil", p.Err())
			}
			if _, err := s.Lookup("", p.ID()); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Lookup after transfer = %v, want ErrNotFound", err)
			}
		})
	}
}

func TestUploadEdgeCases(t *testing.T) {
	s := newTestStore(t)

	t.Run("second Upload returns ErrAlreadyStarted without killing pipe", func(t *testing.T) {
		p := mustCreate(t, s, "", "", -1)
		if _, err := p.Upload(context.Background(), strings.NewReader("first"), 5); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Upload(context.Background(), strings.NewReader("second"), 6); !errors.Is(err, ErrAlreadyStarted) {
			t.Fatalf("second Upload = %v, want ErrAlreadyStarted", err)
		}
		r := mustClaim(t, p)
		if got, err := io.ReadAll(r); err != nil || string(got) != "first" {
			t.Fatalf("ReadAll = (%q, %v)", got, err)
		}
		_ = r.Close()
	})

	t.Run("Upload context cancellation while waiting on full buffer", func(t *testing.T) {
		p := mustCreate(t, s, "", "", -1)
		ctx, cancel := context.WithCancel(context.Background())
		go func() { time.Sleep(30 * time.Millisecond); cancel() }()
		if _, err := p.Upload(ctx, bytes.NewReader(make([]byte, 256<<10)), -1); !errors.Is(err, context.Canceled) || !errors.Is(p.Err(), context.Canceled) {
			t.Fatalf("Upload err = %v, Pipe.Err() = %v, want context.Canceled", err, p.Err())
		}
	})

	t.Run("Upload read error kills pipe and unblocks reader", func(t *testing.T) {
		p := mustCreate(t, s, "", "", -1)
		r := mustClaim(t, p)
		boom := errors.New("connection reset")
		pr, pw := io.Pipe()
		go func() { _, _ = pw.Write([]byte("partial")); _ = pw.CloseWithError(boom) }()

		if _, err := p.Upload(context.Background(), pr, -1); !errors.Is(err, boom) {
			t.Fatalf("Upload err = %v, want %v", err, boom)
		}
		if _, err := io.ReadAll(r); !errors.Is(err, boom) {
			t.Fatalf("Reader err = %v, want %v", err, boom)
		}
		_ = r.Close()
	})

	t.Run("Meta honors context cancellation without killing pipe", func(t *testing.T) {
		p := mustCreate(t, s, "", "", -1)
		r := mustClaim(t, p)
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
	s := NewStore(Config{MaxBuffer: 64 << 10, MaxActive: 64, MaxMemory: 16 << 20, WaitTTL: 15 * time.Millisecond, IDLength: 4})

	var wg sync.WaitGroup
	for range 32 {
		p := mustCreate(t, s, "ns", "", -1)
		wg.Add(3)
		go func() {
			defer wg.Done()
			_, _ = p.Upload(context.Background(), bytes.NewReader(make([]byte, 128<<10)), -1)
		}()
		go func() {
			defer wg.Done()
			time.Sleep(10 * time.Millisecond)
			if r, err := p.Claim(); err == nil {
				_, _ = r.Meta(context.Background())
				_, _ = io.ReadAll(r)
				_ = r.Close()
			}
		}()
		go func() {
			defer wg.Done()
			_, _ = s.Lookup("ns", p.ID())
		}()
	}

	time.Sleep(25 * time.Millisecond)
	s.Close()
	wg.Wait()

	assertStats(t, s, 0, 0)
	if _, err := s.Create("", "", 10); !errors.Is(err, ErrKilled) {
		t.Fatalf("Create after Store.Close = %v, want ErrKilled", err)
	}
}

func TestKillIdempotentAndFirstCauseWins(t *testing.T) {
	s := newTestStore(t)

	p1 := mustCreate(t, s, "", "", -1)
	p1.Kill(nil)
	if !errors.Is(p1.Err(), ErrKilled) {
		t.Fatalf("Kill(nil) Err() = %v, want ErrKilled", p1.Err())
	}

	p2 := mustCreate(t, s, "", "", -1)
	pr, pw := io.Pipe()
	uploadErrCh := make(chan error, 1)
	go func() { _, err := p2.Upload(context.Background(), pr, -1); uploadErrCh <- err }()

	time.Sleep(15 * time.Millisecond)
	p2.Kill(ErrExpired)
	p2.Kill(ErrKilled)
	_ = pw.CloseWithError(errors.New("deadline exceeded"))

	if err := <-uploadErrCh; !errors.Is(err, ErrExpired) || !errors.Is(p2.Err(), ErrExpired) {
		t.Fatalf("Upload err = %v, Pipe.Err() = %v, want ErrExpired", err, p2.Err())
	}
}

func TestSniffSurvivesEarlyDrain(t *testing.T) {
	s := newTestStore(t)
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)

	pr, pw := io.Pipe()
	uploadDone := make(chan error, 1)
	go func() { _, err := p.Upload(context.Background(), pr, -1); uploadDone <- err }()

	pngSig := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	if _, err := pw.Write(pngSig); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(r, make([]byte, len(pngSig))); err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	if err := <-uploadDone; err != nil {
		t.Fatalf("Upload: %v", err)
	}
	meta, err := r.Meta(context.Background())
	if err != nil || meta.Name != p.ID()+".png" || meta.ContentType != "image/png" {
		t.Fatalf("Meta = (%+v, %v), want PNG", meta, err)
	}
	_, _ = io.ReadAll(r)
	_ = r.Close()
}

// bytes.Reader returns the last bytes with a nil error and io.EOF only on the
// next Read, like HTTP/2 request bodies.
func TestUploadExactlyFillingBufferCompletes(t *testing.T) {
	s := newTestStore(t, func(c *Config) { c.MaxBuffer = 1 << 20 })

	for _, size := range []int{MinBuffer, 200 << 10, 1 << 20} {
		data := bytes.Repeat([]byte("x"), size)
		p := mustCreate(t, s, "", "", int64(size))
		done := make(chan error, 1)
		go func() { _, err := p.Upload(context.Background(), bytes.NewReader(data), int64(size)); done <- err }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Upload(%d): %v", size, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("Upload(%d) blocked without a downloader", size)
		}
		r := mustClaim(t, p)
		if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("ReadAll(%d): %d bytes, err %v", size, len(got), err)
		}
		_ = r.Close()
	}
}

func TestReservedSizeIsNotAnnounced(t *testing.T) {
	s := newTestStore(t, func(c *Config) { c.MaxBuffer = 1 << 20; c.MaxMemory = 8 << 20 })

	// Known extension: type is known at Create, but Meta waits for data and declared size is not announced.
	p := mustCreate(t, s, "", "foo.txt", 10)
	if got := p.Info().Total; got != -1 {
		t.Fatalf("Info.Total before Upload = %d, want -1", got)
	}
	r := mustClaim(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, err := r.Meta(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Meta before Upload: %v, want it to wait", err)
	}
	_ = r.Close()

	// Chunked upload into a pipe reserved with a smaller size.
	p = mustCreate(t, s, "", "", 10)
	data := bytes.Repeat([]byte("y"), 1000)
	if _, err := p.Upload(context.Background(), bytes.NewReader(data), -1); err != nil {
		t.Fatal(err)
	}
	r = mustClaim(t, p)
	if m, err := r.Meta(context.Background()); err != nil || m.Total != 1000 {
		t.Fatalf("Meta after complete chunked upload = (%+v, %v), want Total=1000", m, err)
	}
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("ReadAll: %d bytes, err %v", len(got), err)
	}
	_ = r.Close()

	// Chunked upload still in progress: total unknown.
	p = mustCreate(t, s, "", "", 10)
	pr, pw := io.Pipe()
	go p.Upload(context.Background(), pr, -1)
	_, _ = pw.Write(bytes.Repeat([]byte("z"), SniffLen+10))
	r = mustClaim(t, p)
	if m, err := r.Meta(context.Background()); err != nil || m.Total != -1 {
		t.Fatalf("Meta during chunked upload = (%+v, %v), want Total=-1", m, err)
	}
	_ = pw.Close()
	_ = r.Close()
}

func TestLimitArithmeticDoesNotOverflow(t *testing.T) {
	s := newTestStore(t, func(c *Config) {
		c.MaxBuffer = math.MaxInt64
		c.MaxMemory = math.MaxInt64
		c.MaxSize = math.MaxInt64
	})
	p := mustCreate(t, s, "", "", -1)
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
	s := newTestStore(t, func(c *Config) { c.WaitTTL = 50 * time.Millisecond })
	p := mustCreate(t, s, "", "report.pdf", 10)
	r := mustClaim(t, p)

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
	s := newTestStore(t, func(c *Config) { c.MaxBuffer = capSize; c.MaxMemory = 4 * capSize })
	p := mustCreate(t, s, "", "", -1)
	r := mustClaim(t, p)

	pr, pw := io.Pipe()
	go p.Upload(context.Background(), pr, -1)
	defer pw.Close()

	go pw.Write(make([]byte, 3*capSize))
	deadline := time.Now().Add(2 * time.Second)
	for p.Info().Size < capSize {
		if time.Now().After(deadline) {
			t.Fatal("buffer did not fill")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := io.ReadFull(r, make([]byte, defaultChunkSize/2)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	p.mu.Lock()
	got := p.buf.allocated
	p.mu.Unlock()
	if got > capSize+1 {
		t.Fatalf("allocated %d bytes for a %d-byte reservation", got, capSize)
	}
	_ = r.Close()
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
			s := newTestStore(t, func(c *Config) { c.MaxBuffer = capSize; c.MaxActive = 1; c.MaxMemory = capSize })
			p := mustCreate(t, s, "", "", -1)
			r := mustClaim(t, p)
			defer r.Close()
			go p.Upload(ctx, zeroReader{}, -1)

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
			if maxChunks := int(capSize/defaultChunkSize) + 2; chunks > maxChunks || p.buf.allocated > capSize+1 {
				t.Fatalf("%d chunks, %d bytes allocated for a %d-byte buffer", chunks, p.buf.allocated, capSize)
			}
		})
	}
}
