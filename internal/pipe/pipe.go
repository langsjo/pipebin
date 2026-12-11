// Package pipe holds the in-memory pipes that connect one uploader to one
// downloader. Content is kept in RAM only and never logged.
package pipe

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrTooManyActive  = errors.New("too many active uploads")
	ErrNoMemory       = errors.New("memory limit reached")
	ErrNotFound       = errors.New("not found")
	ErrBusy           = errors.New("transfer in progress")
	ErrAlreadyStarted = errors.New("upload already started")
	ErrNameTaken      = errors.New("name already in use")
	ErrTooLarge       = errors.New("upload exceeds maximum size")
	ErrKilled         = errors.New("transfer closed")
	ErrExpired        = errors.New("timed out waiting for transfer to start")
	ErrIdle           = errors.New("transfer timed out while idle")
)

const (
	// MinBuffer is the buffer used for declared sizes below it, unless MaxBuffer
	// is smaller still.
	MinBuffer = 64 << 10
	SniffLen  = 512
)

type Config struct {
	MaxBuffer   int64
	MaxActive   int
	MaxMemory   int64
	MaxSize     int64 // 0 = unlimited
	WaitTTL     time.Duration
	IdleTimeout time.Duration // 0 disables
	IDLength    int           // minimum; grows when IDs of that length are crowded
}

type Info struct {
	Name    string
	Size    int64
	Total   int64 // total size once the upload has started and its length is known, else -1
	Claimed bool
}

type Meta struct {
	Name        string
	ContentType string
	Total       int64
}

// Store holds all live pipes, keyed by "<id>" in the root namespace or
// "<ns>/<id>". Random IDs and chosen names share that key space.
// Store.mu and Pipe.mu are never held at the same time to prevent lock-order deadlocks.
type Store struct {
	cfg Config

	mu        sync.Mutex
	pipes     map[string]*Pipe
	lenCounts map[int]int // live IDs and chosen names by length
	reserved  int64
	closed    bool
}

func pathKey(ns, id string) string {
	if ns == "" {
		return id
	}
	return ns + "/" + id
}

func NewStore(cfg Config) *Store {
	if cfg.MaxBuffer <= 0 {
		cfg.MaxBuffer = 64 << 20
	}
	if cfg.IDLength <= 0 {
		cfg.IDLength = 4
	}
	return &Store{
		cfg:       cfg,
		pipes:     make(map[string]*Pipe),
		lenCounts: make(map[int]int),
	}
}

func (s *Store) Close() {
	s.mu.Lock()
	s.closed = true
	pipes := make([]*Pipe, 0, len(s.pipes))
	for _, p := range s.pipes {
		pipes = append(pipes, p)
	}
	s.mu.Unlock()

	for _, p := range pipes {
		p.Kill(ErrKilled)
	}
}

// Create allocates a pipe with a random ID in namespace ns ("" = root). name
// "" derives "<id>.<ext>" from the sniffed content. declared (-1 = unknown)
// sets the buffer reservation to min(MaxBuffer, max(declared, MinBuffer)), or
// MaxBuffer when unknown. The WaitTTL timer starts here.
func (s *Store) Create(ns, name string, declared int64) (*Pipe, error) {
	return s.create(ns, "", name, declared)
}

func (s *Store) CreateNamed(ns, id string, declared int64) (*Pipe, error) {
	return s.create(ns, id, id, declared)
}

func (s *Store) create(ns, fixedID, name string, declared int64) (*Pipe, error) {
	if declared >= 0 && s.cfg.MaxSize > 0 && declared > s.cfg.MaxSize {
		return nil, ErrTooLarge
	}

	bufCap := s.cfg.MaxBuffer
	total := int64(-1)
	if declared >= 0 {
		bufCap = min(s.cfg.MaxBuffer, max(declared, MinBuffer))
		total = declared
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrKilled
	}
	if fixedID != "" {
		if _, exists := s.pipes[pathKey(ns, fixedID)]; exists {
			s.mu.Unlock()
			return nil, ErrNameTaken
		}
	}
	if s.cfg.MaxActive > 0 && len(s.pipes) >= s.cfg.MaxActive {
		s.mu.Unlock()
		return nil, ErrTooManyActive
	}
	if s.cfg.MaxMemory > 0 && bufCap > s.cfg.MaxMemory-s.reserved {
		s.mu.Unlock()
		return nil, ErrNoMemory
	}

	id := fixedID
	if id == "" {
		// lenCounts includes chosen names, so at most half of the keys of
		// length idLen are taken in any namespace and the loop ends.
		idLen := chooseIDLength(s.cfg.IDLength, s.lenCounts)
		for {
			id = randomID(idLen)
			if _, exists := s.pipes[pathKey(ns, id)]; !exists {
				break
			}
		}
	}

	p := &Pipe{
		store:   s,
		id:      id,
		ns:      ns,
		random:  fixedID == "",
		token:   randomToken(),
		cap:     bufCap,
		hasName: name != "",
		name:    name,
		total:   total,
		buf:     newChunkBuf(bufCap),
		done:    make(chan struct{}),
		notify:  make(chan struct{}),
	}
	if !p.hasName {
		p.name = id
	} else if ct := contentTypeFromName(name); ct != "" {
		p.contentType = ct
		p.metaReady = true
	}

	s.pipes[pathKey(ns, id)] = p
	s.lenCounts[len(id)]++
	s.reserved += bufCap
	s.mu.Unlock()

	if s.cfg.WaitTTL > 0 {
		p.mu.Lock()
		if !(p.claimed && p.uploadStarted) && !p.removed {
			p.timer = time.AfterFunc(s.cfg.WaitTTL, p.expire)
		}
		p.mu.Unlock()
	}

	return p, nil
}

func (s *Store) remove(p *Pipe) {
	key := p.Path()
	s.mu.Lock()
	if cur, ok := s.pipes[key]; ok && cur == p {
		delete(s.pipes, key)
		s.lenCounts[len(p.id)]--
		if s.lenCounts[len(p.id)] == 0 {
			delete(s.lenCounts, len(p.id))
		}
		s.reserved -= p.cap
	}
	s.mu.Unlock()
}

func (s *Store) Lookup(ns, id string) (*Pipe, error) {
	s.mu.Lock()
	p := s.pipes[pathKey(ns, id)]
	s.mu.Unlock()

	if p == nil || p.removedAtomic.Load() {
		return nil, ErrNotFound
	}
	return p, nil
}

func (s *Store) Stats() (active int, reserved int64) {
	s.mu.Lock()
	active = len(s.pipes)
	reserved = s.reserved
	s.mu.Unlock()
	return active, reserved
}

type Pipe struct {
	// Immutable after Create.
	store   *Store
	id      string
	ns      string
	random  bool
	token   string
	cap     int64
	hasName bool

	done     chan struct{}
	doneOnce sync.Once

	removedAtomic atomic.Bool

	mu            sync.Mutex
	notify        chan struct{} // closed and replaced under mu on every state change
	name          string
	contentType   string
	metaReady     bool
	sniff         []byte
	received      int64
	total         int64
	buf           chunkBuf
	timer         *time.Timer
	idleTimer     *time.Timer
	lastActive    time.Time
	uploadStarted bool
	uploadDone    bool
	claimed       bool
	readerEOF     bool
	readerClosed  bool
	removed       bool
	err           error
}

func (p *Pipe) ID() string            { return p.id }
func (p *Pipe) Path() string          { return pathKey(p.ns, p.id) }
func (p *Pipe) Random() bool          { return p.random }
func (p *Pipe) Token() string         { return p.token }
func (p *Pipe) Done() <-chan struct{} { return p.done }

// Cap is the pipe's buffer reservation.
func (p *Pipe) Cap() int64 { return p.cap }

// Room is how many more bytes an Upload can take without waiting for a downloader.
func (p *Pipe) Room() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return max(p.cap-p.buf.held(), 0)
}

// WaitRoom waits until an Upload can take n more bytes without waiting for a
// downloader, or ctx ends, and returns the room at that point.
func (p *Pipe) WaitRoom(ctx context.Context, n int64) (int64, error) {
	p.mu.Lock()
	for {
		if err := p.closedErrLocked(); err != nil {
			p.mu.Unlock()
			return 0, err
		}
		room := max(p.cap-p.buf.held(), 0)
		if room >= n || ctx.Err() != nil {
			p.mu.Unlock()
			return room, nil
		}
		ch := p.notify
		p.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		p.mu.Lock()
	}
}

// WaitReceived waits until the upload has put n bytes into the buffer.
func (p *Pipe) WaitReceived(n int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.received < n {
		if err := p.closedErrLocked(); err != nil {
			return err
		}
		ch := p.notify
		p.mu.Unlock()
		<-ch
		p.mu.Lock()
	}
	return nil
}

func (p *Pipe) Info() Info {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Info{
		Name:    p.name,
		Size:    p.received,
		Total:   p.metaTotalLocked(),
		Claimed: p.claimed,
	}
}

func (p *Pipe) Err() error {
	p.mu.Lock()
	err := p.err
	p.mu.Unlock()
	return err
}

func (p *Pipe) Kill(err error) {
	if err == nil {
		err = ErrKilled
	}
	p.mu.Lock()
	p.finishLocked(err)
	p.mu.Unlock()
	p.cleanup()
}

func (p *Pipe) cleanup() {
	p.store.remove(p)
	p.doneOnce.Do(func() { close(p.done) })
}

func (p *Pipe) closedErrLocked() error {
	if p.err != nil {
		return p.err
	}
	if p.removed {
		return ErrKilled
	}
	return nil
}

func (p *Pipe) finishLocked(err error) {
	if p.removed {
		return
	}
	if err != nil && p.err == nil {
		p.err = err
	}
	p.removed = true
	p.removedAtomic.Store(true)
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	if p.idleTimer != nil {
		p.idleTimer.Stop()
		p.idleTimer = nil
	}
	p.buf.reset()
	p.sniff = nil
	p.broadcastLocked()
}

// expire runs from the WaitTTL timer. Checking the transfer state and killing
// under the same lock ensures a timer that fired concurrently with Claim or
// Upload cannot kill a running transfer.
func (p *Pipe) expire() {
	p.mu.Lock()
	if (p.claimed && p.uploadStarted) || p.removed {
		p.mu.Unlock()
		return
	}
	p.finishLocked(ErrExpired)
	p.mu.Unlock()
	p.cleanup()
}

// startTransferLocked replaces the WaitTTL timer with the idle timer once
// both a downloader and an upload are attached. A claim alone must not stop
// the WaitTTL: a reservation that is never uploaded to would hold its slot
// for as long as the downloader stays connected.
func (p *Pipe) startTransferLocked() {
	if !p.claimed || !p.uploadStarted {
		return
	}
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	if idle := p.store.cfg.IdleTimeout; idle > 0 && p.idleTimer == nil {
		p.lastActive = time.Now()
		p.idleTimer = time.AfterFunc(idle, p.checkIdle)
	}
}

func (p *Pipe) checkIdle() {
	p.mu.Lock()
	if p.removed {
		p.mu.Unlock()
		return
	}
	idle := p.store.cfg.IdleTimeout
	if since := time.Since(p.lastActive); since < idle {
		p.idleTimer.Reset(idle - since)
		p.mu.Unlock()
		return
	}
	p.finishLocked(ErrIdle)
	p.mu.Unlock()
	p.cleanup()
}

func (p *Pipe) broadcastLocked() {
	close(p.notify)
	p.notify = make(chan struct{})
}

func (p *Pipe) feedSniffLocked(data []byte) {
	if p.metaReady {
		return
	}
	if need := SniffLen - len(p.sniff); need > 0 {
		p.sniff = append(p.sniff, data[:min(len(data), need)]...)
	}
	if len(p.sniff) >= SniffLen {
		p.finalizeMetaLocked()
	}
}

func (p *Pipe) finalizeMetaLocked() {
	if p.metaReady {
		return
	}
	ct := http.DetectContentType(p.sniff)
	p.contentType = ct
	if !p.hasName {
		p.name = p.id + extForContentType(ct)
	}
	p.metaReady = true
	p.sniff = nil
}

// Upload copies r into the pipe until EOF. Only the first call proceeds;
// later calls return ErrAlreadyStarted. When the buffer is full, Upload stops
// reading from r until the downloader drains it. A Read blocked on the network
// is the caller's to interrupt (the server watches Done and sets a read
// deadline). On success the pipe stays in the store until a downloader has
// read everything or the WaitTTL expires.
func (p *Pipe) Upload(ctx context.Context, r io.Reader, size int64) (int64, error) {
	p.mu.Lock()
	if p.uploadStarted {
		p.mu.Unlock()
		return 0, ErrAlreadyStarted
	}
	if err := p.closedErrLocked(); err != nil {
		p.mu.Unlock()
		p.store.remove(p)
		return 0, err
	}
	p.uploadStarted = true
	maxSize := p.store.cfg.MaxSize
	if maxSize > 0 && size > maxSize {
		p.mu.Unlock()
		p.Kill(ErrTooLarge)
		return 0, p.Err()
	}
	// The upload's own length replaces the size declared at Create, which
	// may be absent or wrong for reserved pipes.
	p.total = size
	p.startTransferLocked()
	p.mu.Unlock()

	var scratch []byte
	var written int64

	for {
		p.mu.Lock()
		for {
			if err := p.closedErrLocked(); err != nil {
				p.mu.Unlock()
				p.store.remove(p)
				return written, err
			}
			if err := ctx.Err(); err != nil {
				p.mu.Unlock()
				p.Kill(err)
				return written, p.Err()
			}
			// A full buffer still allows a one-byte read: a body that exactly
			// fills the buffer reports io.EOF only on the following Read, and
			// the upload must complete without waiting for a downloader.
			if p.buf.held() <= p.cap {
				break
			}
			ch := p.notify
			p.mu.Unlock()

			select {
			case <-ch:
			case <-ctx.Done():
				p.Kill(ctx.Err())
				return written, p.Err()
			}
			p.mu.Lock()
		}
		avail := max(p.cap-p.buf.held(), 1)
		p.mu.Unlock()

		toRead := min(avail, defaultChunkSize)
		if maxSize > 0 {
			// Read at most one byte past MaxSize so an oversize stream is caught immediately.
			if rest := maxSize - written; rest < toRead {
				toRead = rest + 1
			}
		}

		if scratch == nil {
			scratch = make([]byte, int(min(p.cap, defaultChunkSize)))
		}

		n, readErr := r.Read(scratch[:int(toRead)])
		if n > 0 && maxSize > 0 && written+int64(n) > maxSize {
			p.Kill(ErrTooLarge)
			return written, p.Err()
		}
		if readErr != nil && readErr != io.EOF {
			p.Kill(readErr)
			return written, p.Err()
		}

		p.mu.Lock()
		if err := p.closedErrLocked(); err != nil {
			p.mu.Unlock()
			p.store.remove(p)
			return written, err
		}
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			p.Kill(err)
			return written, p.Err()
		}

		if n > 0 {
			data := scratch[:n]
			p.buf.write(data)
			p.lastActive = time.Now()
			written += int64(n)
			p.received += int64(n)
			p.feedSniffLocked(data)
		}
		if readErr == io.EOF {
			p.uploadDone = true
			p.total = p.received
			p.finalizeMetaLocked()
			p.broadcastLocked()
			p.mu.Unlock()
			return written, nil
		}
		if n > 0 {
			p.broadcastLocked()
		}
		p.mu.Unlock()
	}
}

func (p *Pipe) Claim() (*Reader, error) {
	p.mu.Lock()
	if p.removed {
		p.mu.Unlock()
		return nil, ErrNotFound
	}
	if p.claimed {
		p.mu.Unlock()
		return nil, ErrBusy
	}
	p.claimed = true
	p.startTransferLocked()
	p.mu.Unlock()
	return &Reader{pipe: p}, nil
}

type Reader struct {
	pipe *Pipe
}

// Meta blocks until the content type is known and data has arrived (or the
// upload completed), the pipe is killed, or ctx ends.
func (r *Reader) Meta(ctx context.Context) (Meta, error) {
	p := r.pipe
	p.mu.Lock()
	for {
		if p.err != nil {
			err := p.err
			p.mu.Unlock()
			p.store.remove(p)
			return Meta{}, err
		}
		if p.readerClosed {
			p.mu.Unlock()
			return Meta{}, ErrKilled
		}
		// Headers wait for data (or an empty completed upload) even when the
		// name already gives the type, so a reservation that never uploads
		// or fails before its first byte still gets an error status.
		if p.metaReady && (p.received > 0 || p.uploadDone) {
			m := Meta{
				Name:        p.name,
				ContentType: p.contentType,
				Total:       p.metaTotalLocked(),
			}
			p.mu.Unlock()
			return m, nil
		}
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return Meta{}, err
		}
		ch := p.notify
		p.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return Meta{}, ctx.Err()
		}
		p.mu.Lock()
	}
}

// metaTotalLocked is the size a downloader may announce. Before Upload starts
// only the declared size is known, and it is not binding.
func (p *Pipe) metaTotalLocked() int64 {
	if !p.uploadStarted {
		return -1
	}
	return p.total
}

func (r *Reader) Read(b []byte) (int, error) {
	p := r.pipe
	p.mu.Lock()
	for {
		if p.err != nil {
			err := p.err
			p.mu.Unlock()
			p.store.remove(p)
			return 0, err
		}
		if p.readerClosed {
			p.mu.Unlock()
			return 0, ErrKilled
		}
		if p.buf.size == 0 && p.uploadDone {
			p.readerEOF = true
			p.mu.Unlock()
			return 0, io.EOF
		}
		if len(b) == 0 {
			p.mu.Unlock()
			return 0, nil
		}
		if p.buf.size > 0 {
			n := p.buf.read(b)
			p.lastActive = time.Now()
			p.broadcastLocked()
			p.mu.Unlock()
			return n, nil
		}
		ch := p.notify
		p.mu.Unlock()

		<-ch
		p.mu.Lock()
	}
}

// Close detaches the downloader. A transfer that did not reach io.EOF is
// killed (there is no resume). Close may run concurrently with a blocked Meta
// or Read and unblocks it.
func (r *Reader) Close() error {
	p := r.pipe
	p.mu.Lock()
	if !p.readerClosed {
		p.readerClosed = true
		if p.readerEOF {
			p.finishLocked(nil)
		} else {
			p.finishLocked(ErrKilled)
		}
	}
	p.mu.Unlock()
	p.cleanup()
	return nil
}
