// Package pipe holds the in-memory pipes that connect one uploader to one
// downloader. Content is kept in RAM only and never logged.
package pipe

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// Errors returned by Store and Pipe. The server maps them to HTTP statuses:
// ErrTooManyActive/ErrNoMemory → 503, ErrNotFound → 404, ErrBusy → 409,
// ErrAlreadyStarted → 409, ErrNameTaken → 409, ErrTooLarge → 413.
var (
	ErrTooManyActive  = errors.New("too many active pipes")
	ErrNoMemory       = errors.New("memory limit reached")
	ErrNotFound       = errors.New("not found")
	ErrBusy           = errors.New("transfer in progress")
	ErrAlreadyStarted = errors.New("upload already started")
	ErrNameTaken      = errors.New("name already in use")
	ErrTooLarge       = errors.New("upload exceeds maximum size")
	ErrKilled         = errors.New("pipe closed")
	ErrExpired        = errors.New("transfer did not start within wait TTL")
	ErrIdle           = errors.New("no data moved within idle timeout")
)

// MinBuffer is the buffer used for declared sizes below it, unless MaxBuffer
// is smaller still.
const MinBuffer = 64 << 10

// SniffLen is the number of leading bytes used to detect the content type.
const SniffLen = 512

// Config sets the store limits.
type Config struct {
	MaxBuffer int64         // per-pipe buffer cap in bytes
	MaxActive int           // maximum live pipes (reserved, uploading, waiting or transferring)
	MaxMemory int64         // sum of all pipe buffer reservations
	MaxSize   int64         // maximum upload size in bytes; 0 = unlimited
	WaitTTL   time.Duration // time from Create until both a downloader and an upload must have started
	// IdleTimeout kills a transfer that has both sides attached when no bytes
	// move for this long; 0 disables it.
	IdleTimeout time.Duration
	IDLength    int // minimum ID length; grows automatically when crowded
}

// Info describes a pipe for HEAD responses.
type Info struct {
	Name    string // filename; "<id>" until the extension is known when no name was given
	Size    int64  // bytes received so far
	Total   int64  // total size once the upload has started and its length is known, else -1
	Claimed bool
}

// Meta is what a downloader needs to send response headers.
type Meta struct {
	Name        string // final filename, e.g. "ab12.txt" or the uploader-supplied name
	ContentType string // detected or derived from the name's extension, e.g. "text/plain; charset=utf-8", "image/png"
	Total       int64  // total size if known, else -1
}

// Store holds all live pipes, keyed by their path: "<id>" in the root
// namespace or "<ns>/<id>". Random IDs and chosen names share that key space.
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

// NewStore returns an empty store.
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

// Close kills all pipes and stops timers.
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

// Create allocates a pipe with a random ID in namespace ns ("" = root).
//
// name is the uploader-supplied filename ("" = derive "<id>.<ext>" from the
// sniffed content). declared is the expected size or -1 when unknown; it sets
// the buffer reservation to min(MaxBuffer, max(declared, MinBuffer)), or
// MaxBuffer when unknown. Returns ErrTooManyActive, ErrNoMemory or ErrTooLarge
// (declared > MaxSize). The WaitTTL timer starts here: if the pipe has not
// been both claimed and uploaded to in time, it is killed with ErrExpired.
func (s *Store) Create(ns, name string, declared int64) (*Pipe, error) {
	return s.create(ns, "", name, declared)
}

// CreateNamed allocates a pipe at the chosen path ns/id ("" ns = root), with
// id also as its filename. Returns ErrNameTaken while another live pipe holds
// that path; otherwise it behaves like Create.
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
		maxSize: s.cfg.MaxSize,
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
	key := pathKey(p.ns, p.id)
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

// Lookup finds a pipe by namespace and ID or name.
func (s *Store) Lookup(ns, id string) (*Pipe, error) {
	s.mu.Lock()
	p := s.pipes[pathKey(ns, id)]
	s.mu.Unlock()

	if p == nil || p.removedAtomic.Load() {
		return nil, ErrNotFound
	}
	return p, nil
}

// Stats reports the live pipe count and reserved buffer bytes.
func (s *Store) Stats() (active int, reserved int64) {
	s.mu.Lock()
	active = len(s.pipes)
	reserved = s.reserved
	s.mu.Unlock()
	return active, reserved
}

// Pipe is one transfer.
type Pipe struct {
	// Immutable after Create.
	store   *Store
	id      string
	ns      string
	random  bool // id was generated rather than chosen by the uploader
	token   string
	cap     int64
	maxSize int64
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

// ID returns the pipe's ID: a random ID, or the name chosen at CreateNamed.
func (p *Pipe) ID() string { return p.id }

// Random reports whether the ID was generated by Create.
func (p *Pipe) Random() bool { return p.random }

// Token returns the secret that authorizes Upload for a reserved pipe.
func (p *Pipe) Token() string { return p.token }

// Info returns a snapshot of the pipe's state.
func (p *Pipe) Info() Info {
	p.mu.Lock()
	info := p.infoLocked()
	p.mu.Unlock()
	return info
}

func (p *Pipe) infoLocked() Info {
	return Info{
		Name:    p.name,
		Size:    p.received,
		Total:   p.metaTotalLocked(),
		Claimed: p.claimed,
	}
}

// Done is closed when the pipe is killed or removed after a full transfer.
func (p *Pipe) Done() <-chan struct{} { return p.done }

// Err returns why the pipe was killed (ErrExpired, ErrKilled, ErrTooLarge, an
// uploader read error, ...), or nil while live or after a completed transfer.
func (p *Pipe) Err() error {
	p.mu.Lock()
	err := p.err
	p.mu.Unlock()
	return err
}

// Kill aborts the pipe: blocked Upload and Reader calls return, the pipe is
// removed from the store and its memory released. Safe to call repeatedly.
func (p *Pipe) Kill(err error) {
	if err == nil {
		err = ErrKilled
	}
	p.finish(err)
}

func (p *Pipe) finish(err error) {
	p.mu.Lock()
	p.finishLocked(err)
	p.mu.Unlock()

	p.store.remove(p)
	p.doneOnce.Do(func() { close(p.done) })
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

	p.store.remove(p)
	p.doneOnce.Do(func() { close(p.done) })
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

	p.store.remove(p)
	p.doneOnce.Do(func() { close(p.done) })
}

func (p *Pipe) broadcastLocked() {
	close(p.notify)
	p.notify = make(chan struct{})
}

func (p *Pipe) feedSniffLocked(data []byte) {
	if p.metaReady {
		return
	}
	need := SniffLen - len(p.sniff)
	if need > 0 {
		take := min(len(data), need)
		p.sniff = append(p.sniff, data[:take]...)
	}
	if len(p.sniff) >= SniffLen {
		p.finalizeMetaLocked()
	}
}

func (p *Pipe) finalizeMetaLocked() {
	if p.metaReady {
		return
	}
	ct := sniffContentType(p.sniff)
	p.contentType = ct
	if !p.hasName {
		p.name = p.id + extForContentType(ct)
	}
	p.metaReady = true
	p.sniff = nil
}

// Upload copies r into the pipe until EOF. Only the first call proceeds;
// later calls return ErrAlreadyStarted. size is the body's Content-Length or
// -1. When the buffer is full, Upload stops reading from r (backpressure)
// until the downloader drains it. Upload returns promptly with the pipe's
// error when the pipe is killed while it waits on the buffer; a Read blocked
// on the network is the caller's to interrupt (the server watches Done and
// sets a read deadline). A read error other than io.EOF, exceeding MaxSize,
// or ctx ending kills the pipe. On success the pipe stays in the store until
// a downloader has read everything or the WaitTTL expires.
func (p *Pipe) Upload(ctx context.Context, r io.Reader, size int64) (int64, error) {
	p.mu.Lock()
	if p.uploadStarted {
		p.mu.Unlock()
		return 0, ErrAlreadyStarted
	}
	if p.err != nil {
		err := p.err
		p.mu.Unlock()
		p.store.remove(p)
		return 0, err
	}
	if p.removed {
		p.mu.Unlock()
		p.store.remove(p)
		return 0, ErrKilled
	}
	p.uploadStarted = true
	if p.maxSize > 0 && size > p.maxSize {
		p.mu.Unlock()
		p.Kill(ErrTooLarge)
		return 0, p.Err()
	}
	// The upload's own length replaces the size declared at Create, which
	// may be absent or wrong for reserved pipes.
	p.total = size
	p.startTransferLocked()
	p.mu.Unlock()

	if err := ctx.Err(); err != nil {
		p.Kill(err)
		return 0, p.Err()
	}

	var scratch []byte
	var written int64

	for {
		p.mu.Lock()
		for {
			if p.err != nil {
				err := p.err
				p.mu.Unlock()
				p.store.remove(p)
				return written, err
			}
			if p.removed {
				p.mu.Unlock()
				p.store.remove(p)
				return written, ErrKilled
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
		if p.maxSize > 0 {
			// Read at most one byte past MaxSize so an oversize stream is caught immediately.
			if rest := p.maxSize - written; rest < toRead {
				toRead = rest + 1
			}
		}

		if scratch == nil {
			scratch = make([]byte, int(min(p.cap, defaultChunkSize)))
		}

		n, readErr := r.Read(scratch[:int(toRead)])
		if n > 0 && p.maxSize > 0 && written+int64(n) > p.maxSize {
			p.Kill(ErrTooLarge)
			return written, p.Err()
		}
		if readErr != nil && readErr != io.EOF {
			p.Kill(readErr)
			return written, p.Err()
		}

		p.mu.Lock()
		if p.err != nil {
			err := p.err
			p.mu.Unlock()
			p.store.remove(p)
			return written, err
		}
		if p.removed {
			p.mu.Unlock()
			p.store.remove(p)
			return written, ErrKilled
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

// Claim attaches the single downloader. Returns ErrBusy if a downloader is
// already attached and ErrNotFound if the pipe is gone. The WaitTTL timer
// stops once the pipe is claimed and its upload has started.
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

// Reader is the downloader's side of a pipe.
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

// Read reads buffered bytes, blocking until data arrives. Returns io.EOF after
// the upload completed and everything was read, or the pipe's error if it was
// killed.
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
		if p.buf.size > 0 {
			if len(b) == 0 {
				p.mu.Unlock()
				return 0, nil
			}
			n := p.buf.read(b)
			p.lastActive = time.Now()
			p.broadcastLocked()
			p.mu.Unlock()
			return n, nil
		}
		if p.uploadDone {
			p.readerEOF = true
			p.mu.Unlock()
			return 0, io.EOF
		}
		if len(b) == 0 {
			p.mu.Unlock()
			return 0, nil
		}
		ch := p.notify
		p.mu.Unlock()

		<-ch
		p.mu.Lock()
	}
}

// Close detaches the downloader. If the transfer did not reach io.EOF the pipe
// is killed with ErrKilled (no resume); otherwise it is removed from the store.
// Close may be called concurrently with a blocked Meta or Read and unblocks it.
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

	p.store.remove(p)
	p.doneOnce.Do(func() { close(p.done) })
	return nil
}
