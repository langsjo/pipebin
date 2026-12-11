package pipe

const defaultChunkSize = 64 << 10

type chunk struct {
	data []byte
	off  int
	next *chunk
}

// chunkBuf is a FIFO byte queue backed by lazily allocated chunks. Drained
// chunks go to a free list and are reused, so the set of chunks is fixed once
// the buffer has filled and refills never change chunk sizes or count.
type chunkBuf struct {
	head     *chunk
	tail     *chunk
	free     *chunk
	size     int64
	chunkCap int
	// limit is the buffer capacity. Allocation may reach limit+1 to hold the
	// one-byte EOF probe a full buffer allows.
	limit     int64
	allocated int64
}

func newChunkBuf(capacity int64) chunkBuf {
	c := int(min(capacity, defaultChunkSize))
	if c < 1 {
		c = 1
	}
	return chunkBuf{chunkCap: c, limit: capacity}
}

// held is the memory the queued data occupies: the unread bytes plus the
// head chunk's already-read prefix, which stays allocated until that chunk
// is dropped.
func (b *chunkBuf) held() int64 {
	if b.head == nil {
		return b.size
	}
	return b.size + int64(b.head.off)
}

// nextChunk returns an empty chunk, reusing a drained one when available. Callers
// keep held() within limit+1, so a fresh chunk always has room.
func (b *chunkBuf) nextChunk() *chunk {
	if c := b.free; c != nil {
		b.free = c.next
		c.next = nil
		return c
	}
	n := int64(b.chunkCap)
	if room := b.limit - b.allocated; room < n {
		n = room + 1
	}
	if n < 1 {
		panic("pipe: chunk buffer written past its limit")
	}
	b.allocated += n
	return &chunk{data: make([]byte, 0, n)}
}

func (b *chunkBuf) write(p []byte) {
	for len(p) > 0 {
		if b.tail == nil || len(b.tail.data) == cap(b.tail.data) {
			c := b.nextChunk()
			if b.tail == nil {
				b.head = c
				b.tail = c
			} else {
				b.tail.next = c
				b.tail = c
			}
		}
		free := cap(b.tail.data) - len(b.tail.data)
		n := min(len(p), free)
		b.tail.data = append(b.tail.data, p[:n]...)
		p = p[n:]
		b.size += int64(n)
	}
}

func (b *chunkBuf) read(p []byte) int {
	total := 0
	for len(p) > 0 && b.head != nil {
		c := b.head
		n := copy(p, c.data[c.off:])
		c.off += n
		p = p[n:]
		total += n
		b.size -= int64(n)
		if c.off == len(c.data) {
			c.off = 0
			c.data = c.data[:0]
			if c.next == nil {
				// The last chunk stays in place as the empty tail.
				break
			}
			b.head = c.next
			c.next = b.free
			b.free = c
		}
	}
	return total
}

func (b *chunkBuf) reset() {
	for _, list := range []*chunk{b.head, b.free} {
		for c := list; c != nil; {
			next := c.next
			c.data = nil
			c.next = nil
			c = next
		}
	}
	b.head = nil
	b.tail = nil
	b.free = nil
	b.size = 0
	b.allocated = 0
}
