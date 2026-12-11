package pipe

const defaultChunkSize = 64 << 10

type chunk struct {
	data []byte
	off  int
	next *chunk
}

// chunkBuf is a FIFO byte queue backed by lazily allocated fixed-capacity chunks.
type chunkBuf struct {
	head     *chunk
	tail     *chunk
	size     int64
	chunkCap int
}

func newChunkBuf(capacity int64) chunkBuf {
	c := int(min(capacity, defaultChunkSize))
	if c < 1 {
		c = 1
	}
	return chunkBuf{chunkCap: c}
}

func (b *chunkBuf) write(p []byte) {
	for len(p) > 0 {
		if b.tail == nil || len(b.tail.data) == cap(b.tail.data) {
			c := &chunk{data: make([]byte, 0, b.chunkCap)}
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
			if c.next != nil {
				b.head = c.next
				c.data = nil
				c.next = nil
			} else {
				// Keep a single chunk to avoid reallocating on every small read/write cycle;
				// reset() drops it when the pipe finishes.
				c.off = 0
				c.data = c.data[:0]
				break
			}
		}
	}
	return total
}

func (b *chunkBuf) reset() {
	for c := b.head; c != nil; {
		next := c.next
		c.data = nil
		c.next = nil
		c = next
	}
	b.head = nil
	b.tail = nil
	b.size = 0
}
