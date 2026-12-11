package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"pipebin/internal/pipe"
)

// The web page uploads in chunks so that no request waits long with its body
// unsent: browsers abort a connection whose send window stays closed for a
// while (Firefox: network.tcp.user_timeout, 30 s). A chunk is only sent when
// the pipe has room for all of it, so reading it never waits for a downloader.
// While the buffer is full the page sends empty requests with want=<bytes>,
// which the server holds until that much room is free or chunkHold passes.
const maxChunkBytes = 32 << 20

var chunkHold = 20 * time.Second

// chunkUpload feeds a pipe's single Upload from a sequence of chunk requests.
type chunkUpload struct {
	sem     chan struct{} // held by the request currently writing or waiting
	total   int64
	offset  int64 // bytes accepted; guarded by sem
	pw      *io.PipeWriter
	started chan struct{} // closed when Upload first reads, after its checks pass
	done    chan struct{} // closed when Upload returns
	err     error         // Upload's result, set before done closes
}

type chunkState struct {
	Offset int64 `json:"offset"`
	Room   int64 `json:"room"`
}

// chunkSize is at most half the buffer, so the next chunk can be sent while
// the downloader still reads the previous one.
func chunkSize(p *pipe.Pipe) int64 { return min(maxChunkBytes, p.Cap()/2) }

// chunkUploadFor returns the pipe's chunk upload, starting its Upload on the
// first call.
func (s *server) chunkUploadFor(p *pipe.Pipe, total int64) *chunkUpload {
	s.chunksMu.Lock()
	defer s.chunksMu.Unlock()
	if cu, ok := s.chunks[p]; ok {
		return cu
	}
	pr, pw := io.Pipe()
	cu := &chunkUpload{sem: make(chan struct{}, 1), total: total, pw: pw, started: make(chan struct{}), done: make(chan struct{})}
	s.chunks[p] = cu
	var once sync.Once
	r := readerFunc(func(b []byte) (int, error) {
		once.Do(func() { close(cu.started) })
		return pr.Read(b)
	})
	go func() {
		_, cu.err = p.Upload(context.Background(), r, total)
		_ = pr.CloseWithError(cmpErr(cu.err, io.ErrClosedPipe))
		close(cu.done)
	}()
	go func() {
		<-p.Done()
		// Unblocks an Upload waiting for the next chunk once the pipe is gone.
		_ = pr.CloseWithError(pipe.ErrKilled)
		s.chunksMu.Lock()
		delete(s.chunks, p)
		s.chunksMu.Unlock()
	}()
	return cu
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(b []byte) (int, error) { return f(b) }

func cmpErr(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}

// handleChunk serves PUT <link>?token=&total=&offset=[&want=] with a body of at
// most chunkSize bytes starting at offset. An empty body waits for want bytes
// of room. The reply is the accepted offset and the current room as JSON; a
// request for the wrong offset gets 409 with the same JSON.
func (s *server) handleChunk(w http.ResponseWriter, r *http.Request, t target, q url.Values, reqLog *requestLog) {
	p := s.reservedPipe(w, r, t, q, reqLog)
	if p == nil {
		return
	}
	total, err1 := strconv.ParseInt(q.Get("total"), 10, 64)
	offset, err2 := strconv.ParseInt(q.Get("offset"), 10, 64)
	want, err3 := int64(0), error(nil)
	if q.Has("want") {
		want, err3 = strconv.ParseInt(q.Get("want"), 10, 64)
	}
	n := r.ContentLength
	switch {
	case errors.Join(err1, err2, err3) != nil || total < 0 || offset < 0 || want < 0:
		writeError(w, r, http.StatusBadRequest, "invalid chunk parameters")
		return
	case n < 0 || n > chunkSize(p) || offset > total || n > total-offset:
		writeError(w, r, http.StatusBadRequest, "invalid chunk size")
		return
	}
	cu := s.chunkUploadFor(p, total)
	if cu.total != total {
		writeError(w, r, http.StatusBadRequest, "total size does not match upload")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), chunkHold)
	defer cancel()
	select {
	case cu.sem <- struct{}{}:
		defer func() { <-cu.sem }()
	case <-ctx.Done():
		writeError(w, r, http.StatusServiceUnavailable, "upload busy")
		return
	}
	// Upload rejects a total over MaxSize or a pipe a plain upload already
	// started before its first read; report that instead of the room.
	select {
	case <-cu.started:
	case <-cu.done:
	}
	select {
	case <-cu.done:
		if cu.err != nil || cu.offset != total {
			writePipeError(w, r, cmpErr(cu.err, pipe.ErrKilled), http.StatusBadRequest, "upload failed")
			return
		}
	default:
	}
	if offset != cu.offset {
		writeChunkState(w, r, http.StatusConflict, cu.offset, p)
		return
	}

	need := n
	if n == 0 {
		need = min(want, chunkSize(p))
	}
	room, err := p.WaitRoom(ctx, need)
	if err != nil {
		writePipeError(w, r, err, http.StatusBadRequest, "upload failed")
		return
	}
	if room < n {
		writeChunkState(w, r, http.StatusConflict, cu.offset, p)
		return
	}

	if n > 0 {
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Time{})
		stop := interruptOnDone(p, rc)
		written, err := io.CopyN(cu.pw, r.Body, n)
		stop()
		cu.offset += written
		reqLog.bytes = written
		if err == nil {
			// The pipe writer returns once Upload has read the bytes; the
			// reported room must include them.
			err = p.WaitReceived(cu.offset)
		}
		if err != nil {
			if r.ProtoMajor == 1 {
				_ = rc.SetReadDeadline(time.Now())
			}
			if p.Err() != nil {
				err = p.Err()
			}
			writePipeError(w, r, err, http.StatusBadRequest, "upload failed")
			return
		}
	}
	if cu.offset == total {
		_ = cu.pw.Close()
		<-cu.done
		if cu.err != nil {
			writePipeError(w, r, cu.err, http.StatusBadRequest, "upload failed")
			return
		}
	}
	writeChunkState(w, r, http.StatusOK, cu.offset, p)
}

func writeChunkState(w http.ResponseWriter, r *http.Request, code int, offset int64, p *pipe.Pipe) {
	body, _ := json.Marshal(chunkState{Offset: offset, Room: p.Room()})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_, _ = w.Write(body)
	drainUnreadBody(w, r)
}
