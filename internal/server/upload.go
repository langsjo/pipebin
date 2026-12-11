package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"pipebin/internal/pipe"
)

const maxFilenameBytes = 200

type reserveResponse struct {
	ID    string `json:"id"`
	URL   string `json:"url"`
	Token string `json:"token"`
}

// createPipe creates the pipe for an upload to t: at the chosen name, or with a
// random ID and the given filename when t has no name.
func (s *server) createPipe(t target, filename string, declared int64) (*pipe.Pipe, error) {
	if t.name != "" {
		return s.store.CreateNamed(t.ns, t.name, declared)
	}
	return s.store.Create(t.ns, filename, declared)
}

func (s *server) handleDirectUpload(w http.ResponseWriter, r *http.Request, t target, reqLog *requestLog) {
	if !s.uploadAllowed(t.ns) {
		writeError(w, r, http.StatusForbidden, "upload password required")
		return
	}

	declared := r.ContentLength
	if declared < 0 {
		declared = -1
	}

	p, err := s.createPipe(t, "", declared)
	if err != nil {
		code, msg := pipeErrStatus(err)
		writeError(w, r, code, msg)
		return
	}
	reqLog.setPipe(p)
	link := s.pipeLink(r, t.ns, p.ID())

	// Enable full-duplex and emit 100 Continue on HTTP/1.1 before writing the
	// 200 link so net/http keeps reading the request body. Skip 100 Continue
	// when EnableFullDuplex is unsupported (e.g. ResponseRecorder).
	rc := http.NewResponseController(w)
	fullDuplex := rc.EnableFullDuplex() == nil
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if r.ProtoMajor == 1 && r.ProtoMinor >= 1 && fullDuplex {
		w.WriteHeader(http.StatusContinue)
	}
	w.WriteHeader(http.StatusOK)
	if _, werr := io.WriteString(w, link+"\n"); werr != nil {
		p.Kill(werr)
		panic(http.ErrAbortHandler)
	}
	_ = rc.Flush()

	n, err := uploadWithDeadlineWatch(r, p, rc, declared)
	reqLog.bytes = n
	reqLog.bytesSet = true
	if err != nil {
		p.Kill(err)
		panic(http.ErrAbortHandler)
	}
}

func (s *server) handleReserve(w http.ResponseWriter, r *http.Request, t target, q url.Values, reqLog *requestLog) {
	if !s.uploadAllowed(t.ns) {
		writeError(w, r, http.StatusForbidden, "upload password required")
		return
	}

	declared := int64(-1)
	if rawSize := strings.TrimSpace(q.Get("size")); rawSize != "" {
		v, err := strconv.ParseInt(rawSize, 10, 64)
		if err != nil || v < -1 {
			writeError(w, r, http.StatusBadRequest, "invalid size")
			return
		}
		declared = v
	}

	p, err := s.createPipe(t, sanitizeFilename(q.Get("name")), declared)
	if err != nil {
		code, msg := pipeErrStatus(err)
		writeError(w, r, code, msg)
		return
	}
	reqLog.setPipe(p)

	body, err := json.Marshal(reserveResponse{
		ID:    p.ID(),
		URL:   s.pipeLink(r, t.ns, p.ID()),
		Token: p.Token(),
	})
	if err != nil {
		p.Kill(err)
		writeError(w, r, http.StatusInternalServerError, "encode response")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// handleReservedUpload uploads the body into the reserved pipe at t's path.
func (s *server) handleReservedUpload(w http.ResponseWriter, r *http.Request, t target, q url.Values, reqLog *requestLog) {
	if !s.uploadAllowed(t.ns) {
		writeError(w, r, http.StatusForbidden, "upload password required")
		return
	}
	if t.name == "" {
		writeError(w, r, http.StatusBadRequest, "missing name")
		return
	}
	token := q.Get("token")

	p, err := s.store.Lookup(t.ns, t.name)
	if err != nil {
		code, msg := pipeErrStatus(err)
		writeError(w, r, code, msg)
		return
	}
	reqLog.setPipe(p)

	if subtle.ConstantTimeCompare([]byte(token), []byte(p.Token())) != 1 {
		writeError(w, r, http.StatusForbidden, "bad upload token")
		return
	}

	declared := r.ContentLength
	if declared < 0 {
		declared = -1
	}

	rc := http.NewResponseController(w)
	n, err := uploadWithDeadlineWatch(r, p, rc, declared)
	reqLog.bytes = n
	reqLog.bytesSet = true
	if err != nil {
		code, msg := pipeErrStatus(err)
		writeError(w, r, code, msg)
		return
	}

	link := s.pipeLink(r, t.ns, p.ID())
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, link+"\n")
}

// uploadWithDeadlineWatch runs p.Upload while interrupting any blocked network
// Read on r.Body if the pipe ends (e.g. TTL expiry or downloader disconnect).
func uploadWithDeadlineWatch(r *http.Request, p *pipe.Pipe, rc *http.ResponseController, declared int64) (int64, error) {
	_ = rc.SetReadDeadline(time.Time{})
	uploadDone := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-p.Done():
			_ = rc.SetReadDeadline(time.Now())
		case <-uploadDone:
		}
	}()

	n, err := p.Upload(r.Context(), r.Body, declared)
	close(uploadDone)
	<-watchDone
	switch {
	case err == nil:
		_ = rc.SetReadDeadline(time.Time{})
	case r.ProtoMajor == 1:
		// The rest of the body is not needed. Without a deadline, net/http
		// would wait for it before writing the error response.
		_ = rc.SetReadDeadline(time.Now())
	}
	return n, err
}

func pipeErrStatus(err error) (int, string) {
	switch {
	case errors.Is(err, pipe.ErrTooManyActive), errors.Is(err, pipe.ErrNoMemory):
		return http.StatusServiceUnavailable, err.Error()
	case errors.Is(err, pipe.ErrNotFound):
		return http.StatusNotFound, err.Error()
	case errors.Is(err, pipe.ErrBusy), errors.Is(err, pipe.ErrAlreadyStarted), errors.Is(err, pipe.ErrNameTaken):
		return http.StatusConflict, err.Error()
	case errors.Is(err, pipe.ErrTooLarge):
		return http.StatusRequestEntityTooLarge, err.Error()
	case errors.Is(err, pipe.ErrExpired), errors.Is(err, pipe.ErrIdle), errors.Is(err, pipe.ErrKilled):
		return http.StatusGone, err.Error()
	default:
		return http.StatusBadRequest, "upload failed"
	}
}

// sanitizeFilename strips directory components, control characters,
// bidirectional formatting characters (which can disguise an extension),
// slashes, surrounding whitespace, and limits the result to 200 UTF-8 bytes.
func sanitizeFilename(raw string) string {
	if raw == "" {
		return ""
	}
	if i := strings.LastIndexAny(raw, "/\\"); i >= 0 {
		raw = raw[i+1:]
	}
	raw = strings.ToValidUTF8(raw, "")

	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r == '/' || r == '\\' || r < 0x20 || r == 0x7f || unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
			continue
		}
		b.WriteRune(r)
	}
	s := strings.TrimSpace(b.String())
	if s == "" || s == "." || s == ".." {
		return ""
	}
	if len(s) <= maxFilenameBytes {
		return s
	}

	ext := path.Ext(s)
	if len(ext) > 0 && len(ext) < maxFilenameBytes && len(ext) < len(s) {
		stem := truncateUTF8(s[:len(s)-len(ext)], maxFilenameBytes-len(ext))
		s = strings.TrimSpace(stem) + ext
	} else {
		s = strings.TrimSpace(truncateUTF8(s, maxFilenameBytes))
	}
	if s == "" || s == "." || s == ".." {
		return ""
	}
	return s
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := 0
	for _, r := range s {
		rl := utf8.RuneLen(r)
		if n+rl > maxBytes {
			break
		}
		n += rl
	}
	return s[:n]
}
