// Package server implements the HTTP interface for pipebin.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"pipebin/internal/pipe"
)

// Config configures the HTTP server handler.
type Config struct {
	BaseURL         string
	TrustedProxies  []netip.Prefix
	UploadPasswords []string // empty = open
}

type server struct {
	cfg     Config
	base    string
	trusted []netip.Prefix
	store   *pipe.Store
	log     *slog.Logger
}

type requestLog struct {
	route    string
	id       string
	hasNS    bool
	bytes    int64
	bytesSet bool
}

// New returns an http.Handler serving pipebin backed by store.
func New(cfg Config, store *pipe.Store, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	trusted := make([]netip.Prefix, 0, len(cfg.TrustedProxies))
	for _, p := range cfg.TrustedProxies {
		if !p.IsValid() {
			continue
		}
		if p.Addr().Is4In6() && p.Bits() >= 96 {
			p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
		}
		trusted = append(trusted, p)
	}
	passwords := make([]string, len(cfg.UploadPasswords))
	copy(passwords, cfg.UploadPasswords)
	cfg.UploadPasswords = passwords

	return &server{
		cfg:     cfg,
		base:    strings.TrimRight(cfg.BaseURL, "/"),
		trusted: trusted,
		store:   store,
		log:     log,
	}
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	sw := &statusWriter{w: w, status: http.StatusOK}
	reqLog := &requestLog{}

	defer func() {
		n := sw.bytes
		if reqLog.bytesSet {
			n = reqLog.bytes
		}
		s.log.LogAttrs(context.Background(), slog.LevelInfo, "request",
			slog.String("method", r.Method),
			slog.String("route", reqLog.route),
			slog.String("id", reqLog.id),
			slog.Bool("ns", reqLog.hasNS),
			slog.Int64("bytes", n),
			slog.Duration("dur", time.Since(start)),
			slog.Int("status", sw.status),
			slog.String("ip", s.clientIP(r)),
		)
	}()

	// Before writing a response, net/http reads up to 256 KiB of an unread
	// HTTP/1 request body without a deadline of its own, so a client that
	// declares a body and never sends it would hold the connection. Uploads
	// clear this deadline before reading their body.
	if r.ProtoMajor == 1 && r.ContentLength != 0 {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(unreadBodyTimeout))
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPost:
	default:
		sw.Header().Set("Allow", "GET, HEAD, PUT, POST")
		writeError(sw, r, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	// Without a configured base URL, links and the page's shell commands embed
	// the Host header; limiting it to hostname, IP literal and port characters
	// keeps it inert inside those commands.
	if s.base == "" && !validLinkHost(r.Host) {
		writeError(sw, r, http.StatusBadRequest, "invalid host")
		return
	}

	segs, trailingSlash, hasEmpty, err := parsePath(r.URL.EscapedPath())
	if err != nil {
		writeError(sw, r, http.StatusBadRequest, "invalid path")
		return
	}
	// Clients and proxies resolve "." and ".." (also as %2E) as dot-segments,
	// so they cannot be namespaces.
	if len(segs) > 0 && (segs[0] == "." || segs[0] == "..") {
		writeError(sw, r, http.StatusBadRequest, "invalid password")
		return
	}
	q := r.URL.Query()

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		if hasEmpty {
			writeError(sw, r, http.StatusNotFound, "not found")
			return
		}
		switch {
		case len(segs) == 0:
			if q.Has("reserve") {
				reqLog.route = "reserve"
				sw.Header().Set("Allow", "POST")
				writeError(sw, r, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			if q.Has("list") {
				reqLog.route = "list"
				writeError(sw, r, http.StatusNotFound, "not found")
				return
			}
			reqLog.route = "page"
			s.handlePage(sw, r, "")

		case len(segs) == 1 && trailingSlash:
			reqLog.hasNS = true
			if q.Has("reserve") {
				reqLog.route = "reserve"
				sw.Header().Set("Allow", "POST")
				writeError(sw, r, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			if q.Has("list") {
				reqLog.route = "list"
				s.handleList(sw, r, segs[0])
				return
			}
			reqLog.route = "page"
			s.handlePage(sw, r, segs[0])

		case len(segs) == 1 && !trailingSlash:
			if r.Method == http.MethodHead {
				reqLog.route = "head"
				s.handleHead(sw, r, "", segs[0], reqLog)
				return
			}
			reqLog.route = "download"
			s.handleDownload(sw, r, "", segs[0], reqLog)

		case len(segs) == 2 && !trailingSlash:
			reqLog.hasNS = true
			if r.Method == http.MethodHead {
				reqLog.route = "head"
				s.handleHead(sw, r, segs[0], segs[1], reqLog)
				return
			}
			reqLog.route = "download"
			s.handleDownload(sw, r, segs[0], segs[1], reqLog)

		default:
			writeError(sw, r, http.StatusNotFound, "not found")
		}

	case http.MethodPut, http.MethodPost:
		if len(segs) > 0 && segs[0] == "" {
			writeError(sw, r, http.StatusNotFound, "not found")
			return
		}
		ns := ""
		if len(segs) > 0 {
			ns = segs[0]
			reqLog.hasNS = true
		}

		switch {
		case q.Has("reserve"):
			reqLog.route = "reserve"
			if r.Method != http.MethodPost {
				sw.Header().Set("Allow", "POST")
				writeError(sw, r, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			if len(segs) > 1 {
				writeError(sw, r, http.StatusNotFound, "not found")
				return
			}
			s.handleReserve(sw, r, ns, q, reqLog)

		case q.Has("id"):
			reqLog.route = "upload"
			s.handleReservedUpload(sw, r, ns, q, reqLog)

		default:
			reqLog.route = "upload"
			s.handleDirectUpload(sw, r, ns, reqLog)
		}
	}
}

// parsePath splits an escaped URL path on "/" before unescaping each segment,
// keeping percent-encoded slashes (%2F) inside a single segment.
func parsePath(escaped string) (segs []string, trailingSlash bool, hasEmpty bool, err error) {
	if escaped == "" || escaped == "/" {
		return nil, true, false, nil
	}
	trimmed := strings.TrimPrefix(escaped, "/")
	parts := strings.Split(trimmed, "/")
	if parts[len(parts)-1] == "" {
		trailingSlash = true
		parts = parts[:len(parts)-1]
	}
	segs = make([]string, len(parts))
	for i, part := range parts {
		if part == "" {
			hasEmpty = true
			continue
		}
		u, err := url.PathUnescape(part)
		if err != nil {
			return nil, false, false, err
		}
		segs[i] = u
	}
	return segs, trailingSlash, hasEmpty, nil
}

func (s *server) uploadAllowed(ns string) bool {
	if len(s.cfg.UploadPasswords) == 0 {
		return true
	}
	if ns == "" {
		return false
	}
	// Digests keep the comparison time independent of the passwords' lengths.
	nsSum := sha256.Sum256([]byte(ns))
	allowed := false
	for _, pw := range s.cfg.UploadPasswords {
		pwSum := sha256.Sum256([]byte(pw))
		if subtle.ConstantTimeCompare(nsSum[:], pwSum[:]) == 1 {
			allowed = true
		}
	}
	return allowed
}

func (s *server) baseURL(r *http.Request) string {
	if s.base != "" {
		return s.base
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	} else if peer, ok := parseIP(r.RemoteAddr); ok && s.isTrusted(peer) {
		if xfp := r.Header.Get("X-Forwarded-Proto"); xfp != "" {
			if i := strings.IndexByte(xfp, ','); i >= 0 {
				xfp = xfp[:i]
			}
			switch strings.ToLower(strings.TrimSpace(xfp)) {
			case "https":
				scheme = "https"
			case "http":
				scheme = "http"
			}
		}
	}
	return scheme + "://" + r.Host
}

func validLinkHost(host string) bool {
	for i := 0; i < len(host); i++ {
		c := host[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case c == '.', c == '-', c == '_', c == ':', c == '[', c == ']':
		default:
			return false
		}
	}
	return true
}

func (s *server) pipeLink(r *http.Request, ns, id string) string {
	base := s.baseURL(r)
	if ns == "" {
		return base + "/" + id
	}
	return base + "/" + url.PathEscape(ns) + "/" + id
}

func (s *server) clientIP(r *http.Request) string {
	peer, ok := parseIP(r.RemoteAddr)
	if !ok {
		return r.RemoteAddr
	}
	if !s.isTrusted(peer) {
		return peer.String()
	}

	var addrs []netip.Addr
	for _, hdr := range r.Header.Values("X-Forwarded-For") {
		for _, part := range strings.Split(hdr, ",") {
			if addr, ok := parseIP(part); ok {
				addrs = append(addrs, addr)
			}
		}
	}
	if len(addrs) == 0 {
		return peer.String()
	}
	for i := len(addrs) - 1; i >= 0; i-- {
		if !s.isTrusted(addrs[i]) {
			return addrs[i].String()
		}
	}
	return addrs[0].String()
}

func (s *server) isTrusted(addr netip.Addr) bool {
	addr = addr.Unmap()
	for _, p := range s.trusted {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func parseIP(raw string) (netip.Addr, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return netip.Addr{}, false
	}
	if ap, err := netip.ParseAddrPort(raw); err == nil {
		return ap.Addr().Unmap(), true
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		if addr, err := netip.ParseAddr(host); err == nil {
			return addr.Unmap(), true
		}
	}
	if addr, err := netip.ParseAddr(raw); err == nil {
		return addr.Unmap(), true
	}
	return netip.Addr{}, false
}

func writeError(w http.ResponseWriter, r *http.Request, code int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(msg)+1))
	w.WriteHeader(code)
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, msg+"\n")
	}
	drainRejectedBody(w, r)
}

type statusWriter struct {
	w           http.ResponseWriter
	status      int
	bytes       int64
	wroteHeader bool
}

func (sw *statusWriter) Header() http.Header {
	return sw.w.Header()
}

func (sw *statusWriter) WriteHeader(code int) {
	if code >= 100 && code <= 199 {
		sw.w.WriteHeader(code)
		return
	}
	if !sw.wroteHeader {
		sw.status = code
		sw.wroteHeader = true
	}
	sw.w.WriteHeader(code)
}

func (sw *statusWriter) Write(p []byte) (int, error) {
	if !sw.wroteHeader {
		sw.status = http.StatusOK
		sw.wroteHeader = true
	}
	n, err := sw.w.Write(p)
	sw.bytes += int64(n)
	return n, err
}

func (sw *statusWriter) Unwrap() http.ResponseWriter {
	return sw.w
}

// unreadBodyTimeout bounds how long an HTTP/1 request body that no handler
// reads may take to arrive.
var unreadBodyTimeout = 10 * time.Second

// Rejected HTTP/2 request bodies are read up to this many bytes, or for at
// most rejectedDrainTime, after the error response.
const (
	maxRejectedDrain  = 1 << 20
	rejectedDrainTime = 2 * time.Second
)

// drainRejectedBody flushes the error response and then reads the unread
// HTTP/2 request body. Ending an HTTP/2 stream while the peer is still sending
// makes Go reset the stream, and nginx's HTTP/2 upstream treats that reset as
// an upstream failure and drops a response it has not forwarded yet, so the
// client would get an empty reply instead of the status. HTTP/1.1 bodies are
// handled by net/http.
func drainRejectedBody(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor < 2 || r.Body == nil || r.Body == http.NoBody {
		return
	}
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	_ = rc.SetReadDeadline(time.Now().Add(rejectedDrainTime))
	_, _ = io.CopyN(io.Discard, r.Body, maxRejectedDrain)
	_ = rc.SetReadDeadline(time.Time{})
}
