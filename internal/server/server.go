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
	"sync"
	"time"

	"pipebin/internal/pipe"
)

type Config struct {
	BaseURL         string
	TrustedProxies  []netip.Prefix
	UploadPasswords []string
}

type server struct {
	base      string
	trusted   []netip.Prefix
	passwords [][sha256.Size]byte
	store     *pipe.Store
	log       *slog.Logger

	chunksMu sync.Mutex
	chunks   map[*pipe.Pipe]*chunkUpload
}

// requestLog collects metadata for the request log line. Chosen names and
// namespaces can be secrets, so only random IDs are recorded.
type requestLog struct {
	route string
	id    string
	hasNS bool
	named bool
	bytes int64 // >= 0 overrides statusWriter.bytes (for uploads)
}

func (l *requestLog) setPipe(p *pipe.Pipe) {
	l.named = !p.Random()
	if p.Random() {
		l.id = p.ID()
	}
}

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
	passwords := make([][sha256.Size]byte, len(cfg.UploadPasswords))
	for i, pw := range cfg.UploadPasswords {
		passwords[i] = sha256.Sum256([]byte(pw))
	}

	return &server{
		base:      strings.TrimRight(cfg.BaseURL, "/"),
		trusted:   trusted,
		passwords: passwords,
		store:     store,
		log:       log,
		chunks:    make(map[*pipe.Pipe]*chunkUpload),
	}
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	sw := &statusWriter{w: w, status: http.StatusOK}
	reqLog := &requestLog{bytes: -1}

	defer func() {
		n := sw.bytes
		if reqLog.bytes >= 0 {
			n = reqLog.bytes
		}
		s.log.LogAttrs(context.Background(), slog.LevelInfo, "request",
			slog.String("method", r.Method),
			slog.String("route", reqLog.route),
			slog.String("id", reqLog.id),
			slog.Bool("ns", reqLog.hasNS),
			slog.Bool("named", reqLog.named),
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

	t, ok := parseTarget(r.URL.EscapedPath())
	if !ok {
		writeError(sw, r, http.StatusBadRequest, "invalid path: use /, /<name>, /<password>/ or /<password>/<name>, with 1-128 letters, digits and . _ ~ - per part, other than . and ..")
		return
	}
	reqLog.hasNS = t.ns != ""
	reqLog.named = t.name != ""
	q := r.URL.Query()

	if q.Has("reserve") {
		reqLog.route = "reserve"
		if r.Method != http.MethodPost {
			sw.Header().Set("Allow", "POST")
			writeError(sw, r, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		if !s.uploadAllowed(t.ns) {
			writeError(sw, r, http.StatusForbidden, "upload password required")
			return
		}
		s.handleReserve(sw, r, t, q, reqLog)
		return
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		switch {
		case t.ns == "" && t.name == "":
			reqLog.route = "page"
			s.handlePage(sw, r)
		case t.name == "":
			// Namespaces have no page and no listing.
			reqLog.route = "download"
			if r.Method == http.MethodHead {
				reqLog.route = "head"
			}
			writeNotFound(sw, r)
		case r.Method == http.MethodHead:
			reqLog.route = "head"
			s.handleHead(sw, r, t, reqLog)
		default:
			reqLog.route = "download"
			s.handleDownload(sw, r, t, reqLog)
		}

	case http.MethodPut, http.MethodPost:
		reqLog.route = "upload"
		if !s.uploadAllowed(t.ns) {
			writeError(sw, r, http.StatusForbidden, "upload password required")
			return
		}
		switch {
		case q.Has("token") && q.Has("offset"):
			reqLog.route = "chunk"
			s.handleChunk(sw, r, t, q, reqLog)
		case q.Has("token"):
			s.handleReservedUpload(sw, r, t, q, reqLog)
		default:
			s.handleDirectUpload(sw, r, t, reqLog)
		}
	}
}

// target is a parsed request path: "/" (root), "/<name>", "/<ns>/" or
// "/<ns>/<name>". Uploads to a path ending in "/" get a random ID.
type target struct {
	ns   string // "" for the root
	name string // "" when the path ends in "/"
}

const maxSegmentBytes = 128

func parseTarget(escaped string) (target, bool) {
	if escaped == "" || escaped == "/" {
		return target{}, true
	}
	trimmed, ok := strings.CutPrefix(escaped, "/")
	if !ok {
		return target{}, false
	}
	parts := strings.Split(trimmed, "/")
	trailingSlash := parts[len(parts)-1] == ""
	if trailingSlash {
		parts = parts[:len(parts)-1]
	}
	if len(parts) > 2 || (len(parts) == 2 && trailingSlash) {
		return target{}, false
	}
	for i, part := range parts {
		u, err := url.PathUnescape(part)
		if err != nil || !ValidPathSegment(u) {
			return target{}, false
		}
		parts[i] = u
	}
	switch {
	case len(parts) == 2:
		return target{ns: parts[0], name: parts[1]}, true
	case trailingSlash:
		return target{ns: parts[0]}, true
	default:
		return target{name: parts[0]}, true
	}
}

// ValidPathSegment reports whether s can be a namespace or a name: 1 to 128
// bytes of ASCII letters, digits, '.', '_', '~' and '-', and not "." or "..".
// The set needs no escaping in URLs, shells or HTML.
func ValidPathSegment(s string) bool {
	if s == "" || len(s) > maxSegmentBytes || s == "." || s == ".." {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case c == '.', c == '_', c == '~', c == '-':
		default:
			return false
		}
	}
	return true
}

func (s *server) uploadAllowed(ns string) bool {
	if len(s.passwords) == 0 {
		return true
	}
	if ns == "" {
		return false
	}
	// Digests keep the comparison time independent of the passwords' lengths.
	nsSum := sha256.Sum256([]byte(ns))
	allowed := false
	for i := range s.passwords {
		if subtle.ConstantTimeCompare(nsSum[:], s.passwords[i][:]) == 1 {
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
		xfp, _, _ := strings.Cut(r.Header.Get("X-Forwarded-Proto"), ",")
		if strings.EqualFold(strings.TrimSpace(xfp), "https") {
			scheme = "https"
		}
	}
	return scheme + "://" + r.Host
}

func validLinkHost(host string) bool {
	if host == "" {
		return false
	}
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

func (s *server) pipeLink(r *http.Request, p *pipe.Pipe) string {
	return s.baseURL(r) + "/" + p.Path()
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
	if ap, err := netip.ParseAddrPort(raw); err == nil {
		return ap.Addr().Unmap(), true
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		raw = host
	}
	if addr, err := netip.ParseAddr(raw); err == nil {
		return addr.Unmap(), true
	}
	return netip.Addr{}, false
}

func writeError(w http.ResponseWriter, r *http.Request, code int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(msg)+1))
	w.WriteHeader(code)
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, msg+"\n")
	}
	drainUnreadBody(w, r)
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

// Unread HTTP/2 request bodies are read up to this many bytes, or for at
// most rejectedDrainTime, after the response.
const (
	maxRejectedDrain  = 1 << 20
	rejectedDrainTime = 2 * time.Second
)

// drainUnreadBody flushes the response and then reads the rest of the
// HTTP/2 request body, including the end of an empty one, which nginx may send
// in a separate frame. Ending an HTTP/2 stream before the peer has ended it
// makes Go reset the stream, and nginx's HTTP/2 upstream treats that reset as
// an upstream failure and drops a response it has not forwarded yet, so the
// client would get an empty reply instead of the status. HTTP/1.1 bodies are
// handled by net/http.
func drainUnreadBody(w http.ResponseWriter, r *http.Request) {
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
