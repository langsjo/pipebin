// Package server implements the HTTP interface for pipebin.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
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

// requestLog collects metadata for the request log line. Chosen names and
// namespaces can be secrets, so only random IDs are recorded.
type requestLog struct {
	route    string
	id       string
	hasNS    bool
	named    bool
	bytes    int64
	bytesSet bool
}

// setPipe records the pipe a request resolved to.
func (l *requestLog) setPipe(p *pipe.Pipe) {
	l.named = !p.Random()
	if p.Random() {
		l.id = p.ID()
	}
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

	t, err := parseTarget(r.URL.EscapedPath())
	if err != nil {
		writeError(sw, r, http.StatusBadRequest, "invalid path: use /, /<name>, /<password>/ or /<password>/<name>, with 1-128 letters, digits and . _ ~ - per part, other than . and ..")
		return
	}
	reqLog.hasNS = t.ns != ""
	reqLog.named = t.name != ""
	q := r.URL.Query()

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		switch {
		case q.Has("reserve"):
			reqLog.route = "reserve"
			sw.Header().Set("Allow", "POST")
			writeError(sw, r, http.StatusMethodNotAllowed, "method not allowed")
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
		switch {
		case q.Has("reserve"):
			reqLog.route = "reserve"
			if r.Method != http.MethodPost {
				sw.Header().Set("Allow", "POST")
				writeError(sw, r, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			s.handleReserve(sw, r, t, q, reqLog)

		case q.Has("token"):
			reqLog.route = "upload"
			s.handleReservedUpload(sw, r, t, q, reqLog)

		default:
			reqLog.route = "upload"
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

var errInvalidPath = errors.New("invalid path")

// parseTarget parses an escaped URL path into a target. Deeper paths, empty
// segments and segments that fail ValidPathSegment are errInvalidPath.
func parseTarget(escaped string) (target, error) {
	if escaped == "" || escaped == "/" {
		return target{}, nil
	}
	trimmed, ok := strings.CutPrefix(escaped, "/")
	if !ok {
		return target{}, errInvalidPath
	}
	parts := strings.Split(trimmed, "/")
	trailingSlash := parts[len(parts)-1] == ""
	if trailingSlash {
		parts = parts[:len(parts)-1]
	}
	if len(parts) > 2 || (len(parts) == 2 && trailingSlash) {
		return target{}, errInvalidPath
	}
	for i, part := range parts {
		u, err := url.PathUnescape(part)
		if err != nil || !ValidPathSegment(u) {
			return target{}, errInvalidPath
		}
		parts[i] = u
	}
	switch {
	case len(parts) == 2:
		return target{ns: parts[0], name: parts[1]}, nil
	case trailingSlash:
		return target{ns: parts[0]}, nil
	default:
		return target{name: parts[0]}, nil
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

func (s *server) pipeLink(r *http.Request, ns, id string) string {
	return s.baseURL(r) + "/" + pathKey(ns, id)
}

func pathKey(ns, id string) string {
	if ns == "" {
		return id
	}
	return ns + "/" + id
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
	w.Header().Set("Cache-Control", "no-store")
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
