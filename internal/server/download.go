package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"pipebin/internal/pipe"
)

const downloadCSP = "sandbox; default-src 'none'; img-src data:; style-src 'unsafe-inline'"

// botUserAgents lists lowercase substrings of link-preview fetchers, rejected
// before Claim so pasting a link into a chat does not consume the pipe. Tokens
// are specific to the preview fetchers: in-app browsers of the same apps
// (LINE, Snapchat, Teams, ...) send different User-Agents and must still work.
// iMessage previews identify as "facebookexternalhit ... Twitterbot", Signal
// previews as "WhatsApp".
var botUserAgents = []string{
	"slackbot",
	"slack-imgproxy",
	"discordbot",
	"telegrambot",
	"whatsapp/",
	"facebookexternalhit",
	"facebot",
	"twitterbot",
	"linkedinbot",
	"skypeuripreview",
	"line-poker",
	"snap url preview",
	"iframely",
	"embedly",
	"redditbot",
	"applebot",
	"mastodon/",
	"pleroma",
	"misskey",
	"google-pagerenderer",
	"googlebot",
	"bingbot",
	"vkshare",
	"pinterestbot",
	"pinterest/",
	"nuzzel",
	"bitlybot",
	"zoombot",
	"mattermost-bot",
	"rocket.chat",
	"synapse (bot;",
	"keybasebot",
	"yahoo! slurp",
	"duckduckbot",
}

type listItem struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Size  int64  `json:"size"`
	Total int64  `json:"total"`
	Age   int64  `json:"age"`
	URL   string `json:"url"`
}

func (s *server) handleList(w http.ResponseWriter, r *http.Request, ns string) {
	waiting := s.store.Waiting(ns)
	now := time.Now()
	items := make([]listItem, 0, len(waiting))
	for _, info := range waiting {
		age := int64(now.Sub(info.Created).Seconds())
		if age < 0 {
			age = 0
		}
		items = append(items, listItem{
			ID:    info.ID,
			Name:  info.Name,
			Size:  info.Size,
			Total: info.Total,
			Age:   age,
			URL:   s.pipeLink(r, ns, info.ID),
		})
	}

	body, err := json.Marshal(items)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "encode list")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func (s *server) handleDownload(w http.ResponseWriter, r *http.Request, ns, id string, reqLog *requestLog) {
	p, err := s.store.Lookup(ns, id)
	if err != nil {
		writeError(w, r, http.StatusNotFound, "not found")
		return
	}
	reqLog.id = p.ID()

	if isBotUA(r.UserAgent()) {
		writeError(w, r, http.StatusForbidden, "link preview bots are not allowed")
		return
	}

	pr, err := p.Claim()
	if err != nil {
		code, msg := pipeErrStatus(err)
		writeError(w, r, code, msg)
		return
	}

	// Close the reader on client disconnect so a blocked Meta or Read unblocks
	// and kills the pipe immediately. When the pipe is killed (idle timeout,
	// uploader failure) while the body streams, interrupt a Write blocked on a
	// client that stopped reading; before that, the error status must still
	// be writable.
	rc := http.NewResponseController(w)
	var streaming atomic.Bool
	copyDone := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-r.Context().Done():
			_ = pr.Close()
		case <-p.Done():
			if streaming.Load() {
				_ = rc.SetWriteDeadline(time.Now())
			}
		case <-copyDone:
		}
	}()
	defer func() {
		close(copyDone)
		<-watchDone
		_ = rc.SetWriteDeadline(time.Time{})
		_ = pr.Close()
	}()

	meta, err := pr.Meta(r.Context())
	if err != nil {
		code := http.StatusBadGateway
		msg := "transfer failed"
		switch {
		case errors.Is(err, pipe.ErrTooLarge):
			code, msg = http.StatusRequestEntityTooLarge, err.Error()
		case errors.Is(err, pipe.ErrExpired), errors.Is(err, pipe.ErrIdle), errors.Is(err, pipe.ErrKilled):
			code, msg = http.StatusGone, err.Error()
		case errors.Is(err, pipe.ErrNotFound):
			code, msg = http.StatusNotFound, err.Error()
		}
		writeError(w, r, code, msg)
		return
	}

	name := meta.Name
	if name == "" {
		name = p.ID()
	}
	setDownloadHeaders(w.Header(), name, meta.ContentType, meta.Total)
	streaming.Store(true)
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()

	buf := make([]byte, 32*1024)
	var total int64
	for {
		n, rerr := pr.Read(buf)
		if n > 0 {
			wn, werr := w.Write(buf[:n])
			total += int64(wn)
			if werr != nil {
				reqLog.bytes = total
				reqLog.bytesSet = true
				_ = pr.Close()
				panic(http.ErrAbortHandler)
			}
			_ = rc.Flush()
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			reqLog.bytes = total
			reqLog.bytesSet = true
			_ = pr.Close()
			panic(http.ErrAbortHandler)
		}
	}
	reqLog.bytes = total
	reqLog.bytesSet = true
}

func (s *server) handleHead(w http.ResponseWriter, r *http.Request, ns, id string, reqLog *requestLog) {
	p, err := s.store.Lookup(ns, id)
	if err != nil {
		writeError(w, r, http.StatusNotFound, "not found")
		return
	}
	reqLog.id = p.ID()

	info := p.Info()
	if info.Claimed {
		writeError(w, r, http.StatusConflict, pipe.ErrBusy.Error())
		return
	}

	rawCT := ""
	if ext := path.Ext(info.Name); ext != "" {
		rawCT = mime.TypeByExtension(ext)
	}
	if rawCT == "" {
		rawCT = "application/octet-stream"
	}

	name := info.Name
	if name == "" {
		name = p.ID()
	}
	setDownloadHeaders(w.Header(), name, rawCT, info.Total)
	w.WriteHeader(http.StatusOK)
}

func setDownloadHeaders(h http.Header, name, rawCT string, total int64) {
	mediaType, _, err := mime.ParseMediaType(rawCT)
	if err != nil || mediaType == "" {
		mediaType = "application/octet-stream"
		rawCT = "application/octet-stream"
	}
	mediaType = strings.ToLower(mediaType)

	var contentType, disp string
	switch {
	case isTextType(mediaType):
		contentType = "text/plain; charset=utf-8"
		disp = "inline"
	case strings.HasPrefix(mediaType, "image/"):
		contentType = rawCT
		disp = "inline"
	default:
		contentType = rawCT
		disp = "attachment"
	}

	h.Set("Content-Type", contentType)
	h.Set("Content-Disposition", contentDisposition(disp, name))
	if total >= 0 {
		h.Set("Content-Length", strconv.FormatInt(total, 10))
	}
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", downloadCSP)
	h.Set("Cache-Control", "no-store")
	h.Set("Referrer-Policy", "no-referrer")
}

func isTextType(mediaType string) bool {
	if strings.HasPrefix(mediaType, "text/") {
		return true
	}
	switch mediaType {
	case "application/json", "application/xml", "application/javascript":
		return true
	}
	if strings.HasSuffix(mediaType, "+json") {
		return true
	}
	if strings.HasSuffix(mediaType, "+xml") && mediaType != "image/svg+xml" {
		return true
	}
	return false
}

func contentDisposition(disp, name string) string {
	if name == "" {
		name = "download"
	}
	var ascii strings.Builder
	ascii.Grow(len(name))
	needExt := false
	for _, r := range name {
		if r < 0x20 || r > 0x7e {
			ascii.WriteByte('_')
			needExt = true
		} else if r == '"' || r == '\\' {
			ascii.WriteByte('_')
			needExt = true
		} else {
			ascii.WriteRune(r)
		}
	}
	if !needExt {
		return fmt.Sprintf(`%s; filename="%s"`, disp, ascii.String())
	}
	return fmt.Sprintf(`%s; filename="%s"; filename*=UTF-8''%s`, disp, ascii.String(), rfc5987Encode(name))
}

func rfc5987Encode(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s) * 2)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isRFC5987AttrChar(c) {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&0x0f])
		}
	}
	return b.String()
}

func isRFC5987AttrChar(c byte) bool {
	if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
		return true
	}
	switch c {
	case '!', '#', '$', '&', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return false
}

func isBotUA(ua string) bool {
	if ua == "" {
		return false
	}
	lower := strings.ToLower(ua)
	for _, bot := range botUserAgents {
		if strings.Contains(lower, bot) {
			return true
		}
	}
	return false
}
