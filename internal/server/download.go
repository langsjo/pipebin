package server

import (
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

func (s *server) handleDownload(w http.ResponseWriter, r *http.Request, t target, reqLog *requestLog) {
	p, err := s.store.Lookup(t.ns, t.name)
	if err != nil {
		writeNotFound(w, r)
		return
	}
	reqLog.setPipe(p)

	if isBotUA(r.UserAgent()) {
		writeError(w, r, http.StatusForbidden, "link preview bots are not allowed")
		return
	}

	pr, err := p.Claim()
	if err != nil {
		writePipeError(w, r, err, http.StatusBadRequest, "download failed")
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
		writePipeError(w, r, err, http.StatusBadGateway, "transfer failed")
		return
	}

	setDownloadHeaders(w.Header(), meta.Name, meta.ContentType, meta.Total)
	streaming.Store(true)
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()

	buf := make([]byte, 32*1024)
	for {
		n, rerr := pr.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				panic(http.ErrAbortHandler)
			}
			_ = rc.Flush()
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

func (s *server) handleHead(w http.ResponseWriter, r *http.Request, t target, reqLog *requestLog) {
	p, err := s.store.Lookup(t.ns, t.name)
	if err != nil {
		writeNotFound(w, r)
		return
	}
	reqLog.setPipe(p)

	info := p.Info()
	if info.Claimed {
		writeError(w, r, http.StatusConflict, pipe.ErrBusy.Error())
		return
	}

	rawCT := ""
	if ext := path.Ext(info.Name); ext != "" {
		rawCT = mime.TypeByExtension(ext)
	}
	setDownloadHeaders(w.Header(), info.Name, rawCT, info.Total)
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

func isTextType(mt string) bool {
	return strings.HasPrefix(mt, "text/") ||
		mt == "application/json" || mt == "application/xml" || mt == "application/javascript" ||
		strings.HasSuffix(mt, "+json") ||
		(strings.HasSuffix(mt, "+xml") && mt != "image/svg+xml")
}

func contentDisposition(disp, name string) string {
	if name == "" {
		name = "download"
	}
	var ascii strings.Builder
	ascii.Grow(len(name))
	needExt := false
	for _, r := range name {
		if r < 0x20 || r > 0x7e || r == '"' || r == '\\' {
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
		if ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') || strings.IndexByte("!#$&+-.^_`|~", c) >= 0 {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&0x0f])
		}
	}
	return b.String()
}

func isBotUA(ua string) bool {
	lower := strings.ToLower(ua)
	for _, bot := range botUserAgents {
		if strings.Contains(lower, bot) {
			return true
		}
	}
	return false
}
