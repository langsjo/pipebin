package server

import (
	"bytes"
	_ "embed"
	"encoding/base64"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"strconv"
	"strings"
)

//go:embed ui/index.html
var indexHTML string

//go:embed ui/icon.svg
var iconSVG []byte

//go:embed ui/notfound.html
var notFoundHTML string

var (
	pageTmpl     = template.Must(template.New("index.html").Parse(indexHTML))
	notFoundTmpl = template.Must(template.New("notfound.html").Parse(notFoundHTML))
	iconDataURI  = template.URL("data:image/svg+xml;base64," + base64.StdEncoding.EncodeToString(iconSVG))
)

type pageData struct {
	Base             string       // link base like "https://host" (for usage commands)
	PasswordRequired bool         // uploads need a namespace from PIPEBIN_UPLOAD_PASSWORDS
	Icon             template.URL // data: URI of the favicon
}

func (s *server) handlePage(w http.ResponseWriter, r *http.Request) {
	data := pageData{
		Base:             s.baseURL(r),
		PasswordRequired: len(s.cfg.UploadPasswords) > 0,
		Icon:             iconDataURI,
	}
	w.Header().Set("Vary", "Accept")
	if !acceptsHTML(r.Header.Get("Accept")) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, usageText(data.Base, data.PasswordRequired))
		}
		return
	}
	writeHTML(w, r, http.StatusOK, pageTmpl, data)
}

// writeNotFound answers 404, as a small page for browsers.
func writeNotFound(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Vary", "Accept")
	if (r.Method != http.MethodGet && r.Method != http.MethodHead) || !acceptsHTML(r.Header.Get("Accept")) {
		writeError(w, r, http.StatusNotFound, "not found")
		return
	}
	writeHTML(w, r, http.StatusNotFound, notFoundTmpl, pageData{Icon: iconDataURI})
}

func writeHTML(w http.ResponseWriter, r *http.Request, code int, tmpl *template.Template, data pageData) {
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		writeError(w, r, http.StatusInternalServerError, "render page")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.WriteHeader(code)
	if r.Method != http.MethodHead {
		_, _ = w.Write(buf.Bytes())
	}
}

func acceptsHTML(accept string) bool {
	for _, part := range strings.Split(accept, ",") {
		media, params, _ := strings.Cut(part, ";")
		if !strings.EqualFold(strings.TrimSpace(media), "text/html") {
			continue
		}
		rejected := false
		for _, param := range strings.Split(params, ";") {
			k, v, ok := strings.Cut(param, "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				if q, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && q <= 0 {
					rejected = true
				}
			}
		}
		if !rejected {
			return true
		}
	}
	return false
}

func usageText(base string, passwordRequired bool) string {
	if passwordRequired {
		return fmt.Sprintf(`pipebin - in-memory HTTP pipe relay

Upload (random link under the password):
  cmd | curl -T- %[1]s/<password>/

Upload to a chosen link:
  curl -T- %[1]s/<password>/<name> < file

Download:
  curl %[1]s/<password>/<name> > file
`, base)
	}
	return fmt.Sprintf(`pipebin - in-memory HTTP pipe relay

Upload (random link):
  cmd | curl -T- %[1]s

Upload to a chosen link:
  curl -T- %[1]s/<name> < file

Upload under a password (random link):
  curl -T- %[1]s/<password>/ < file

Download:
  curl %[1]s/<name> > file
`, base)
}
