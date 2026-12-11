package server

import (
	"bytes"
	_ "embed"
	"encoding/base64"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

//go:embed ui/index.html
var indexHTML string

//go:embed ui/icon.svg
var iconSVG []byte

var (
	pageTmpl    = template.Must(template.New("index.html").Parse(indexHTML))
	iconDataURI = template.URL("data:image/svg+xml;base64," + base64.StdEncoding.EncodeToString(iconSVG))
)

type pageData struct {
	Namespace      string       // "" for root
	NSBase         string       // URL path prefix for this page's API calls: "/" or "/<escaped pw>/"
	Base           string       // link base like "https://host" (for usage commands)
	UploadsAllowed bool         // whether uploads are permitted in this namespace
	ShowPassword   bool         // true only on the root page when uploads are allowed
	Icon           template.URL // data: URI of the favicon
}

func (s *server) handlePage(w http.ResponseWriter, r *http.Request, ns string) {
	base := s.baseURL(r)
	uploadsAllowed := s.uploadAllowed(ns)

	if ns == "" {
		w.Header().Set("Vary", "Accept")
		if !acceptsHTML(r.Header.Get("Accept")) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, usageText(base, uploadsAllowed))
			}
			return
		}
	}

	nsBase := "/"
	if ns != "" {
		nsBase = "/" + url.PathEscape(ns) + "/"
	}

	data := pageData{
		Namespace:      ns,
		NSBase:         nsBase,
		Base:           base,
		UploadsAllowed: uploadsAllowed,
		ShowPassword:   ns == "" && uploadsAllowed,
		Icon:           iconDataURI,
	}

	var buf bytes.Buffer
	if err := pageTmpl.Execute(&buf, data); err != nil {
		writeError(w, r, http.StatusInternalServerError, "render page")
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.WriteHeader(http.StatusOK)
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

func usageText(base string, rootUploadsAllowed bool) string {
	if !rootUploadsAllowed {
		return fmt.Sprintf(`pipebin - in-memory HTTP pipe relay

Uploads are disabled here.

Upload (namespace):
  cmd | curl -T - %s/<password>/

Download:
  curl %s/<password>/<id>

List waiting:
  curl %s/<password>/?list
`, base, base, base)
	}
	return fmt.Sprintf(`pipebin - in-memory HTTP pipe relay

Upload:
  cmd | curl -T - %s/
  curl --data-binary @file %s/

Upload (namespace):
  cmd | curl -T - %s/<password>/

Download:
  curl %s/<id>
  curl %s/<password>/<id>

List waiting (namespace):
  curl %s/<password>/?list
`, base, base, base, base, base, base)
}
