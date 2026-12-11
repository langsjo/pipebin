package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"pipebin/internal/pipe"
)

func newTestStore(t *testing.T, opts ...func(*pipe.Config)) *pipe.Store {
	t.Helper()
	cfg := pipe.Config{
		MaxBuffer: 1 << 20,
		MaxActive: 8,
		MaxMemory: 16 << 20,
		WaitTTL:   10 * time.Second,
		IDLength:  4,
	}
	for _, fn := range opts {
		fn(&cfg)
	}
	s := pipe.NewStore(cfg)
	t.Cleanup(s.Close)
	return s
}

func newTestServer(t *testing.T, cfg Config, store *pipe.Store) (http.Handler, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	return New(cfg, store, slog.New(slog.NewTextHandler(&buf, nil))), &buf
}

func doReq(h http.Handler, method, target string, body io.Reader) *httptest.ResponseRecorder {
	if !strings.Contains(target, "://") {
		target = "http://bin.test" + target
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, body))
	return rec
}

func reservePipe(t *testing.T, h http.Handler, target string) reserveResponse {
	t.Helper()
	rec := doReq(h, http.MethodPost, target, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("reserve %s status = %d, want 200: %s", target, rec.Code, rec.Body.String())
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("reserve Cache-Control = %q, want no-store", cc)
	}
	var res reserveResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode reserve JSON: %v", err)
	}
	return res
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestRoutingAndMethods(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))

	get := func(target, accept string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "http://bin.test"+target, nil)
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	t.Run("root HTML page", func(t *testing.T) {
		rec := get("/", "text/html,application/xhtml+xml")
		if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html") || rec.Header().Get("Vary") != "Accept" {
			t.Fatalf("status=%d ct=%q vary=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("Vary"))
		}
		body := rec.Body.String()
		if !strings.Contains(html.UnescapeString(body), `href="data:image/svg+xml;base64,`) {
			t.Errorf("missing embedded favicon data URI")
		}
		if !strings.Contains(body, `id="pw"`) || strings.Contains(body, "required") || !strings.Contains(body, `id="name"`) {
			t.Errorf("unexpected form fields on open root page")
		}
	})

	t.Run("root plain-text usage without text/html Accept", func(t *testing.T) {
		for _, accept := range []string{"", "*/*", "application/json", "text/html;q=0"} {
			rec := get("/", accept)
			if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
				t.Fatalf("Accept=%q: %d %q, want 200 text/plain", accept, rec.Code, rec.Header().Get("Content-Type"))
			}
			if !strings.Contains(rec.Body.String(), "curl -T- http://bin.test/<name> < file") {
				t.Errorf("Accept=%q usage missing named upload: %q", accept, rec.Body.String())
			}
		}
	})

	t.Run("missing pipes are 404, as a page for browsers", func(t *testing.T) {
		for _, target := range []string{"/myroom", "/pw/myroom", "/pw/", "/pw/?list"} {
			rec := get(target, "")
			if rec.Code != http.StatusNotFound || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
				t.Errorf("GET %s: %d %q, want plain 404", target, rec.Code, rec.Header().Get("Content-Type"))
			}
			rec = get(target, "text/html")
			if rec.Code != http.StatusNotFound || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html") ||
				!strings.Contains(rec.Body.String(), "Nothing is waiting at this link") {
				t.Errorf("GET %s from a browser: %d %q, want HTML 404", target, rec.Code, rec.Header().Get("Content-Type"))
			}
		}
	})

	t.Run("invalid paths are 400", func(t *testing.T) {
		long := "/" + strings.Repeat("a", 129)
		for _, target := range []string{"/a/b/c", "/a/b/", "//", "/a//b", "//x", "/a%2Fb", "/x%20y", "/%2E%2E/x", "/a/%2E", "/caf%C3%A9", long} {
			for _, method := range []string{http.MethodGet, http.MethodPut} {
				req := httptest.NewRequest(method, "http://bin.test/", strings.NewReader("x"))
				req.URL.RawPath = target
				req.URL.Path, _ = url.PathUnescape(target)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusBadRequest {
					t.Errorf("%s %s status = %d, want 400", method, target, rec.Code)
				}
			}
		}
		if rec := get("/"+strings.Repeat("a", 128), ""); rec.Code != http.StatusNotFound {
			t.Errorf("128-byte name: status %d, want 404", rec.Code)
		}
	})

	t.Run("unsupported methods are 405", func(t *testing.T) {
		for _, method := range []string{http.MethodDelete, http.MethodPatch, http.MethodOptions} {
			rec := doReq(h, method, "/", nil)
			if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") == "" {
				t.Errorf("%s /: status=%d allow=%q", method, rec.Code, rec.Header().Get("Allow"))
			}
		}
		for _, method := range []string{http.MethodGet, http.MethodPut} {
			if rec := doReq(h, method, "/?reserve", nil); rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s /?reserve status = %d, want 405", method, rec.Code)
			}
		}
	})
}

func TestDirectUploadAndDownload(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

	t.Run("POST form content-type keeps raw body bytes", func(t *testing.T) {
		payload := "a=1&b=hello%20world&c=foo+bar\n"
		req := httptest.NewRequest(http.MethodPost, "http://bin.test/", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("upload status = %d: %s", rec.Code, rec.Body.String())
		}
		link := strings.TrimSpace(rec.Body.String())
		if !strings.HasPrefix(link, "http://bin.test/") {
			t.Fatalf("unexpected link %q", link)
		}
		if drec := doReq(h, http.MethodGet, link, nil); drec.Code != http.StatusOK || drec.Body.String() != payload {
			t.Fatalf("download = %d %q, want 200 %q", drec.Code, drec.Body.String(), payload)
		}
		if drec2 := doReq(h, http.MethodGet, link, nil); drec2.Code != http.StatusNotFound {
			t.Fatalf("second GET status = %d, want 404", drec2.Code)
		}
	})

	t.Run("upload paths", func(t *testing.T) {
		cases := []struct {
			uploadPath, link, filename string
			random                     bool
		}{
			{"/secret/", "http://bin.test/secret/", "", true},
			{"/notes.txt", "http://bin.test/notes.txt", "notes.txt", false},
			{"/secret/report.pdf", "http://bin.test/secret/report.pdf", "report.pdf", false},
			{"/%61bc", "http://bin.test/abc", "abc", false},
		}
		for _, tc := range cases {
			body := "hello from " + tc.uploadPath
			rec := doReq(h, http.MethodPut, tc.uploadPath, strings.NewReader(body))
			if rec.Code != http.StatusOK {
				t.Fatalf("PUT %s status = %d: %s", tc.uploadPath, rec.Code, rec.Body.String())
			}
			link := strings.TrimSpace(rec.Body.String())
			if tc.random && (!strings.HasPrefix(link, tc.link) || len(link) == len(tc.link)) || !tc.random && link != tc.link {
				t.Fatalf("PUT %s link = %q, want %q (random %v)", tc.uploadPath, link, tc.link, tc.random)
			}
			if tc.random {
				id := strings.TrimPrefix(link, tc.link)
				if rootRec := doReq(h, http.MethodGet, "/"+id, nil); rootRec.Code != http.StatusNotFound {
					t.Fatalf("root GET /%s status = %d, want 404", id, rootRec.Code)
				}
			}
			drec := doReq(h, http.MethodGet, link, nil)
			if drec.Code != http.StatusOK || drec.Body.String() != body {
				t.Fatalf("GET %s = %d %q, want 200 %q", link, drec.Code, drec.Body.String(), body)
			}
			if tc.filename != "" && !strings.Contains(drec.Header().Get("Content-Disposition"), `filename="`+tc.filename+`"`) {
				t.Fatalf("GET %s Content-Disposition = %q, want filename %q", link, drec.Header().Get("Content-Disposition"), tc.filename)
			}
		}
	})

	t.Run("a live name is taken until its pipe is gone", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		first := make(chan *httptest.ResponseRecorder, 1)
		go func() { first <- doReq(h, http.MethodPut, "/taken", pr) }()
		waitFor(t, func() bool { _, err := store.Lookup("", "taken"); return err == nil })

		if rec := doReq(h, http.MethodPut, "/taken", strings.NewReader("second")); rec.Code != http.StatusConflict {
			t.Fatalf("second upload to a live name: %d, want 409", rec.Code)
		}
		if rec := doReq(h, http.MethodPost, "/taken?reserve", nil); rec.Code != http.StatusConflict {
			t.Fatalf("reserving a live name: %d, want 409", rec.Code)
		}
		_, _ = io.WriteString(pw, "first")
		_ = pw.Close()
		<-first
		if drec := doReq(h, http.MethodGet, "/taken", nil); drec.Body.String() != "first" {
			t.Fatalf("download of the first upload = %q", drec.Body.String())
		}
		if rec := doReq(h, http.MethodPut, "/taken", strings.NewReader("again")); rec.Code != http.StatusOK {
			t.Fatalf("upload after the name was freed: %d, want 200", rec.Code)
		}
	})
}

func TestEarlyLinkHTTP1FullDuplex(t *testing.T) {
	store := newTestStore(t, func(c *pipe.Config) { c.MaxBuffer = pipe.MinBuffer })
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	pr, pw := io.Pipe()
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/room/", pr)
	req.Header.Set("Expect", "100-continue")

	type uploadRes struct {
		resp *http.Response
		err  error
	}
	resCh := make(chan uploadRes, 1)
	go func() { resp, err := ts.Client().Do(req); resCh <- uploadRes{resp, err} }()

	var resp *http.Response
	select {
	case res := <-resCh:
		if res.err != nil {
			t.Fatalf("upload request failed: %v", res.err)
		}
		resp = res.resp
	case <-time.After(3 * time.Second):
		_ = pw.Close()
		t.Fatal("timed out waiting for early upload response")
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("upload status = %d, want 200", resp.StatusCode)
	}
	br := bufio.NewReader(resp.Body)
	linkLine, err := br.ReadString('\n')
	if err != nil {
		_ = pw.Close()
		t.Fatalf("read early link: %v", err)
	}
	link := strings.TrimSpace(linkLine)
	if !strings.HasPrefix(link, ts.URL+"/room/") {
		_ = pw.Close()
		t.Fatalf("unexpected early link %q", link)
	}

	want := bytes.Repeat([]byte("0123456789abcdef"), (pipe.MinBuffer/16)+128)
	writeErr := make(chan error, 1)
	go func() { _, err := pw.Write(want); _ = pw.Close(); writeErr <- err }()

	dresp, err := ts.Client().Get(link)
	if err != nil {
		t.Fatalf("download GET failed: %v", err)
	}
	defer dresp.Body.Close()

	if got, err := io.ReadAll(dresp.Body); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("downloaded %d bytes (err=%v), want %d", len(got), err, len(want))
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("upload write error: %v", err)
	}
	if rest, err := io.ReadAll(br); err != nil || len(rest) != 0 {
		t.Fatalf("upload trailing response = (%q, %v)", rest, err)
	}
}

func TestReservedFlow(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))

	if rec := doReq(h, http.MethodPost, "/?reserve&size=notanumber", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid size status = %d, want 400", rec.Code)
	}

	t.Run("random ID in a namespace", func(t *testing.T) {
		res := reservePipe(t, h, "/team/?reserve&name=notes.txt&size=11")
		if res.ID == "" || len(res.Token) != 32 || res.URL != "http://bin.test/team/"+res.ID {
			t.Fatalf("unexpected reserve response: %+v", res)
		}
		p := "/team/" + res.ID
		if rec := doReq(h, http.MethodPut, p+"?token=wrong", strings.NewReader("hello world")); rec.Code != http.StatusForbidden {
			t.Fatalf("wrong token status = %d, want 403", rec.Code)
		}
		if rec := doReq(h, http.MethodPut, "/team/?token="+res.Token, strings.NewReader("x")); rec.Code != http.StatusBadRequest {
			t.Fatalf("token upload without name status = %d, want 400", rec.Code)
		}
		if rec := doReq(h, http.MethodPut, "/team/zzzz?token="+res.Token, strings.NewReader("x")); rec.Code != http.StatusNotFound {
			t.Fatalf("unknown id status = %d, want 404", rec.Code)
		}
		if rec := doReq(h, http.MethodPut, p, strings.NewReader("x")); rec.Code != http.StatusConflict {
			t.Fatalf("tokenless upload to reserved path status = %d, want 409", rec.Code)
		}
		if up := doReq(h, http.MethodPut, p+"?token="+res.Token, strings.NewReader("hello world")); up.Code != http.StatusOK || strings.TrimSpace(up.Body.String()) != res.URL {
			t.Fatalf("reserved upload = %d %q, want 200 %q", up.Code, up.Body.String(), res.URL)
		}
		if rec := doReq(h, http.MethodPut, p+"?token="+res.Token, strings.NewReader("again")); rec.Code != http.StatusConflict {
			t.Fatalf("duplicate reserved upload status = %d, want 409", rec.Code)
		}
		d := doReq(h, http.MethodGet, p, nil)
		if d.Code != http.StatusOK || d.Body.String() != "hello world" || d.Header().Get("Content-Disposition") != `inline; filename="notes.txt"` {
			t.Fatalf("download = %d %q cd=%q", d.Code, d.Body.String(), d.Header().Get("Content-Disposition"))
		}
	})

	t.Run("chosen name", func(t *testing.T) {
		res := reservePipe(t, h, "/photo.png?reserve&name=ignored.txt&size=5")
		if res.ID != "photo.png" || res.URL != "http://bin.test/photo.png" {
			t.Fatalf("unexpected reserve response: %+v", res)
		}
		if rec := doReq(h, http.MethodPost, "/photo.png?reserve&size=5", nil); rec.Code != http.StatusConflict {
			t.Fatalf("second reservation status = %d, want 409", rec.Code)
		}
		if up := doReq(h, http.MethodPut, "/photo.png?token="+res.Token, strings.NewReader("hello")); up.Code != http.StatusOK {
			t.Fatalf("reserved upload status = %d: %s", up.Code, up.Body.String())
		}
		d := doReq(h, http.MethodGet, "/photo.png", nil)
		if d.Body.String() != "hello" || !strings.Contains(d.Header().Get("Content-Disposition"), `filename="photo.png"`) {
			t.Fatalf("download = %q cd=%q", d.Body.String(), d.Header().Get("Content-Disposition"))
		}
	})
}

func TestConflictDuringTransferAndNotFoundAfter(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))
	ts := httptest.NewServer(h)
	defer ts.Close()

	res := reservePipe(t, h, ts.URL+"/?reserve&name=stream.txt")
	pr, pw := io.Pipe()
	upDone := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/"+res.ID+"?token="+res.Token, pr)
		resp, err := ts.Client().Do(req)
		if err != nil {
			upDone <- err
			return
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		upDone <- nil
	}()

	firstChunk := bytes.Repeat([]byte("A"), pipe.SniffLen)
	if _, err := pw.Write(firstChunk); err != nil {
		t.Fatal(err)
	}

	dresp1, err := ts.Client().Get(ts.URL + "/" + res.ID)
	if err != nil || dresp1.StatusCode != http.StatusOK {
		t.Fatalf("first GET = (%v, %v)", dresp1, err)
	}
	defer dresp1.Body.Close()

	if r2, err := ts.Client().Get(ts.URL + "/" + res.ID); err != nil || r2.StatusCode != http.StatusConflict {
		t.Fatalf("second GET during transfer = (%v, %v), want 409", r2, err)
	} else {
		r2.Body.Close()
	}
	if hr, err := ts.Client().Head(ts.URL + "/" + res.ID); err != nil || hr.StatusCode != http.StatusConflict {
		t.Fatalf("HEAD during transfer = (%v, %v), want 409", hr, err)
	} else {
		hr.Body.Close()
	}

	_, _ = pw.Write([]byte("tail"))
	_ = pw.Close()

	if got, err := io.ReadAll(dresp1.Body); err != nil || !bytes.Equal(got, append(firstChunk, []byte("tail")...)) {
		t.Fatalf("downloaded %d bytes (err=%v)", len(got), err)
	}
	if err := <-upDone; err != nil {
		t.Fatalf("upload failed: %v", err)
	}
	if r3, err := ts.Client().Get(ts.URL + "/" + res.ID); err != nil || r3.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after completion = (%v, %v), want 404", r3, err)
	} else {
		r3.Body.Close()
	}
}

func TestHeadDoesNotConsume(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))

	res := reservePipe(t, h, "/?reserve&name=pic.png&size=8")
	if up := doReq(h, http.MethodPut, "/"+res.ID+"?token="+res.Token, strings.NewReader("12345678")); up.Code != http.StatusOK {
		t.Fatalf("upload status = %d", up.Code)
	}
	for i := range 2 {
		hr := doReq(h, http.MethodHead, res.URL, nil)
		if hr.Code != http.StatusOK || hr.Body.Len() != 0 || hr.Header().Get("Content-Type") != "image/png" || hr.Header().Get("Content-Length") != "8" {
			t.Fatalf("HEAD #%d: code=%d len=%d ct=%q cl=%q", i+1, hr.Code, hr.Body.Len(), hr.Header().Get("Content-Type"), hr.Header().Get("Content-Length"))
		}
	}
	if gr := doReq(h, http.MethodGet, res.URL, nil); gr.Code != http.StatusOK || gr.Body.String() != "12345678" {
		t.Fatalf("GET after HEAD: code=%d body=%q", gr.Code, gr.Body.String())
	}
}

func TestBotUserAgentsBlockedWithoutClaiming(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))
	link := strings.TrimSpace(doReq(h, http.MethodPut, "/", strings.NewReader("secret note")).Body.String())

	bots := []string{
		"Slackbot-LinkExpanding 1.0",
		"Slack-ImgProxy (+https://api.slack.com/robots)",
		"Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)",
		"TelegramBot (like TwitterBot)",
		"WhatsApp/2.23.20.0 A",
		"facebookexternalhit/1.1 Facebot Twitterbot/1.0",
		"Twitterbot/1.0",
		"Synapse (bot; +https://github.com/matrix-org/synapse)",
		"Rocket.Chat/6.0",
		"facebookexternalhit/1.1;line-poker/1.0",
		"sLaCkBoT",
	}
	for _, ua := range bots {
		req := httptest.NewRequest(http.MethodGet, link, nil)
		req.Header.Set("User-Agent", ua)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("bot UA %q status = %d, want 403", ua, rec.Code)
		}
	}

	req := httptest.NewRequest(http.MethodGet, link, nil)
	req.Header.Set("User-Agent", "curl/8.5.0")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "secret note" {
		t.Fatalf("curl GET after bots: code=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestLimitsMaxActiveAndMaxSize(t *testing.T) {
	t.Run("503 at MaxActive", func(t *testing.T) {
		h, _ := newTestServer(t, Config{}, newTestStore(t, func(c *pipe.Config) { c.MaxActive = 1 }))
		if rec := doReq(h, http.MethodPut, "/", strings.NewReader("one")); rec.Code != http.StatusOK {
			t.Fatalf("first upload status = %d, want 200", rec.Code)
		}
		if rec := doReq(h, http.MethodPut, "/", strings.NewReader("two")); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("second upload status = %d, want 503", rec.Code)
		}
		if rec := doReq(h, http.MethodPost, "/?reserve", nil); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("reserve at MaxActive status = %d, want 503", rec.Code)
		}
	})

	t.Run("413 at MaxSize", func(t *testing.T) {
		h, _ := newTestServer(t, Config{}, newTestStore(t, func(c *pipe.Config) { c.MaxSize = 10 }))
		if rec := doReq(h, http.MethodPut, "/", strings.NewReader("12345678901")); rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized direct upload status = %d, want 413", rec.Code)
		}
		if rec := doReq(h, http.MethodPost, "/?reserve&size=11", nil); rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized reserve status = %d, want 413", rec.Code)
		}
		r := reservePipe(t, h, "/?reserve")
		if rec := doReq(h, http.MethodPut, "/"+r.ID+"?token="+r.Token, strings.NewReader("12345678901")); rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized reserved upload status = %d, want 413", rec.Code)
		}
	})
}

func TestUploadPasswords(t *testing.T) {
	h, _ := newTestServer(t, Config{UploadPasswords: []string{"alpha", "beta"}}, newTestStore(t))

	for _, tc := range []struct{ method, target string }{
		{http.MethodPut, "/"},
		{http.MethodPost, "/"},
		{http.MethodPost, "/?reserve"},
		{http.MethodPut, "/alpha"},
		{http.MethodPost, "/alpha?reserve"},
		{http.MethodPut, "/name.txt"},
		{http.MethodPut, "/wrong/"},
		{http.MethodPut, "/wrong/name.txt"},
		{http.MethodPost, "/wrong/?reserve"},
		{http.MethodPut, "/ALPHA/"},
		{http.MethodPut, "/wrong/abcd?token=x"},
	} {
		if rec := doReq(h, tc.method, tc.target, strings.NewReader("x")); rec.Code != http.StatusForbidden {
			t.Errorf("%s %s status = %d, want 403", tc.method, tc.target, rec.Code)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
	req.Header.Set("Accept", "text/html")
	page := httptest.NewRecorder()
	h.ServeHTTP(page, req)
	if body := page.Body.String(); !strings.Contains(body, "<form") || !strings.Contains(body, `id="pw" type="password" autocomplete="off" required`) {
		t.Errorf("root page should show the form with a required password field")
	}
	if text := doReq(h, http.MethodGet, "/", nil).Body.String(); !strings.Contains(text, "curl -T- http://bin.test/<password>/<name> < file") {
		t.Errorf("plain-text usage should show password uploads: %q", text)
	}

	up := doReq(h, http.MethodPut, "/beta/", strings.NewReader("x"))
	if up.Code != http.StatusOK {
		t.Fatalf("allowed upload status = %d, want 200", up.Code)
	}
	if drec := doReq(h, http.MethodGet, strings.TrimSpace(up.Body.String()), nil); drec.Code != http.StatusOK || drec.Body.String() != "x" {
		t.Fatalf("download status=%d body=%q", drec.Code, drec.Body.String())
	}
	if rec := doReq(h, http.MethodPut, "/alpha/file.txt", strings.NewReader("x")); rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "http://bin.test/alpha/file.txt" {
		t.Fatalf("named upload under password = %d %q", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodPost, "/alpha/?reserve", nil); rec.Code != http.StatusOK {
		t.Fatalf("reserve under password = %d", rec.Code)
	}
}

func TestDownloadContentTypeDispositionAndSecurityHeaders(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))

	cases := []struct {
		name, fileName, wantCT, wantCD string
		payload                        []byte
	}{
		{"html", "index.html", "text/plain; charset=utf-8", `inline; filename="index.html"`, []byte("<html><script>alert(1)</script></html>")},
		{"json", "data.json", "text/plain; charset=utf-8", `inline; filename="data.json"`, []byte(`{"ok":true}`)},
		{"png", "photo.png", "image/png", `inline; filename="photo.png"`, []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 0}},
		{"svg", "icon.svg", "image/svg+xml", `inline; filename="icon.svg"`, []byte(`<svg xmlns="http://www.w3.org/2000/svg"></svg>`)},
		{"binary", "blob.bin", "application/octet-stream", `attachment; filename="blob.bin"`, []byte{0x00, 0x01, 0x02, 0x03, 0xff, 0xfe, 0xfd}},
		{"non-ASCII", "café 日本.txt", "text/plain; charset=utf-8", `inline; filename="caf_ __.txt"; filename*=UTF-8''caf%C3%A9%20%E6%97%A5%E6%9C%AC.txt`, []byte("bonjour")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := reservePipe(t, h, "/?reserve&name="+url.QueryEscape(tc.fileName))
			if up := doReq(h, http.MethodPut, "/"+res.ID+"?token="+res.Token, bytes.NewReader(tc.payload)); up.Code != http.StatusOK {
				t.Fatalf("upload status = %d: %s", up.Code, up.Body.String())
			}
			d := doReq(h, http.MethodGet, res.URL, nil)
			if d.Code != http.StatusOK {
				t.Fatalf("download status = %d", d.Code)
			}
			for hdr, want := range map[string]string{
				"Content-Type":            tc.wantCT,
				"Content-Disposition":     tc.wantCD,
				"X-Content-Type-Options":  "nosniff",
				"Content-Security-Policy": downloadCSP,
				"Cache-Control":           "no-store",
				"Referrer-Policy":         "no-referrer",
			} {
				if got := d.Header().Get(hdr); got != want {
					t.Errorf("%s = %q, want %q", hdr, got, want)
				}
			}
		})
	}
}

func TestSanitizeFilename(t *testing.T) {
	cases := []struct{ in, want string }{
		{"", ""},
		{"   ", ""},
		{".", ""},
		{"..", ""},
		{"../../etc/passwd", "passwd"},
		{`C:\Users\me\secret.txt`, "secret.txt"},
		{"dir/sub/", ""},
		{"  he\x00llo\r\nworld.txt  ", "helloworld.txt"},
		{strings.Repeat("a", 250) + ".txt", strings.Repeat("a", 196) + ".txt"},
		{strings.Repeat("é", 150), strings.Repeat("é", 100)},
		{"invoice\u202efdp.exe", "invoicefdp.exe"},
	}
	for _, tc := range cases {
		got := sanitizeFilename(tc.in)
		if got != tc.want || len(got) > maxFilenameBytes {
			t.Errorf("sanitizeFilename(%q) = %q (len %d), want %q", tc.in, got, len(got), tc.want)
		}
	}
}

func TestLinkBaseAndClientIP(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}

	t.Run("BaseURL wins and trims trailing slash", func(t *testing.T) {
		h, _ := newTestServer(t, Config{BaseURL: "https://bin.example.com///"}, newTestStore(t))
		link := strings.TrimSpace(doReq(h, http.MethodPut, "http://internal.local/", strings.NewReader("hi")).Body.String())
		if !strings.HasPrefix(link, "https://bin.example.com/") || strings.Contains(link, "//internal") {
			t.Fatalf("unexpected link %q", link)
		}
	})

	t.Run("X-Forwarded-Proto honored only from trusted proxy", func(t *testing.T) {
		h, _ := newTestServer(t, Config{TrustedProxies: trusted}, newTestStore(t))
		for _, tc := range []struct {
			remote, xfp, wantPrefix string
			tls                     bool
		}{
			{"203.0.113.5:5555", "https", "http://bin.test/", false},
			{"10.1.2.3:5555", "https", "https://bin.test/", false},
			{"10.1.2.3:5555", "http", "https://bin.test/", true},
		} {
			req := httptest.NewRequest(http.MethodPut, "http://bin.test/", strings.NewReader("hi"))
			req.RemoteAddr = tc.remote
			req.Header.Set("X-Forwarded-Proto", tc.xfp)
			if tc.tls {
				req.TLS = &tls.ConnectionState{}
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if !strings.HasPrefix(strings.TrimSpace(rec.Body.String()), tc.wantPrefix) {
				t.Errorf("remote=%s xfp=%s tls=%v produced %q, want %s*", tc.remote, tc.xfp, tc.tls, rec.Body.String(), tc.wantPrefix)
			}
		}
	})

	t.Run("Client IP from X-Forwarded-For", func(t *testing.T) {
		h, logBuf := newTestServer(t, Config{TrustedProxies: trusted}, newTestStore(t))
		for _, tc := range []struct{ name, remoteAddr, xff, wantIP string }{
			{"untrusted ignores XFF", "203.0.113.9:1234", "1.1.1.1", "203.0.113.9"},
			{"trusted picks right-most untrusted", "10.0.0.1:1234", "9.9.9.9, 198.51.100.7, 10.0.0.2", "198.51.100.7"},
			{"trusted all-trusted picks left-most", "10.0.0.1:1234", "10.0.0.3, 10.0.0.2", "10.0.0.3"},
			{"trusted ipv4-mapped ipv6 peer", "[::ffff:10.0.0.1]:1234", "198.51.100.42", "198.51.100.42"},
			{"trusted without XFF uses peer", "10.0.0.5:1234", "", "10.0.0.5"},
		} {
			logBuf.Reset()
			req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
			req.RemoteAddr = tc.remoteAddr
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			h.ServeHTTP(httptest.NewRecorder(), req)
			if line := logBuf.String(); !strings.Contains(line, "ip="+tc.wantIP) {
				t.Errorf("%s: log line %q missing ip=%s", tc.name, line, tc.wantIP)
			}
		}
	})
}

func TestLoggingOmitsSecrets(t *testing.T) {
	h, logBuf := newTestServer(t, Config{}, newTestStore(t))

	secretPW := "S3cr3tNamespacePassword"
	secretName := "super-confidential-payroll.txt"
	secretFile := "picked-file-name.pdf"
	secretBody := "TOP_SECRET_PAYLOAD_CONTENT_999"

	res := reservePipe(t, h, "/"+secretPW+"/?reserve&name="+secretFile)
	doReq(h, http.MethodPut, "/"+secretPW+"/"+res.ID+"?token="+res.Token, strings.NewReader(secretBody))
	doReq(h, http.MethodHead, "/"+secretPW+"/"+res.ID, nil)
	doReq(h, http.MethodGet, "/"+secretPW+"/"+res.ID, nil)
	doReq(h, http.MethodPut, "/"+secretPW+"/"+secretName, strings.NewReader(secretBody))
	doReq(h, http.MethodGet, "/"+secretPW+"/"+secretName, nil)
	doReq(h, http.MethodGet, "/"+secretPW+"/", nil)
	doReq(h, http.MethodGet, "/"+secretName, nil)

	logs := logBuf.String()
	for _, forbidden := range []string{secretPW, res.Token, secretName, secretFile, secretBody} {
		if strings.Contains(logs, forbidden) {
			t.Errorf("logs leaked %q:\n%s", forbidden, logs)
		}
	}
	if !strings.Contains(logs, "id="+res.ID) {
		t.Errorf("logs should carry the random ID %q:\n%s", res.ID, logs)
	}
	lines := strings.Split(strings.TrimSpace(logs), "\n")
	if len(lines) != 8 {
		t.Fatalf("expected 8 log lines, got %d:\n%s", len(lines), logs)
	}
	for i, line := range lines {
		for _, key := range []string{"method=", "route=", "id=", "ns=", "named=", "bytes=", "dur=", "status=", "ip="} {
			if !strings.Contains(line, key) {
				t.Errorf("line %d missing %q: %s", i, key, line)
			}
		}
	}
	if !strings.Contains(lines[4], "named=true") || !strings.Contains(lines[4], `id=""`) {
		t.Errorf("named upload log line = %s, want named=true and no id", lines[4])
	}
}

func TestClientDisconnectDuringDownloadKillsPipe(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	res := reservePipe(t, h, ts.URL+"/?reserve&name=slow.bin")
	pr, pw := io.Pipe()
	upStatus := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/"+res.ID+"?token="+res.Token, pr)
		resp, err := ts.Client().Do(req)
		if err != nil {
			upStatus <- -1
			return
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		upStatus <- resp.StatusCode
	}()

	if _, err := pw.Write(bytes.Repeat([]byte("X"), pipe.SniffLen)); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	dreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/"+res.ID, nil)
	dresp, err := ts.Client().Do(dreq)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(dresp.Body, make([]byte, 16)); err != nil {
		t.Fatal(err)
	}
	cancel()
	dresp.Body.Close()

	waitFor(t, func() bool { active, _ := store.Stats(); return active == 0 })

	_ = pw.Close()
	select {
	case code := <-upStatus:
		if code == http.StatusOK {
			t.Fatalf("expected upload to fail after downloader disconnect, got 200")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("upload goroutine did not exit after pipe was killed")
	}
}

func TestEarlyLinkHTTP1WithoutExpect(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))
	ts := httptest.NewServer(h)
	defer ts.Close()

	pr, pw := io.Pipe()
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/", pr)

	type uploadRes struct {
		resp *http.Response
		err  error
	}
	resCh := make(chan uploadRes, 1)
	go func() { resp, err := ts.Client().Do(req); resCh <- uploadRes{resp, err} }()

	writeErr := make(chan error, 1)
	go func() { _, err := pw.Write([]byte("chunk1-")); writeErr <- err }()

	var resp *http.Response
	select {
	case res := <-resCh:
		if res.err != nil {
			_ = pw.Close()
			t.Fatalf("upload failed: %v", res.err)
		}
		resp = res.resp
	case <-time.After(3 * time.Second):
		_ = pw.Close()
		t.Fatal("timed out waiting for early link without Expect header")
	}
	defer resp.Body.Close()
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}

	br := bufio.NewReader(resp.Body)
	linkLine, err := br.ReadString('\n')
	if err != nil {
		_ = pw.Close()
		t.Fatalf("read early link: %v", err)
	}
	_, _ = pw.Write([]byte("chunk2"))
	_ = pw.Close()
	if _, err := io.ReadAll(br); err != nil {
		t.Fatalf("expected clean EOF on upload response, got: %v", err)
	}

	dresp, err := ts.Client().Get(strings.TrimSpace(linkLine))
	if err != nil {
		t.Fatal(err)
	}
	defer dresp.Body.Close()
	if got, err := io.ReadAll(dresp.Body); err != nil || string(got) != "chunk1-chunk2" {
		t.Fatalf("downloaded %q (err=%v), want chunk1-chunk2", got, err)
	}
}

func TestDirectUploadAbortsAfterEarlyLinkOnError(t *testing.T) {
	t.Run("chunked upload exceeding MaxSize aborts connection", func(t *testing.T) {
		h, _ := newTestServer(t, Config{}, newTestStore(t, func(c *pipe.Config) { c.MaxSize = 16 }))
		ts := httptest.NewServer(h)
		defer ts.Close()

		pr, pw := io.Pipe()
		go func() { _, _ = pw.Write(bytes.Repeat([]byte("Z"), 1024)); _ = pw.Close() }()

		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/", pr)
		resp, err := ts.Client().Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		if _, readErr := io.ReadAll(resp.Body); readErr == nil {
			t.Fatalf("expected aborted upload response error, got clean EOF")
		}
	})

	t.Run("WaitTTL expiry interrupts blocked upload read", func(t *testing.T) {
		h, _ := newTestServer(t, Config{}, newTestStore(t, func(c *pipe.Config) { c.WaitTTL = 80 * time.Millisecond }))
		ts := httptest.NewServer(h)
		defer ts.Close()

		pr, pw := io.Pipe()
		defer pw.Close()

		done := make(chan error, 1)
		go func() {
			req, _ := http.NewRequest(http.MethodPut, ts.URL+"/", pr)
			req.Header.Set("Expect", "100-continue")
			resp, err := ts.Client().Do(req)
			if err != nil {
				done <- err
				return
			}
			_, err = io.ReadAll(resp.Body)
			resp.Body.Close()
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("expected aborted upload after WaitTTL expiry, got nil")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("blocked upload did not terminate after WaitTTL expired")
		}
	})
}

func TestInAppBrowsersAreNotBots(t *testing.T) {
	for _, ua := range []string{
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 Safari Line/13.20.0",
		"Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36 Snapchat/12.70.0.40 (like Safari/604.1)",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Teams/1.6.00 Chrome/120.0 Electron/28.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Element/1.11.50 Chrome/120.0 Electron/28.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0",
		"curl/8.23.0",
	} {
		if isBotUA(ua) {
			t.Errorf("isBotUA(%q) = true, want false", ua)
		}
	}
}

func TestDotNamespacesRejected(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	for _, path := range []string{"/%2E/", "/%2e%2E", "/%2E%2E/?reserve"} {
		for _, method := range []string{http.MethodPut, http.MethodPost, http.MethodGet} {
			if rec := doReq(h, method, path, strings.NewReader("dots")); rec.Code != http.StatusBadRequest {
				t.Errorf("%s %s: status %d, want 400", method, path, rec.Code)
			}
		}
	}
	if active, _ := store.Stats(); active != 0 {
		t.Fatalf("dot namespaces created %d pipes", active)
	}
}

func TestPageQuotesCommandURLs(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))
	req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
	req.Header.Set("Accept", "text/html")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	for _, want := range []string{
		"cmd | curl -T- 'http://bin.test'",
		"curl -T- 'http://bin.test/name' &lt; file",
		"curl -T- 'http://bin.test/password/' &lt; file",
		"curl 'http://bin.test/name' &gt; file",
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("page missing %q", want)
		}
	}
}

func TestHostWithShellCharactersRejected(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))
	for host, want := range map[string]int{
		"x$(id).test":   http.StatusBadRequest,
		"":              http.StatusBadRequest,
		"x'y.test":      http.StatusBadRequest,
		"bin.test:8080": http.StatusOK,
		"[::1]:8080":    http.StatusOK,
		"my_host.lan":   http.StatusOK,
	} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Host = host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Errorf("Host %q: status %d, want %d", host, rec.Code, want)
		}
	}
}

// A request that declares a body it never sends must still get its response
// and release the connection.
func TestUnsentBodyDoesNotHoldConnection(t *testing.T) {
	old := unreadBodyTimeout
	unreadBodyTimeout = 200 * time.Millisecond
	defer func() { unreadBodyTimeout = old }()

	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	send := func(t *testing.T, method, target string) net.Conn {
		t.Helper()
		conn, err := net.Dial("tcp", ts.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		if _, err := fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: bin.test\r\nContent-Length: 10\r\n\r\n", method, target); err != nil {
			t.Fatal(err)
		}
		return conn
	}
	status := func(t *testing.T, conn net.Conn) int {
		t.Helper()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("no response to a request with an unsent body: %v", err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	t.Run("reserve", func(t *testing.T) {
		if got := status(t, send(t, "POST", "/?reserve&size=10")); got != http.StatusOK {
			t.Fatalf("status %d, want 200", got)
		}
	})
	t.Run("unsupported method", func(t *testing.T) {
		if got := status(t, send(t, "DELETE", "/")); got != http.StatusMethodNotAllowed {
			t.Fatalf("status %d, want 405", got)
		}
	})
	t.Run("second upload to a started reservation", func(t *testing.T) {
		resp, err := ts.Client().Post(ts.URL+"/?reserve&size=10", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		var res reserveResponse
		err = json.NewDecoder(resp.Body).Decode(&res)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		target := "/" + res.ID + "?token=" + res.Token
		send(t, "PUT", target)
		waitFor(t, func() bool { p, err := store.Lookup("", res.ID); return err == nil && p.Info().Total == 10 })
		if got := status(t, send(t, "PUT", target)); got != http.StatusConflict {
			t.Fatalf("status %d, want 409", got)
		}
	})
}

func TestHeadDoesNotAnnounceReservedSize(t *testing.T) {
	h, _ := newTestServer(t, Config{}, newTestStore(t))
	res := reservePipe(t, h, "/?reserve&size=42")
	rec := doReq(h, http.MethodHead, res.URL, nil)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Length") == "42" {
		t.Fatalf("HEAD before upload: status %d Content-Length %q", rec.Code, rec.Header().Get("Content-Length"))
	}
}

// A downloader that stops reading must not keep its handler blocked in a
// write after the idle timeout has killed the pipe.
func TestIdleKillInterruptsStalledDownload(t *testing.T) {
	const size = 32 << 20
	store := newTestStore(t, func(c *pipe.Config) {
		c.MaxBuffer = size
		c.MaxMemory = 2 * size
		c.WaitTTL = time.Minute
		c.IdleTimeout = 300 * time.Millisecond
	})
	h := New(Config{}, store, nil)
	dlDone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			defer close(dlDone)
		}
		h.ServeHTTP(w, r)
	}))
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/", bytes.NewReader(make([]byte, size)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	link, err := url.Parse(strings.TrimSpace(string(body)))
	if err != nil {
		t.Fatal(err)
	}

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET "+link.Path+" HTTP/1.1\r\nHost: bin.test\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-dlDone:
	case <-time.After(5 * time.Second):
		t.Fatal("download handler still blocked after the idle timeout killed the pipe")
	}
}
