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
		MaxSize:   0,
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
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	return New(cfg, store, logger), &buf
}

func TestRoutingAndMethods(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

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
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
			t.Fatalf("Content-Type = %q, want text/html", ct)
		}
		if v := rec.Header().Get("Vary"); v != "Accept" {
			t.Fatalf("Vary = %q, want Accept", v)
		}
		body := rec.Body.String()
		if !strings.Contains(html.UnescapeString(body), `href="data:image/svg+xml;base64,`) {
			t.Errorf("missing embedded favicon data URI in:\n%s", body)
		}
		if !strings.Contains(body, `id="pw"`) || strings.Contains(body, "required") {
			t.Errorf("want an optional password field on the open root page")
		}
		if !strings.Contains(body, `id="name"`) {
			t.Errorf("missing filename field")
		}
	})

	t.Run("root plain-text usage without text/html Accept", func(t *testing.T) {
		for _, accept := range []string{"", "*/*", "application/json", "text/html;q=0"} {
			rec := get("/", accept)
			if rec.Code != http.StatusOK {
				t.Fatalf("Accept=%q status = %d, want 200", accept, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
				t.Fatalf("Accept=%q Content-Type = %q, want text/plain", accept, ct)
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
				t.Errorf("GET %s from a browser: %d %q, want the HTML 404 page", target, rec.Code, rec.Header().Get("Content-Type"))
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
			req := httptest.NewRequest(method, "http://bin.test/", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s / status = %d, want 405", method, rec.Code)
			}
			if rec.Header().Get("Allow") == "" {
				t.Errorf("%s / missing Allow header", method)
			}
		}

		for _, method := range []string{http.MethodGet, http.MethodPut} {
			req := httptest.NewRequest(method, "http://bin.test/?reserve", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s /?reserve status = %d, want 405", method, rec.Code)
			}
		}
	})
}

func TestDirectUploadAndDownload(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

	upload := func(method, target, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "http://bin.test"+target, strings.NewReader(body)))
		return rec
	}
	download := func(link string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, link, nil))
		return rec
	}

	t.Run("POST form content-type keeps raw body bytes", func(t *testing.T) {
		payload := "a=1&b=hello%20world&c=foo+bar\n"
		req := httptest.NewRequest(http.MethodPost, "http://bin.test/", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("upload status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		link := strings.TrimSpace(rec.Body.String())
		if !strings.HasPrefix(link, "http://bin.test/") {
			t.Fatalf("unexpected link %q", link)
		}

		drec := download(link)
		if drec.Code != http.StatusOK {
			t.Fatalf("download status = %d, want 200", drec.Code)
		}
		if drec.Body.String() != payload {
			t.Fatalf("downloaded %q, want %q", drec.Body.String(), payload)
		}

		// Second GET after completion is 404.
		if drec2 := download(link); drec2.Code != http.StatusNotFound {
			t.Fatalf("second GET after completion status = %d, want 404", drec2.Code)
		}
	})

	t.Run("upload paths", func(t *testing.T) {
		cases := []struct {
			uploadPath string
			link       string // exact link, or prefix when random
			random     bool
			filename   string // expected Content-Disposition filename, "" = not checked
		}{
			{"/secret/", "http://bin.test/secret/", true, ""},
			{"/notes.txt", "http://bin.test/notes.txt", false, "notes.txt"},
			{"/secret/report.pdf", "http://bin.test/secret/report.pdf", false, "report.pdf"},
			{"/%61bc", "http://bin.test/abc", false, "abc"},
		}
		for _, tc := range cases {
			body := "hello from " + tc.uploadPath
			rec := upload(http.MethodPut, tc.uploadPath, body)
			if rec.Code != http.StatusOK {
				t.Fatalf("PUT %s status = %d, want 200: %s", tc.uploadPath, rec.Code, rec.Body.String())
			}
			link := strings.TrimSpace(rec.Body.String())
			if tc.random && (!strings.HasPrefix(link, tc.link) || len(link) == len(tc.link)) || !tc.random && link != tc.link {
				t.Fatalf("PUT %s link = %q, want %q (random %v)", tc.uploadPath, link, tc.link, tc.random)
			}
			if tc.random {
				// A random pipe in a namespace is not reachable from the root.
				id := strings.TrimPrefix(link, tc.link)
				if rootRec := download("http://bin.test/" + id); rootRec.Code != http.StatusNotFound {
					t.Fatalf("root GET /%s status = %d, want 404", id, rootRec.Code)
				}
			}
			drec := download(link)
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
		go func() {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "http://bin.test/taken", pr))
			first <- rec
		}()
		waitFor(t, func() bool { _, err := store.Lookup("", "taken"); return err == nil })

		if rec := upload(http.MethodPut, "/taken", "second"); rec.Code != http.StatusConflict {
			t.Fatalf("second upload to a live name: %d, want 409", rec.Code)
		}
		if rec := upload(http.MethodPost, "/taken?reserve", ""); rec.Code != http.StatusConflict {
			t.Fatalf("reserving a live name: %d, want 409", rec.Code)
		}
		if _, err := io.WriteString(pw, "first"); err != nil {
			t.Fatal(err)
		}
		pw.Close()
		<-first
		if drec := download("http://bin.test/taken"); drec.Body.String() != "first" {
			t.Fatalf("download of the first upload = %q", drec.Body.String())
		}
		if rec := upload(http.MethodPut, "/taken", "again"); rec.Code != http.StatusOK {
			t.Fatalf("upload after the name was freed: %d, want 200", rec.Code)
		}
	})
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestEarlyLinkHTTP1FullDuplex(t *testing.T) {
	store := newTestStore(t, func(c *pipe.Config) {
		c.MaxBuffer = pipe.MinBuffer
	})
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	pr, pw := io.Pipe()
	req, err := http.NewRequest(http.MethodPut, ts.URL+"/room/", pr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Expect", "100-continue")

	type uploadRes struct {
		resp *http.Response
		err  error
	}
	resCh := make(chan uploadRes, 1)
	go func() {
		resp, err := ts.Client().Do(req)
		resCh <- uploadRes{resp, err}
	}()

	// Response headers and the link line must arrive before the upload body ends.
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

	// Stream more data than MaxBuffer while downloading concurrently.
	want := bytes.Repeat([]byte("0123456789abcdef"), (pipe.MinBuffer/16)+128)
	writeErr := make(chan error, 1)
	go func() {
		_, err := pw.Write(want)
		_ = pw.Close()
		writeErr <- err
	}()

	dresp, err := ts.Client().Get(link)
	if err != nil {
		t.Fatalf("download GET failed: %v", err)
	}
	defer dresp.Body.Close()

	got, err := io.ReadAll(dresp.Body)
	if err != nil {
		t.Fatalf("read download body: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("downloaded %d bytes, want %d bytes", len(got), len(want))
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("upload write error: %v", err)
	}
	// Upload response body should reach clean EOF.
	rest, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("upload response trailing read error: %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("unexpected trailing response bytes: %q", rest)
	}
}

func TestReservedFlow(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

	do := func(method, target, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "http://bin.test"+target, strings.NewReader(body)))
		return rec
	}
	reserve := func(target string) reserveResponse {
		t.Helper()
		rec := do(http.MethodPost, target, "")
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

	if rec := do(http.MethodPost, "/?reserve&size=notanumber", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid size status = %d, want 400", rec.Code)
	}

	t.Run("random ID in a namespace", func(t *testing.T) {
		res := reserve("/team/?reserve&name=notes.txt&size=11")
		if res.ID == "" || len(res.Token) != 32 || res.URL != "http://bin.test/team/"+res.ID {
			t.Fatalf("unexpected reserve response: %+v", res)
		}
		path := "/team/" + res.ID

		if rec := do(http.MethodPut, path+"?token=wrong", "hello world"); rec.Code != http.StatusForbidden {
			t.Fatalf("wrong token status = %d, want 403", rec.Code)
		}
		if rec := do(http.MethodPut, "/team/?token="+res.Token, "x"); rec.Code != http.StatusBadRequest {
			t.Fatalf("token upload without a name status = %d, want 400", rec.Code)
		}
		if rec := do(http.MethodPut, "/team/zzzz?token="+res.Token, "x"); rec.Code != http.StatusNotFound {
			t.Fatalf("unknown id status = %d, want 404", rec.Code)
		}
		// Without the token, the reserved path is taken.
		if rec := do(http.MethodPut, path, "x"); rec.Code != http.StatusConflict {
			t.Fatalf("tokenless upload to a reserved path status = %d, want 409", rec.Code)
		}

		up := do(http.MethodPut, path+"?token="+res.Token, "hello world")
		if up.Code != http.StatusOK || strings.TrimSpace(up.Body.String()) != res.URL {
			t.Fatalf("reserved upload = %d %q, want 200 %q", up.Code, up.Body.String(), res.URL)
		}
		if rec := do(http.MethodPut, path+"?token="+res.Token, "again"); rec.Code != http.StatusConflict {
			t.Fatalf("duplicate reserved upload status = %d, want 409", rec.Code)
		}

		d := do(http.MethodGet, path, "")
		if d.Code != http.StatusOK || d.Body.String() != "hello world" {
			t.Fatalf("download = %d %q", d.Code, d.Body.String())
		}
		if cd := d.Header().Get("Content-Disposition"); cd != `inline; filename="notes.txt"` {
			t.Fatalf("Content-Disposition = %q, want inline; filename=\"notes.txt\"", cd)
		}
	})

	t.Run("chosen name", func(t *testing.T) {
		res := reserve("/photo.png?reserve&name=ignored.txt&size=5")
		if res.ID != "photo.png" || res.URL != "http://bin.test/photo.png" {
			t.Fatalf("unexpected reserve response: %+v", res)
		}
		if rec := do(http.MethodPost, "/photo.png?reserve&size=5", ""); rec.Code != http.StatusConflict {
			t.Fatalf("second reservation of the name status = %d, want 409", rec.Code)
		}
		if up := do(http.MethodPut, "/photo.png?token="+res.Token, "hello"); up.Code != http.StatusOK {
			t.Fatalf("reserved upload status = %d: %s", up.Code, up.Body.String())
		}
		d := do(http.MethodGet, "/photo.png", "")
		if d.Body.String() != "hello" || !strings.Contains(d.Header().Get("Content-Disposition"), `filename="photo.png"`) {
			t.Fatalf("download = %q, Content-Disposition %q", d.Body.String(), d.Header().Get("Content-Disposition"))
		}
	})
}

func TestConflictDuringTransferAndNotFoundAfter(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	// Create a reserved pipe so we control upload pacing.
	resRec := httptest.NewRecorder()
	h.ServeHTTP(resRec, httptest.NewRequest(http.MethodPost, ts.URL+"/?reserve&name=stream.txt", nil))
	var res reserveResponse
	if err := json.Unmarshal(resRec.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}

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

	// Write enough bytes to satisfy SniffLen so downloader gets headers while upload stays open.
	firstChunk := bytes.Repeat([]byte("A"), pipe.SniffLen)
	if _, err := pw.Write(firstChunk); err != nil {
		t.Fatal(err)
	}

	// First downloader claims and reads headers.
	dresp1, err := ts.Client().Get(ts.URL + "/" + res.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer dresp1.Body.Close()
	if dresp1.StatusCode != http.StatusOK {
		t.Fatalf("first GET status = %d, want 200", dresp1.StatusCode)
	}

	// Second GET and HEAD while transfer is in progress must return 409.
	dresp2, err := ts.Client().Get(ts.URL + "/" + res.ID)
	if err != nil {
		t.Fatal(err)
	}
	dresp2.Body.Close()
	if dresp2.StatusCode != http.StatusConflict {
		t.Fatalf("second GET during transfer status = %d, want 409", dresp2.StatusCode)
	}

	hresp, err := ts.Client().Head(ts.URL + "/" + res.ID)
	if err != nil {
		t.Fatal(err)
	}
	hresp.Body.Close()
	if hresp.StatusCode != http.StatusConflict {
		t.Fatalf("HEAD during transfer status = %d, want 409", hresp.StatusCode)
	}

	// Finish transfer.
	if _, err := pw.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()

	got, err := io.ReadAll(dresp1.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, append(firstChunk, []byte("tail")...)) {
		t.Fatalf("downloaded %d bytes, mismatch", len(got))
	}
	if err := <-upDone; err != nil {
		t.Fatalf("upload failed: %v", err)
	}

	// After completion, GET returns 404.
	dresp3, err := ts.Client().Get(ts.URL + "/" + res.ID)
	if err != nil {
		t.Fatal(err)
	}
	dresp3.Body.Close()
	if dresp3.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after completion status = %d, want 404", dresp3.StatusCode)
	}
}

func TestHeadDoesNotConsume(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

	// Reserve with filename and upload.
	resRec := httptest.NewRecorder()
	h.ServeHTTP(resRec, httptest.NewRequest(http.MethodPost, "http://bin.test/?reserve&name=pic.png&size=8", nil))
	var res reserveResponse
	_ = json.Unmarshal(resRec.Body.Bytes(), &res)

	upRec := httptest.NewRecorder()
	h.ServeHTTP(upRec, httptest.NewRequest(http.MethodPut, "http://bin.test/"+res.ID+"?token="+res.Token, strings.NewReader("12345678")))
	if upRec.Code != http.StatusOK {
		t.Fatalf("upload status = %d", upRec.Code)
	}

	for i := range 2 {
		hRec := httptest.NewRecorder()
		h.ServeHTTP(hRec, httptest.NewRequest(http.MethodHead, res.URL, nil))
		if hRec.Code != http.StatusOK {
			t.Fatalf("HEAD #%d status = %d, want 200", i+1, hRec.Code)
		}
		if hRec.Body.Len() != 0 {
			t.Fatalf("HEAD #%d returned body %q", i+1, hRec.Body.String())
		}
		if ct := hRec.Header().Get("Content-Type"); ct != "image/png" {
			t.Fatalf("HEAD Content-Type = %q, want image/png", ct)
		}
		if cl := hRec.Header().Get("Content-Length"); cl != "8" {
			t.Fatalf("HEAD Content-Length = %q, want 8", cl)
		}
	}

	// Actual GET still succeeds.
	gRec := httptest.NewRecorder()
	h.ServeHTTP(gRec, httptest.NewRequest(http.MethodGet, res.URL, nil))
	if gRec.Code != http.StatusOK || gRec.Body.String() != "12345678" {
		t.Fatalf("GET after HEAD: code=%d body=%q", gRec.Code, gRec.Body.String())
	}
}

func TestBotUserAgentsBlockedWithoutClaiming(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

	up := httptest.NewRecorder()
	h.ServeHTTP(up, httptest.NewRequest(http.MethodPut, "http://bin.test/", strings.NewReader("secret note")))
	link := strings.TrimSpace(up.Body.String())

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

	// Normal client still downloads the unconsumed pipe.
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
		store := newTestStore(t, func(c *pipe.Config) { c.MaxActive = 1 })
		h, _ := newTestServer(t, Config{}, store)

		up1 := httptest.NewRecorder()
		h.ServeHTTP(up1, httptest.NewRequest(http.MethodPut, "http://bin.test/", strings.NewReader("one")))
		if up1.Code != http.StatusOK {
			t.Fatalf("first upload status = %d, want 200", up1.Code)
		}

		up2 := httptest.NewRecorder()
		h.ServeHTTP(up2, httptest.NewRequest(http.MethodPut, "http://bin.test/", strings.NewReader("two")))
		if up2.Code != http.StatusServiceUnavailable {
			t.Fatalf("second upload status = %d, want 503", up2.Code)
		}

		res := httptest.NewRecorder()
		h.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "http://bin.test/?reserve", nil))
		if res.Code != http.StatusServiceUnavailable {
			t.Fatalf("reserve at MaxActive status = %d, want 503", res.Code)
		}
	})

	t.Run("413 at MaxSize", func(t *testing.T) {
		store := newTestStore(t, func(c *pipe.Config) { c.MaxSize = 10 })
		h, _ := newTestServer(t, Config{}, store)

		up := httptest.NewRecorder()
		h.ServeHTTP(up, httptest.NewRequest(http.MethodPut, "http://bin.test/", strings.NewReader("12345678901")))
		if up.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized direct upload status = %d, want 413", up.Code)
		}

		resBad := httptest.NewRecorder()
		h.ServeHTTP(resBad, httptest.NewRequest(http.MethodPost, "http://bin.test/?reserve&size=11", nil))
		if resBad.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized reserve status = %d, want 413", resBad.Code)
		}

		// Reserve with unknown size, then upload > MaxSize → 413.
		resOK := httptest.NewRecorder()
		h.ServeHTTP(resOK, httptest.NewRequest(http.MethodPost, "http://bin.test/?reserve", nil))
		var r reserveResponse
		_ = json.Unmarshal(resOK.Body.Bytes(), &r)

		upRes := httptest.NewRecorder()
		h.ServeHTTP(upRes, httptest.NewRequest(http.MethodPut, "http://bin.test/"+r.ID+"?token="+r.Token, strings.NewReader("12345678901")))
		if upRes.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized reserved upload status = %d, want 413", upRes.Code)
		}
	})
}

func TestUploadPasswords(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{
		UploadPasswords: []string{"alpha", "beta"},
	}, store)

	do := func(method, target string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "http://bin.test"+target, strings.NewReader("x")))
		return rec
	}

	// Uploads need a listed password as the first segment with more after it.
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
		if rec := do(tc.method, tc.target); rec.Code != http.StatusForbidden {
			t.Errorf("%s %s status = %d, want 403", tc.method, tc.target, rec.Code)
		}
	}

	// The root page keeps the form and requires the password.
	req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
	req.Header.Set("Accept", "text/html")
	page := httptest.NewRecorder()
	h.ServeHTTP(page, req)
	if body := page.Body.String(); !strings.Contains(body, "<form") || !strings.Contains(body, `id="pw" type="password" autocomplete="off" required`) {
		t.Errorf("root page should show the form with a required password field:\n%s", body)
	}
	if text := do(http.MethodGet, "/").Body.String(); !strings.Contains(text, "curl -T- http://bin.test/<password>/<name> < file") {
		t.Errorf("plain-text usage should show password uploads: %q", text)
	}

	// Random and named uploads under a listed password work; downloads need no password list.
	up := do(http.MethodPut, "/beta/")
	if up.Code != http.StatusOK {
		t.Fatalf("allowed upload status = %d, want 200", up.Code)
	}
	if drec := do(http.MethodGet, strings.TrimPrefix(strings.TrimSpace(up.Body.String()), "http://bin.test")); drec.Code != http.StatusOK || drec.Body.String() != "x" {
		t.Fatalf("download status=%d body=%q", drec.Code, drec.Body.String())
	}
	if rec := do(http.MethodPut, "/alpha/file.txt"); rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "http://bin.test/alpha/file.txt" {
		t.Fatalf("named upload under a password = %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPost, "/alpha/?reserve"); rec.Code != http.StatusOK {
		t.Fatalf("reserve under a password = %d", rec.Code)
	}
}

func TestDownloadContentTypeDispositionAndSecurityHeaders(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

	pngMagic := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 0}
	binMagic := []byte{0x00, 0x01, 0x02, 0x03, 0xff, 0xfe, 0xfd}

	cases := []struct {
		name     string
		fileName string
		payload  []byte
		wantCT   string
		wantCD   string
	}{
		{
			name:     "html served as text/plain inline",
			fileName: "index.html",
			payload:  []byte("<html><script>alert(1)</script></html>"),
			wantCT:   "text/plain; charset=utf-8",
			wantCD:   `inline; filename="index.html"`,
		},
		{
			name:     "json served as text/plain inline",
			fileName: "data.json",
			payload:  []byte(`{"ok":true}`),
			wantCT:   "text/plain; charset=utf-8",
			wantCD:   `inline; filename="data.json"`,
		},
		{
			name:     "png served as image/png inline",
			fileName: "photo.png",
			payload:  pngMagic,
			wantCT:   "image/png",
			wantCD:   `inline; filename="photo.png"`,
		},
		{
			name:     "svg served as image/svg+xml inline",
			fileName: "icon.svg",
			payload:  []byte(`<svg xmlns="http://www.w3.org/2000/svg"></svg>`),
			wantCT:   "image/svg+xml",
			wantCD:   `inline; filename="icon.svg"`,
		},
		{
			name:     "binary served as attachment",
			fileName: "blob.bin",
			payload:  binMagic,
			wantCT:   "application/octet-stream",
			wantCD:   `attachment; filename="blob.bin"`,
		},
		{
			name:     "non-ASCII filename gets ASCII fallback and RFC 5987 filename*",
			fileName: "café 日本.txt",
			payload:  []byte("bonjour"),
			wantCT:   "text/plain; charset=utf-8",
			wantCD:   `inline; filename="caf_ __.txt"; filename*=UTF-8''caf%C3%A9%20%E6%97%A5%E6%9C%AC.txt`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resRec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "http://bin.test/?reserve&name="+url.QueryEscape(tc.fileName), nil)
			h.ServeHTTP(resRec, req)
			if resRec.Code != http.StatusOK {
				t.Fatalf("reserve status = %d: %s", resRec.Code, resRec.Body.String())
			}
			var res reserveResponse
			_ = json.Unmarshal(resRec.Body.Bytes(), &res)

			upRec := httptest.NewRecorder()
			h.ServeHTTP(upRec, httptest.NewRequest(http.MethodPut, "http://bin.test/"+res.ID+"?token="+res.Token, bytes.NewReader(tc.payload)))
			if upRec.Code != http.StatusOK {
				t.Fatalf("upload status = %d: %s", upRec.Code, upRec.Body.String())
			}

			dRec := httptest.NewRecorder()
			h.ServeHTTP(dRec, httptest.NewRequest(http.MethodGet, res.URL, nil))
			if dRec.Code != http.StatusOK {
				t.Fatalf("download status = %d", dRec.Code)
			}
			if got := dRec.Header().Get("Content-Type"); got != tc.wantCT {
				t.Errorf("Content-Type = %q, want %q", got, tc.wantCT)
			}
			if got := dRec.Header().Get("Content-Disposition"); got != tc.wantCD {
				t.Errorf("Content-Disposition = %q, want %q", got, tc.wantCD)
			}
			if got := dRec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Errorf("X-Content-Type-Options = %q", got)
			}
			if got := dRec.Header().Get("Content-Security-Policy"); got != downloadCSP {
				t.Errorf("CSP = %q, want %q", got, downloadCSP)
			}
			if got := dRec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q", got)
			}
			if got := dRec.Header().Get("Referrer-Policy"); got != "no-referrer" {
				t.Errorf("Referrer-Policy = %q", got)
			}
		})
	}
}

func TestSanitizeFilename(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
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
		if got != tc.want {
			t.Errorf("sanitizeFilename(%q) = %q (len %d), want %q", tc.in, got, len(got), tc.want)
		}
		if len(got) > maxFilenameBytes {
			t.Errorf("sanitizeFilename(%q) len = %d > %d", tc.in, len(got), maxFilenameBytes)
		}
	}
}

func TestLinkBaseAndClientIP(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}

	t.Run("BaseURL wins and trims trailing slash", func(t *testing.T) {
		store := newTestStore(t)
		h, _ := newTestServer(t, Config{BaseURL: "https://bin.example.com///"}, store)

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "http://internal.local/", strings.NewReader("hi")))
		link := strings.TrimSpace(rec.Body.String())
		if !strings.HasPrefix(link, "https://bin.example.com/") || strings.Contains(link, "//internal") {
			t.Fatalf("unexpected link %q", link)
		}
	})

	t.Run("X-Forwarded-Proto honored only from trusted proxy", func(t *testing.T) {
		store := newTestStore(t)
		h, _ := newTestServer(t, Config{TrustedProxies: trusted}, store)

		// Untrusted peer spoofing X-Forwarded-Proto: https → still http.
		req1 := httptest.NewRequest(http.MethodPut, "http://bin.test/", strings.NewReader("hi"))
		req1.RemoteAddr = "203.0.113.5:5555"
		req1.Header.Set("X-Forwarded-Proto", "https")
		rec1 := httptest.NewRecorder()
		h.ServeHTTP(rec1, req1)
		if !strings.HasPrefix(strings.TrimSpace(rec1.Body.String()), "http://bin.test/") {
			t.Fatalf("untrusted XFP produced %q", rec1.Body.String())
		}

		// Trusted proxy with X-Forwarded-Proto: https → https.
		req2 := httptest.NewRequest(http.MethodPut, "http://bin.test/", strings.NewReader("hi"))
		req2.RemoteAddr = "10.1.2.3:5555"
		req2.Header.Set("X-Forwarded-Proto", "https")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if !strings.HasPrefix(strings.TrimSpace(rec2.Body.String()), "https://bin.test/") {
			t.Fatalf("trusted XFP produced %q", rec2.Body.String())
		}

		// Direct TLS uses https even if X-Forwarded-Proto is http.
		req3 := httptest.NewRequest(http.MethodPut, "https://bin.test/", strings.NewReader("hi"))
		req3.RemoteAddr = "10.1.2.3:5555"
		req3.TLS = &tls.ConnectionState{}
		req3.Header.Set("X-Forwarded-Proto", "http")
		rec3 := httptest.NewRecorder()
		h.ServeHTTP(rec3, req3)
		if !strings.HasPrefix(strings.TrimSpace(rec3.Body.String()), "https://bin.test/") {
			t.Fatalf("TLS request produced %q", rec3.Body.String())
		}
	})

	t.Run("Client IP from X-Forwarded-For", func(t *testing.T) {
		store := newTestStore(t)
		h, logBuf := newTestServer(t, Config{TrustedProxies: trusted}, store)

		cases := []struct {
			name       string
			remoteAddr string
			xff        string
			wantIP     string
		}{
			{"untrusted ignores XFF", "203.0.113.9:1234", "1.1.1.1", "203.0.113.9"},
			{"trusted picks right-most untrusted", "10.0.0.1:1234", "9.9.9.9, 198.51.100.7, 10.0.0.2", "198.51.100.7"},
			{"trusted all-trusted picks left-most", "10.0.0.1:1234", "10.0.0.3, 10.0.0.2", "10.0.0.3"},
			{"trusted ipv4-mapped ipv6 peer", "[::ffff:10.0.0.1]:1234", "198.51.100.42", "198.51.100.42"},
			{"trusted without XFF uses peer", "10.0.0.5:1234", "", "10.0.0.5"},
		}
		for _, tc := range cases {
			logBuf.Reset()
			req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
			req.RemoteAddr = tc.remoteAddr
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			h.ServeHTTP(httptest.NewRecorder(), req)
			line := logBuf.String()
			if !strings.Contains(line, "ip="+tc.wantIP) {
				t.Errorf("%s: log line %q does not contain ip=%s", tc.name, line, tc.wantIP)
			}
		}
	})
}

func TestLoggingOmitsSecrets(t *testing.T) {
	store := newTestStore(t)
	h, logBuf := newTestServer(t, Config{}, store)

	secretPW := "S3cr3tNamespacePassword"
	secretName := "super-confidential-payroll.txt"
	secretFile := "picked-file-name.pdf"
	secretBody := "TOP_SECRET_PAYLOAD_CONTENT_999"

	do := func(method, target, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "http://bin.test"+target, strings.NewReader(body)))
		return rec
	}

	// Random ID under a password: reserve, upload, head, download.
	var res reserveResponse
	_ = json.Unmarshal(do(http.MethodPost, "/"+secretPW+"/?reserve&name="+secretFile, "").Body.Bytes(), &res)
	do(http.MethodPut, "/"+secretPW+"/"+res.ID+"?token="+res.Token, secretBody)
	do(http.MethodHead, "/"+secretPW+"/"+res.ID, "")
	do(http.MethodGet, "/"+secretPW+"/"+res.ID, "")
	// Chosen name under a password: upload and download.
	do(http.MethodPut, "/"+secretPW+"/"+secretName, secretBody)
	do(http.MethodGet, "/"+secretPW+"/"+secretName, "")
	// Misses.
	do(http.MethodGet, "/"+secretPW+"/", "")
	do(http.MethodGet, "/"+secretName, "")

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

	// Reserve a pipe and start a slow upload that stays open after sending SniffLen.
	resRec := httptest.NewRecorder()
	h.ServeHTTP(resRec, httptest.NewRequest(http.MethodPost, ts.URL+"/?reserve&name=slow.bin", nil))
	var res reserveResponse
	_ = json.Unmarshal(resRec.Body.Bytes(), &res)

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

	// Start download, read initial bytes, then disconnect.
	ctx, cancel := context.WithCancel(context.Background())
	dreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/"+res.ID, nil)
	dresp, err := ts.Client().Do(dreq)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	if _, err := io.ReadFull(dresp.Body, buf); err != nil {
		t.Fatal(err)
	}
	cancel()
	dresp.Body.Close()

	// Pipe must be killed and removed from store promptly.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		active, _ := store.Stats()
		if active == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if active, _ := store.Stats(); active != 0 {
		t.Fatalf("pipe still active (%d) after downloader disconnected", active)
	}

	// Close upload pipe so goroutine exits cleanly.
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
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	pr, pw := io.Pipe()
	req, err := http.NewRequest(http.MethodPut, ts.URL+"/", pr)
	if err != nil {
		t.Fatal(err)
	}

	type uploadRes struct {
		resp *http.Response
		err  error
	}
	resCh := make(chan uploadRes, 1)
	go func() {
		resp, err := ts.Client().Do(req)
		resCh <- uploadRes{resp, err}
	}()

	// Write a first byte so the Go client flushes request headers immediately.
	writeErr := make(chan error, 1)
	go func() {
		_, err := pw.Write([]byte("chunk1-"))
		writeErr <- err
	}()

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
	link := strings.TrimSpace(linkLine)

	_, _ = pw.Write([]byte("chunk2"))
	_ = pw.Close()

	if _, err := io.ReadAll(br); err != nil {
		t.Fatalf("expected clean EOF on upload response, got: %v", err)
	}

	dresp, err := ts.Client().Get(link)
	if err != nil {
		t.Fatal(err)
	}
	defer dresp.Body.Close()
	got, err := io.ReadAll(dresp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "chunk1-chunk2" {
		t.Fatalf("downloaded %q, want %q", string(got), "chunk1-chunk2")
	}
}

func TestDirectUploadAbortsAfterEarlyLinkOnError(t *testing.T) {
	t.Run("chunked upload exceeding MaxSize aborts connection", func(t *testing.T) {
		store := newTestStore(t, func(c *pipe.Config) {
			c.MaxSize = 16
		})
		h, _ := newTestServer(t, Config{}, store)
		ts := httptest.NewServer(h)
		defer ts.Close()

		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write(bytes.Repeat([]byte("Z"), 1024))
			_ = pw.Close()
		}()

		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/", pr)
		resp, err := ts.Client().Do(req)
		if err != nil {
			// Transport may surface connection reset immediately.
			return
		}
		defer resp.Body.Close()

		// Reading the response body to EOF must fail because the server aborted
		// the handler after sending the early link.
		_, readErr := io.ReadAll(resp.Body)
		if readErr == nil {
			t.Fatalf("expected aborted upload response error, got clean EOF")
		}
	})

	t.Run("WaitTTL expiry interrupts blocked upload read", func(t *testing.T) {
		store := newTestStore(t, func(c *pipe.Config) {
			c.WaitTTL = 80 * time.Millisecond
		})
		h, _ := newTestServer(t, Config{}, store)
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

func TestNilLoggerAccepted(t *testing.T) {
	store := newTestStore(t)
	h := New(Config{}, store, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://bin.test/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestInAppBrowsersAreNotBots(t *testing.T) {
	uas := []string{
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 Safari Line/13.20.0",
		"Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36 Snapchat/12.70.0.40 (like Safari/604.1)",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Teams/1.6.00 Chrome/120.0 Electron/28.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Element/1.11.50 Chrome/120.0 Electron/28.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0",
		"curl/8.23.0",
	}
	for _, ua := range uas {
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
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(method, "http://bin.test"+path, strings.NewReader("dots")))
			if rec.Code != http.StatusBadRequest {
				t.Errorf("%s %s: status %d, want 400", method, path, rec.Code)
			}
		}
	}
	if active, _ := store.Stats(); active != 0 {
		t.Fatalf("dot namespaces created %d pipes", active)
	}
}

func TestPageQuotesCommandURLs(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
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
			t.Errorf("page missing %q:\n%s", want, rec.Body.String())
		}
	}
}

func TestHostWithShellCharactersRejected(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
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
		deadline := time.Now().Add(2 * time.Second)
		for {
			// Total is reported once the upload has started.
			if p, err := store.Lookup("", res.ID); err == nil && p.Info().Total == 10 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("first upload did not start")
			}
			time.Sleep(5 * time.Millisecond)
		}
		if got := status(t, send(t, "PUT", target)); got != http.StatusConflict {
			t.Fatalf("status %d, want 409", got)
		}
	})
}

func TestHeadDoesNotAnnounceReservedSize(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "http://bin.test/?reserve&size=42", nil))
	var res reserveResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, res.URL, nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Length") == "42" {
		t.Fatalf("HEAD before upload: status %d Content-Length %q", rec.Code, rec.Header().Get("Content-Length"))
	}
}

// A downloader that stops reading must not keep its handler blocked in a
// write after the idle timeout has killed the pipe.
func TestIdleKillInterruptsStalledDownload(t *testing.T) {
	const size = 32 << 20
	store := pipe.NewStore(pipe.Config{MaxBuffer: size, MaxActive: 4, MaxMemory: 2 * size, WaitTTL: time.Minute, IdleTimeout: 300 * time.Millisecond, IDLength: 4})
	defer store.Close()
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
