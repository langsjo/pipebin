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

	t.Run("root HTML page", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
		req.Header.Set("Accept", "text/html,application/xhtml+xml")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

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
		if !strings.Contains(body, `data-nsbase="/"`) {
			t.Errorf("missing data-nsbase=/ in page")
		}
		if !strings.Contains(body, `id="pw"`) {
			t.Errorf("expected password field on open root page")
		}
	})

	t.Run("root plain-text usage without text/html Accept", func(t *testing.T) {
		for _, accept := range []string{"", "*/*", "application/json", "text/html;q=0"} {
			req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
			if accept != "" {
				req.Header.Set("Accept", accept)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("Accept=%q status = %d, want 200", accept, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
				t.Fatalf("Accept=%q Content-Type = %q, want text/plain", accept, ct)
			}
			if !strings.Contains(rec.Body.String(), "http://bin.test/") {
				t.Errorf("Accept=%q usage missing base URL: %q", accept, rec.Body.String())
			}
		}
	})

	t.Run("namespace HTML page with encoded slash", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://bin.test/a%2Fb/", nil)
		req.Header.Set("Accept", "text/html")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `data-nsbase="/a%2Fb/"`) {
			t.Errorf("expected data-nsbase=\"/a%%2Fb/\", got body:\n%s", body)
		}
		if !strings.Contains(body, `data-ns="a/b"`) {
			t.Errorf("expected decoded data-ns=\"a/b\"")
		}
		if strings.Contains(body, `id="pw"`) {
			t.Errorf("namespace page must not show password input")
		}
	})

	t.Run("root list is 404", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://bin.test/?list", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})

	t.Run("single segment GET is ID lookup never namespace redirect", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://bin.test/myroom", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
		if loc := rec.Header().Get("Location"); loc != "" {
			t.Fatalf("unexpected redirect Location = %q", loc)
		}
	})

	t.Run("deeper GET paths and empty segments are 404", func(t *testing.T) {
		for _, target := range []string{"/a/b/c", "/a/b/", "//", "/a//b"} {
			req := httptest.NewRequest(http.MethodGet, "http://bin.test"+target, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Errorf("GET %s status = %d, want 404", target, rec.Code)
			}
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

		dreq := httptest.NewRequest(http.MethodGet, link, nil)
		drec := httptest.NewRecorder()
		h.ServeHTTP(drec, dreq)
		if drec.Code != http.StatusOK {
			t.Fatalf("download status = %d, want 200", drec.Code)
		}
		if drec.Body.String() != payload {
			t.Fatalf("downloaded %q, want %q", drec.Body.String(), payload)
		}

		// Second GET after completion is 404.
		drec2 := httptest.NewRecorder()
		h.ServeHTTP(drec2, httptest.NewRequest(http.MethodGet, link, nil))
		if drec2.Code != http.StatusNotFound {
			t.Fatalf("second GET after completion status = %d, want 404", drec2.Code)
		}
	})

	t.Run("PUT with namespace, extra segments ignored, and special characters", func(t *testing.T) {
		cases := []struct {
			uploadPath string
			wantPrefix string
			listPath   string
		}{
			{"/secret", "http://bin.test/secret/", "/secret/?list"},
			{"/secret/", "http://bin.test/secret/", "/secret/?list"},
			{"/secret/ignored/file.txt", "http://bin.test/secret/", "/secret/?list"},
			{"/a%2Fb/extra.bin", "http://bin.test/a%2Fb/", "/a%2Fb/?list"},
			{"/p%20w+1/ignored", "http://bin.test/p%20w+1/", "/p%20w+1/?list"},
		}

		for _, tc := range cases {
			body := "hello from " + tc.uploadPath
			req := httptest.NewRequest(http.MethodPut, "http://bin.test"+tc.uploadPath, strings.NewReader(body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("PUT %s status = %d, want 200: %s", tc.uploadPath, rec.Code, rec.Body.String())
			}
			link := strings.TrimSpace(rec.Body.String())
			if !strings.HasPrefix(link, tc.wantPrefix) {
				t.Fatalf("PUT %s link = %q, want prefix %q", tc.uploadPath, link, tc.wantPrefix)
			}

			// Pipe must not be visible in root namespace.
			id := strings.TrimPrefix(link, tc.wantPrefix)
			rootRec := httptest.NewRecorder()
			h.ServeHTTP(rootRec, httptest.NewRequest(http.MethodGet, "http://bin.test/"+id, nil))
			if rootRec.Code != http.StatusNotFound {
				t.Fatalf("cross-namespace root GET /%s status = %d, want 404", id, rootRec.Code)
			}

			// Visible in namespace list.
			lrec := httptest.NewRecorder()
			h.ServeHTTP(lrec, httptest.NewRequest(http.MethodGet, "http://bin.test"+tc.listPath, nil))
			if lrec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", tc.listPath, lrec.Code)
			}
			var items []listItem
			if err := json.Unmarshal(lrec.Body.Bytes(), &items); err != nil {
				t.Fatalf("decode list: %v", err)
			}
			found := false
			for _, it := range items {
				if it.ID == id && it.URL == link {
					found = true
				}
			}
			if !found {
				t.Fatalf("pipe %s not found in list %+v", id, items)
			}

			// Download from link succeeds.
			drec := httptest.NewRecorder()
			h.ServeHTTP(drec, httptest.NewRequest(http.MethodGet, link, nil))
			if drec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", link, drec.Code)
			}
			if drec.Body.String() != body {
				t.Fatalf("GET %s body = %q, want %q", link, drec.Body.String(), body)
			}
		}
	})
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

	// Invalid size is rejected.
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, httptest.NewRequest(http.MethodPost, "http://bin.test/?reserve&size=notanumber", nil))
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid size status = %d, want 400", badRec.Code)
	}

	// Reserve in namespace with filename and size.
	resRec := httptest.NewRecorder()
	h.ServeHTTP(resRec, httptest.NewRequest(http.MethodPost, "http://bin.test/team/?reserve&name=notes.txt&size=11", nil))
	if resRec.Code != http.StatusOK {
		t.Fatalf("reserve status = %d, want 200: %s", resRec.Code, resRec.Body.String())
	}
	if cc := resRec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("reserve Cache-Control = %q, want no-store", cc)
	}

	var res reserveResponse
	if err := json.Unmarshal(resRec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode reserve JSON: %v", err)
	}
	if res.ID == "" || len(res.Token) != 32 || res.URL != "http://bin.test/team/"+res.ID {
		t.Fatalf("unexpected reserve response: %+v", res)
	}

	// Wrong token → 403.
	wrongRec := httptest.NewRecorder()
	h.ServeHTTP(wrongRec, httptest.NewRequest(http.MethodPut, "http://bin.test/team/?id="+res.ID+"&token=wrong", strings.NewReader("hello world")))
	if wrongRec.Code != http.StatusForbidden {
		t.Fatalf("wrong token status = %d, want 403", wrongRec.Code)
	}

	// Missing id → 400; unknown id → 404.
	noIDRec := httptest.NewRecorder()
	h.ServeHTTP(noIDRec, httptest.NewRequest(http.MethodPut, "http://bin.test/team/?id=&token="+res.Token, strings.NewReader("x")))
	if noIDRec.Code != http.StatusBadRequest {
		t.Fatalf("empty id status = %d, want 400", noIDRec.Code)
	}
	missingRec := httptest.NewRecorder()
	h.ServeHTTP(missingRec, httptest.NewRequest(http.MethodPut, "http://bin.test/team/?id=zzzz&token="+res.Token, strings.NewReader("x")))
	if missingRec.Code != http.StatusNotFound {
		t.Fatalf("unknown id status = %d, want 404", missingRec.Code)
	}

	// Valid upload → 200 with link.
	upRec := httptest.NewRecorder()
	h.ServeHTTP(upRec, httptest.NewRequest(http.MethodPut, "http://bin.test/team/?id="+res.ID+"&token="+res.Token, strings.NewReader("hello world")))
	if upRec.Code != http.StatusOK {
		t.Fatalf("reserved upload status = %d, want 200: %s", upRec.Code, upRec.Body.String())
	}
	if strings.TrimSpace(upRec.Body.String()) != res.URL {
		t.Fatalf("reserved upload body = %q, want %q", upRec.Body.String(), res.URL+"\n")
	}

	// Duplicate upload → 409.
	dupRec := httptest.NewRecorder()
	h.ServeHTTP(dupRec, httptest.NewRequest(http.MethodPut, "http://bin.test/team/?id="+res.ID+"&token="+res.Token, strings.NewReader("again")))
	if dupRec.Code != http.StatusConflict {
		t.Fatalf("duplicate reserved upload status = %d, want 409", dupRec.Code)
	}

	// Download returns payload and sanitized filename.
	dRec := httptest.NewRecorder()
	h.ServeHTTP(dRec, httptest.NewRequest(http.MethodGet, res.URL, nil))
	if dRec.Code != http.StatusOK {
		t.Fatalf("download status = %d, want 200", dRec.Code)
	}
	if dRec.Body.String() != "hello world" {
		t.Fatalf("download body = %q, want %q", dRec.Body.String(), "hello world")
	}
	if cd := dRec.Header().Get("Content-Disposition"); cd != `inline; filename="notes.txt"` {
		t.Fatalf("Content-Disposition = %q, want inline; filename=\"notes.txt\"", cd)
	}
}

func TestListAndClaimRemovesFromList(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)

	// Empty list encodes as [], not null.
	rec0 := httptest.NewRecorder()
	h.ServeHTTP(rec0, httptest.NewRequest(http.MethodGet, "http://bin.test/box/?list", nil))
	if rec0.Code != http.StatusOK {
		t.Fatalf("empty list status = %d, want 200", rec0.Code)
	}
	if cc := rec0.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("list Cache-Control = %q, want no-store", cc)
	}
	if strings.TrimSpace(rec0.Body.String()) != "[]" {
		t.Fatalf("empty list body = %q, want []", rec0.Body.String())
	}

	// Upload two items.
	up1 := httptest.NewRecorder()
	h.ServeHTTP(up1, httptest.NewRequest(http.MethodPut, "http://bin.test/box/", strings.NewReader("first")))
	link1 := strings.TrimSpace(up1.Body.String())
	id1 := strings.TrimPrefix(link1, "http://bin.test/box/")

	up2 := httptest.NewRecorder()
	h.ServeHTTP(up2, httptest.NewRequest(http.MethodPut, "http://bin.test/box/", strings.NewReader("second")))
	link2 := strings.TrimSpace(up2.Body.String())
	id2 := strings.TrimPrefix(link2, "http://bin.test/box/")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://bin.test/box/?list", nil))
	var items []listItem
	if err := json.Unmarshal(rec.Body.Bytes(), &items); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(items) != 2 || items[0].ID != id1 || items[1].ID != id2 {
		t.Fatalf("list = %+v, want [%s, %s] oldest first", items, id1, id2)
	}
	if items[0].Size != 5 || items[0].Total != 5 || items[0].URL != link1 {
		t.Fatalf("unexpected first item: %+v", items[0])
	}

	// Claim first pipe via download; it disappears from list.
	drec := httptest.NewRecorder()
	h.ServeHTTP(drec, httptest.NewRequest(http.MethodGet, link1, nil))
	if drec.Code != http.StatusOK {
		t.Fatalf("download 1 status = %d, want 200", drec.Code)
	}

	recAfter := httptest.NewRecorder()
	h.ServeHTTP(recAfter, httptest.NewRequest(http.MethodGet, "http://bin.test/box/?list", nil))
	items = nil
	if err := json.Unmarshal(recAfter.Body.Bytes(), &items); err != nil {
		t.Fatalf("decode list after claim: %v", err)
	}
	if len(items) != 1 || items[0].ID != id2 {
		t.Fatalf("list after claim = %+v, want only %s", items, id2)
	}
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
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/?id="+res.ID+"&token="+res.Token, pr)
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
	h.ServeHTTP(upRec, httptest.NewRequest(http.MethodPut, "http://bin.test/?id="+res.ID+"&token="+res.Token, strings.NewReader("12345678")))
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
		h.ServeHTTP(upRes, httptest.NewRequest(http.MethodPut, "http://bin.test/?id="+r.ID+"&token="+r.Token, strings.NewReader("12345678901")))
		if upRes.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized reserved upload status = %d, want 413", upRes.Code)
		}
	})
}

func TestUploadPasswords(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{
		UploadPasswords: []string{"alpha", "beta/gamma"},
	}, store)

	// Disallowed uploads and reserves return 403.
	denied := []struct {
		method string
		path   string
	}{
		{http.MethodPut, "/"},
		{http.MethodPost, "/"},
		{http.MethodPost, "/?reserve"},
		{http.MethodPut, "/wrong/"},
		{http.MethodPost, "/wrong/?reserve"},
	}
	for _, tc := range denied {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, "http://bin.test"+tc.path, strings.NewReader("x")))
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s %s status = %d, want 403", tc.method, tc.path, rec.Code)
		}
	}

	// Root HTML and plain-text pages show disabled note with no form.
	rootHTML := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://bin.test/", nil)
	req.Header.Set("Accept", "text/html")
	h.ServeHTTP(rootHTML, req)
	if rootHTML.Code != http.StatusOK {
		t.Fatalf("GET / HTML status = %d", rootHTML.Code)
	}
	if !strings.Contains(rootHTML.Body.String(), "Uploads are disabled here.") {
		t.Errorf("root HTML missing disabled note")
	}
	if strings.Contains(rootHTML.Body.String(), "<form") {
		t.Errorf("root HTML must not render upload form when disabled")
	}

	rootText := httptest.NewRecorder()
	h.ServeHTTP(rootText, httptest.NewRequest(http.MethodGet, "http://bin.test/", nil))
	if !strings.Contains(rootText.Body.String(), "Uploads are disabled here.") {
		t.Errorf("root plain-text usage missing disabled note")
	}

	// Disallowed namespace page shows disabled note and no form.
	wrongPage := httptest.NewRecorder()
	h.ServeHTTP(wrongPage, httptest.NewRequest(http.MethodGet, "http://bin.test/wrong/", nil))
	if !strings.Contains(wrongPage.Body.String(), "Uploads are disabled here.") || strings.Contains(wrongPage.Body.String(), "<form") {
		t.Errorf("disallowed namespace page should show disabled note without form")
	}

	// Allowed namespace page shows form without disabled note.
	okPage := httptest.NewRecorder()
	h.ServeHTTP(okPage, httptest.NewRequest(http.MethodGet, "http://bin.test/alpha/", nil))
	if !strings.Contains(okPage.Body.String(), "<form") || strings.Contains(okPage.Body.String(), "Uploads are disabled here.") {
		t.Errorf("allowed namespace page should render upload form")
	}

	// Allowed upload, list, and download succeed (including slash in password).
	up := httptest.NewRecorder()
	h.ServeHTTP(up, httptest.NewRequest(http.MethodPut, "http://bin.test/beta%2Fgamma/", strings.NewReader("allowed")))
	if up.Code != http.StatusOK {
		t.Fatalf("allowed upload status = %d, want 200", up.Code)
	}
	link := strings.TrimSpace(up.Body.String())

	lrec := httptest.NewRecorder()
	h.ServeHTTP(lrec, httptest.NewRequest(http.MethodGet, "http://bin.test/beta%2Fgamma/?list", nil))
	if lrec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200", lrec.Code)
	}

	drec := httptest.NewRecorder()
	h.ServeHTTP(drec, httptest.NewRequest(http.MethodGet, link, nil))
	if drec.Code != http.StatusOK || drec.Body.String() != "allowed" {
		t.Fatalf("download status=%d body=%q", drec.Code, drec.Body.String())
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
			h.ServeHTTP(upRec, httptest.NewRequest(http.MethodPut, "http://bin.test/?id="+res.ID+"&token="+res.Token, bytes.NewReader(tc.payload)))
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
	secretFile := "super-confidential-payroll.txt"
	secretBody := "TOP_SECRET_PAYLOAD_CONTENT_999"

	// Page, reserve, upload, list, head, download, and mistyped password as single-segment GET.
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "http://bin.test/"+secretPW+"/", nil))

	resRec := httptest.NewRecorder()
	h.ServeHTTP(resRec, httptest.NewRequest(http.MethodPost, "http://bin.test/"+secretPW+"/?reserve&name="+secretFile, nil))
	var res reserveResponse
	_ = json.Unmarshal(resRec.Body.Bytes(), &res)

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPut, "http://bin.test/"+secretPW+"/?id="+res.ID+"&token="+res.Token, strings.NewReader(secretBody)))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "http://bin.test/"+secretPW+"/?list", nil))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodHead, res.URL, nil))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, res.URL, nil))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "http://bin.test/"+secretPW, nil))

	logs := logBuf.String()
	for _, forbidden := range []string{secretPW, res.Token, secretFile, secretBody} {
		if strings.Contains(logs, forbidden) {
			t.Errorf("logs leaked %q:\n%s", forbidden, logs)
		}
	}

	lines := strings.Split(strings.TrimSpace(logs), "\n")
	if len(lines) != 7 {
		t.Fatalf("expected 7 log lines, got %d:\n%s", len(lines), logs)
	}
	for i, line := range lines {
		for _, key := range []string{"method=", "route=", "id=", "ns=", "bytes=", "dur=", "status=", "ip="} {
			if !strings.Contains(line, key) {
				t.Errorf("line %d missing %q: %s", i, key, line)
			}
		}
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
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/?id="+res.ID+"&token="+res.Token, pr)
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
	req := httptest.NewRequest(http.MethodGet, "http://bin.test/pro$x/", nil)
	req.Header.Set("Accept", "text/html")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "curl -T- 'http://bin.test/pro$x/'") {
		t.Fatalf("namespace URL not shell-quoted in page:\n%s", rec.Body.String())
	}
}

func TestHostWithShellCharactersRejected(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	for host, want := range map[string]int{
		"x$(id).test":   http.StatusBadRequest,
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
		target := "/?id=" + res.ID + "&token=" + res.Token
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
