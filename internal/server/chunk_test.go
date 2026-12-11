package server

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"pipebin/internal/pipe"
)

type chunkClient struct {
	t    *testing.T
	url  string // link URL with token and total
	data []byte
}

func newChunkClient(t *testing.T, ts *httptest.Server, data []byte, store *pipe.Store) (*chunkClient, reserveResponse) {
	t.Helper()
	res := reservePipe(t, ts.Config.Handler, fmt.Sprintf("%s/?reserve&size=%d", ts.URL, len(data)))
	return &chunkClient{t: t, url: fmt.Sprintf("%s/%s?token=%s&total=%d", ts.URL, res.ID, res.Token, len(data)), data: data}, res
}

// put sends data[off:off+n] (n = 0 with want > 0 waits for room) and returns
// the status and the decoded state, if any.
func (c *chunkClient) put(off, n, want int64) (int, chunkState, string) {
	c.t.Helper()
	u := fmt.Sprintf("%s&offset=%d", c.url, off)
	if want > 0 {
		u += fmt.Sprintf("&want=%d", want)
	}
	req, _ := http.NewRequest(http.MethodPut, u, bytes.NewReader(c.data[off:off+n]))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatalf("PUT %s: %v", u, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var st chunkState
	_ = json.Unmarshal(body, &st)
	return resp.StatusCode, st, string(body)
}

// run uploads all data the way the web page does and returns the number of
// requests that waited for room.
func (c *chunkClient) run(chunk int64) int {
	c.t.Helper()
	var off, room int64
	waits := 0
	for {
		size := min(chunk, int64(len(c.data))-off)
		probe := room < size
		var code int
		var st chunkState
		var body string
		if probe {
			waits++
			code, st, body = c.put(off, 0, size)
		} else {
			code, st, body = c.put(off, size, 0)
		}
		if code != http.StatusOK {
			c.t.Fatalf("chunk at %d: %d %s", off, code, body)
		}
		off, room = st.Offset, st.Room
		if !probe && off == int64(len(c.data)) {
			return waits
		}
	}
}

func TestChunkedUploadLargerThanBuffer(t *testing.T) {
	store := newTestStore(t, func(c *pipe.Config) { c.MaxBuffer = pipe.MinBuffer })
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	data := make([]byte, 10*pipe.MinBuffer+123)
	_, _ = rand.Read(data)
	c, res := newChunkClient(t, ts, data, store)
	if res.Chunk != pipe.MinBuffer/2 {
		t.Fatalf("reserve chunk = %d, want half the %d-byte buffer", res.Chunk, pipe.MinBuffer)
	}

	waits := make(chan int, 1)
	go func() { waits <- c.run(res.Chunk) }()
	// The upload fills the buffer and then waits for room; no request is
	// held with an unsent body meanwhile.
	waitFor(t, func() bool { p, err := store.Lookup("", res.ID); return err == nil && p.Room() == 0 })
	time.Sleep(50 * time.Millisecond)

	resp, err := http.Get(res.URL)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("download = %d bytes (err %v), want %d identical bytes", len(got), err, len(data))
	}
	if resp.Header.Get("Content-Length") != fmt.Sprint(len(data)) {
		t.Fatalf("Content-Length = %q, want %d", resp.Header.Get("Content-Length"), len(data))
	}
	if n := <-waits; n == 0 {
		t.Fatal("upload never waited for room")
	}
}

func TestChunkWaitsForRoomAndResyncs(t *testing.T) {
	defer func(d time.Duration) { chunkHold = d }(chunkHold)
	chunkHold = 200 * time.Millisecond
	store := newTestStore(t, func(c *pipe.Config) { c.MaxBuffer = pipe.MinBuffer })
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	data := bytes.Repeat([]byte("x"), 3*pipe.MinBuffer)
	c, res := newChunkClient(t, ts, data, store)
	for off := int64(0); off < pipe.MinBuffer; off += pipe.MinBuffer / 2 {
		// The reply's room already accounts for the chunk.
		if code, st, body := c.put(off, pipe.MinBuffer/2, 0); code != http.StatusOK || st.Offset != off+pipe.MinBuffer/2 || st.Room != pipe.MinBuffer-st.Offset {
			t.Fatalf("chunk at %d = %d %s", off, code, body)
		}
	}

	// A wrong offset is refused with the accepted one.
	if code, st, _ := c.put(0, 10, 0); code != http.StatusConflict || st.Offset != pipe.MinBuffer {
		t.Fatalf("stale offset = %d %+v, want 409 with offset %d", code, st, pipe.MinBuffer)
	}
	// A chunk that does not fit is refused without being read.
	if code, st, _ := c.put(pipe.MinBuffer, 10, 0); code != http.StatusConflict || st.Offset != pipe.MinBuffer {
		t.Fatalf("chunk without room = %d %+v, want 409", code, st)
	}
	// Without a downloader, a wait for room ends after chunkHold with no room.
	start := time.Now()
	if code, st, _ := c.put(pipe.MinBuffer, 0, pipe.MinBuffer/2); code != http.StatusOK || st.Room != 0 || time.Since(start) < chunkHold {
		t.Fatalf("wait without downloader = %d %+v after %v", code, st, time.Since(start))
	}

	// With a downloader reading, the wait returns once the room is free.
	chunkHold = 5 * time.Second
	resp, err := http.Get(res.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := io.ReadFull(resp.Body, make([]byte, pipe.MinBuffer)); err != nil {
		t.Fatal(err)
	}
	if code, st, _ := c.put(pipe.MinBuffer, 0, pipe.MinBuffer/2); code != http.StatusOK || st.Room < pipe.MinBuffer/2 {
		t.Fatalf("wait with downloader = %d %+v, want room %d", code, st, pipe.MinBuffer/2)
	}
}

func TestChunkRequestValidation(t *testing.T) {
	store := newTestStore(t, func(c *pipe.Config) { c.MaxBuffer = pipe.MinBuffer })
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()
	data := make([]byte, 2*pipe.MinBuffer)
	_, res := newChunkClient(t, ts, data, store)

	do := func(target string, body []byte) (int, string) {
		req, _ := http.NewRequest(http.MethodPut, ts.URL+target, bytes.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(b))
	}
	base := fmt.Sprintf("/%s?token=%s", res.ID, res.Token)
	for _, tc := range []struct {
		target string
		body   []byte
		want   int
	}{
		{fmt.Sprintf("/%s?token=wrong&total=10&offset=0", res.ID), make([]byte, 10), http.StatusForbidden},
		{base + "&total=10&offset=x", nil, http.StatusBadRequest},
		{base + "&total=-1&offset=0", nil, http.StatusBadRequest},
		{base + "&total=10&offset=0&want=-1", nil, http.StatusBadRequest},
		{base + "&total=10&offset=5", make([]byte, 6), http.StatusBadRequest},                                          // past total
		{base + fmt.Sprintf("&total=%d&offset=0", len(data)), make([]byte, pipe.MinBuffer/2+1), http.StatusBadRequest}, // over the chunk size
		{fmt.Sprintf("/zzzz?token=%s&total=10&offset=0", res.Token), make([]byte, 10), http.StatusNotFound},            // no such pipe
		{fmt.Sprintf("/?token=%s&total=10&offset=0", res.Token), nil, http.StatusBadRequest},                           // no name
		{base + fmt.Sprintf("&total=10&offset=%d", math.MaxInt64), make([]byte, 1), http.StatusBadRequest},             // offset+size overflows
		{base + fmt.Sprintf("&total=%d&offset=0", len(data)+1), make([]byte, 1), http.StatusOK},                        // starts the upload
		{base + fmt.Sprintf("&total=%d&offset=1", len(data)), make([]byte, 1), http.StatusBadRequest},                  // total differs
		{base, []byte("plain"), http.StatusConflict},                                                                   // plain upload after chunks
	} {
		if code, body := do(tc.target, tc.body); code != tc.want {
			t.Errorf("PUT %s (%d bytes) = %d %q, want %d", tc.target, len(tc.body), code, body, tc.want)
		}
	}
}

func TestChunkedUploadExpiresWithoutDownloader(t *testing.T) {
	store := newTestStore(t, func(c *pipe.Config) {
		c.MaxBuffer = pipe.MinBuffer
		c.WaitTTL = 300 * time.Millisecond
	})
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()
	data := make([]byte, 2*pipe.MinBuffer)
	c, res := newChunkClient(t, ts, data, store)

	for off := int64(0); off < pipe.MinBuffer; off += pipe.MinBuffer / 2 {
		if code, _, body := c.put(off, pipe.MinBuffer/2, 0); code != http.StatusOK {
			t.Fatalf("chunk at %d = %d %s", off, code, body)
		}
	}
	// The wait for room ends when the wait TTL drops the upload.
	if code, _, body := c.put(pipe.MinBuffer, 0, pipe.MinBuffer/2); code != http.StatusGone {
		t.Fatalf("wait past the wait TTL = %d %s, want 410", code, body)
	}
	if code, _, _ := c.put(pipe.MinBuffer, 0, pipe.MinBuffer/2); code != http.StatusNotFound {
		t.Fatalf("after expiry = %d, want 404", code)
	}
	if active, reserved := store.Stats(); active != 0 || reserved != 0 {
		t.Fatalf("Stats = (%d, %d), want released", active, reserved)
	}
	if resp, err := http.Head(res.URL); err != nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("HEAD after expiry = %v %v", resp, err)
	}
}

// A first request without data reports why the upload cannot start instead
// of the room.
func TestChunkProbeReportsUploadStartErrors(t *testing.T) {
	store := newTestStore(t, func(c *pipe.Config) { c.MaxSize = 100 })
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()

	c, _ := newChunkClient(t, ts, make([]byte, 10), store)
	c.url = strings.Replace(c.url, "total=10", "total=101", 1)
	if code, _, body := c.put(0, 0, 1); code != http.StatusRequestEntityTooLarge {
		t.Errorf("probe over MaxSize = %d %s, want 413", code, body)
	}

	c, _ = newChunkClient(t, ts, make([]byte, 10), store)
	req, _ := http.NewRequest(http.MethodPut, strings.Replace(c.url, "&total=10", "", 1), strings.NewReader("plain"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("plain upload = %v %v", resp, err)
	}
	resp.Body.Close()
	if code, _, body := c.put(0, 0, 1); code != http.StatusConflict {
		t.Errorf("probe after a plain upload = %d %s, want 409", code, body)
	}
}

func TestEmptyChunkedUpload(t *testing.T) {
	store := newTestStore(t)
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()
	c, res := newChunkClient(t, ts, nil, store)
	if code, st, body := c.put(0, 0, 0); code != http.StatusOK || st.Offset != 0 {
		t.Fatalf("empty upload = %d %s", code, body)
	}
	resp, err := http.Get(res.URL)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("download = %v %v", resp, err)
	}
	if b, _ := io.ReadAll(resp.Body); len(b) != 0 {
		t.Fatalf("download = %q, want empty", b)
	}
	resp.Body.Close()
}

// A page that stops sending after a downloader attached is closed by the idle
// timeout; the downloader gets an error, not a short file.
func TestAbandonedChunkedUploadIdlesOut(t *testing.T) {
	store := newTestStore(t, func(c *pipe.Config) {
		c.MaxBuffer = pipe.MinBuffer
		c.IdleTimeout = 300 * time.Millisecond
	})
	h, _ := newTestServer(t, Config{}, store)
	ts := httptest.NewServer(h)
	defer ts.Close()
	data := make([]byte, 4*pipe.MinBuffer)
	c, res := newChunkClient(t, ts, data, store)
	if code, _, body := c.put(0, pipe.MinBuffer/2, 0); code != http.StatusOK {
		t.Fatalf("chunk = %d %s", code, body)
	}

	resp, err := http.Get(res.URL)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err == nil {
		t.Fatalf("download of an abandoned upload ended cleanly after %d bytes", len(got))
	}
	waitFor(t, func() bool { active, reserved := store.Stats(); return active == 0 && reserved == 0 })
	if code, _, _ := c.put(pipe.MinBuffer/2, 0, 1); code != http.StatusNotFound {
		t.Fatalf("chunk after idle close = %d, want 404", code)
	}
}
