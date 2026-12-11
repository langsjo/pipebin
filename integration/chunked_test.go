package integration_test

import (
	"bytes"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type reserved struct {
	ID    string `json:"id"`
	URL   string `json:"url"`
	Token string `json:"token"`
	Chunk int64  `json:"chunk"`
}

// insecureClient talks HTTP/1.1 to the test nginx, as browsers do on gorilla.
func insecureClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		TLSNextProto:    map[string]func(string, *tls.Conn) http.RoundTripper{},
	}}
}

func reserveVia(t *testing.T, c *http.Client, base string, size int) reserved {
	t.Helper()
	resp, err := c.Post(fmt.Sprintf("%s/?reserve&size=%d", base, size), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var res reserved
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil || resp.StatusCode != 200 {
		t.Fatalf("reserve = %d, %v", resp.StatusCode, err)
	}
	return res
}

// The web page's chunked upload through nginx: chunks are only sent when they
// fit, a full buffer is waited out with body-less requests, and the transfer
// completes byte-exact once a downloader starts.
func TestNginxChunkedUpload(t *testing.T) {
	t.Parallel()
	st := startStack(t, "PIPEBIN_MAX_BUFFER=4MiB")
	c := insecureClient()
	data := make([]byte, 20<<20+7)
	_, _ = rand.Read(data)
	res := reserveVia(t, c, st.baseURL, len(data))
	if res.Chunk != 2<<20 {
		t.Fatalf("chunk = %d, want half the 4 MiB buffer", res.Chunk)
	}
	base := fmt.Sprintf("%s/%s?token=%s&total=%d", st.baseURL, res.ID, res.Token, len(data))

	type result struct {
		maxBodyReq time.Duration
		maxWait    time.Duration // longest request without data after the first chunk
		err        error
	}
	done := make(chan result, 1)
	go func() {
		var r result
		var off, room int64
		for {
			size := min(res.Chunk, int64(len(data))-off)
			probe := room < size
			u := fmt.Sprintf("%s&offset=%d", base, off)
			var body io.Reader = http.NoBody
			if probe {
				u += fmt.Sprintf("&want=%d", size)
			} else {
				body = bytes.NewReader(data[off : off+size])
			}
			req, _ := http.NewRequest(http.MethodPut, u, body)
			start := time.Now()
			resp, err := c.Do(req)
			if err != nil {
				r.err = err
				done <- r
				return
			}
			var s struct{ Offset, Room int64 }
			err = json.NewDecoder(resp.Body).Decode(&s)
			resp.Body.Close()
			if resp.StatusCode != 200 || err != nil {
				r.err = fmt.Errorf("chunk at %d: status %d, %v", off, resp.StatusCode, err)
				done <- r
				return
			}
			if !probe {
				r.maxBodyReq = max(r.maxBodyReq, time.Since(start))
			} else if off > 0 {
				r.maxWait = max(r.maxWait, time.Since(start))
			}
			off, room = s.Offset, s.Room
			if !probe && off == int64(len(data)) {
				done <- r
				return
			}
		}
	}()

	time.Sleep(3 * time.Second) // the buffer is full and a wait for room is pending
	ctx := testCtx(t, 60*time.Second)
	out := filepath.Join(t.TempDir(), "out")
	if _, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", out, st.baseURL+"/"+res.ID); err != nil {
		t.Fatalf("download: %v %s", err, stderr)
	}
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	if got, _ := os.ReadFile(out); !bytes.Equal(got, data) {
		t.Fatalf("downloaded %d bytes, want %d identical bytes", len(got), len(data))
	}
	// The buffer fills at once; a request without data then stays pending
	// until the downloader frees room.
	if r.maxWait < 2*time.Second {
		t.Fatalf("longest wait for room took %v, want it held until the downloader started", r.maxWait)
	}
	// A request carrying a body never waits for the downloader, which starts
	// after 3 s.
	if r.maxBodyReq > 2*time.Second {
		t.Fatalf("slowest chunk took %v", r.maxBodyReq)
	}
}

// An uploader that disappears while the buffer is full cannot be detected: its
// FIN waits behind unsent data that the full pipe does not accept. A later
// downloader must then get an error, never a clean short download.
func TestNginxAbandonedUploadFailsDownload(t *testing.T) {
	t.Parallel()
	st := startStack(t, "PIPEBIN_MAX_BUFFER=4MiB")
	ctx := testCtx(t, 60*time.Second)
	in := filepath.Join(t.TempDir(), "in")
	writeRandomFile(t, in, 64<<20)
	res := reserveVia(t, insecureClient(), st.baseURL, 64<<20)

	up := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-T", in, fmt.Sprintf("%s/%s?token=%s", st.baseURL, res.ID, res.Token))
	time.Sleep(3 * time.Second)
	_ = up.cmd.Process.Kill()
	_ = up.wait()
	time.Sleep(time.Second)

	out := filepath.Join(t.TempDir(), "out")
	stdout, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-k", "--http1.1", "-o", out, "-w", "%{http_code}", st.baseURL+"/"+res.ID)
	fi, _ := os.Stat(out)
	if err == nil {
		t.Fatalf("download of an abandoned upload succeeded: status %s, %d bytes", stdout, fi.Size())
	}
	if !strings.Contains(string(stderr), "(18)") {
		t.Fatalf("download error = %v %s, want a partial-transfer error", err, stderr)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, _, _ := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-I", st.baseURL+"/"+res.ID)
		if status == 404 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("HEAD after the failed download = %d, want 404", status)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// nginx's HTTP/2 upstream may end an empty request body in a frame after the
// headers. A reply sent before that frame arrives must still reach the client;
// the race shows in a few of thousands of requests.
func TestNginxRepliesToEmptyRequests(t *testing.T) {
	t.Parallel()
	st := startStack(t, "PIPEBIN_MAX_ACTIVE=10000", "PIPEBIN_MAX_BUFFER=64KiB", "PIPEBIN_MAX_MEMORY=4GiB", "PIPEBIN_ID_LENGTH=8")
	c := insecureClient()
	for i := range 1500 {
		res := reserveVia(t, c, st.baseURL, 1)
		req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/%s?token=%s&total=1&offset=0&want=1", st.baseURL, res.ID, res.Token), http.NoBody)
		resp, err := c.Do(req)
		if err != nil {
			t.Fatalf("request %d without data: %v", i, err)
		}
		_, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || err != nil {
			t.Fatalf("request %d without data = %d, %v", i, resp.StatusCode, err)
		}
	}
}
