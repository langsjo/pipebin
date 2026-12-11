package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNginxBasicUploads(t *testing.T) {
	t.Parallel()
	st := startStack(t)

	t.Run("stdin_chunked", func(t *testing.T) {
		ctx := testCtx(t, 20*time.Second)
		payload := bytes.Repeat([]byte("stdin upload line\n"), 4096)
		_, body := expectStatus(t, ctx, bytes.NewReader(payload), 200, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
		link := strings.TrimSpace(string(body))
		assertLinkPrefix(t, link, st.baseURL+"/")

		_, dlBody := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", link)
		if !bytes.Equal(dlBody, payload) {
			t.Fatalf("downloaded %d bytes (sha256=%s), want %d bytes (sha256=%s)",
				len(dlBody), sha256Bytes(dlBody), len(payload), sha256Bytes(payload))
		}
	})

	fileUpload := func(t *testing.T, uploadArgs func(string) []string) {
		ctx := testCtx(t, 20*time.Second)
		inPath := filepath.Join(t.TempDir(), "upload.dat")
		wantHash := writeRandomFile(t, inPath, 512<<10)

		args := append([]string{"-k", "--http1.1"}, append(uploadArgs(inPath), st.baseURL+"/")...)
		_, body := expectStatus(t, ctx, nil, 200, args...)
		link := strings.TrimSpace(string(body))
		assertLinkPrefix(t, link, st.baseURL+"/")

		outPath := filepath.Join(t.TempDir(), "downloaded.dat")
		if _, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", outPath, link); err != nil {
			t.Fatalf("download failed: %v\nstderr: %s", err, stderr)
		}
		if gotHash := sha256File(t, outPath); gotHash != wantHash {
			t.Fatalf("sha256 mismatch: got %s, want %s", gotHash, wantHash)
		}
	}

	t.Run("file_put", func(t *testing.T) {
		fileUpload(t, func(p string) []string { return []string{"-T", p} })
	})
	t.Run("file_data_binary", func(t *testing.T) {
		fileUpload(t, func(p string) []string { return []string{"--data-binary", "@" + p} })
	})
}

func TestNginxEarlyLinkAndStreaming(t *testing.T) {
	t.Parallel()
	st := startStack(t)
	ctx := testCtx(t, 60*time.Second)

	part1, part2 := make([]byte, 1<<20), make([]byte, 1<<20)
	_, _ = rand.Read(part1)
	_, _ = rand.Read(part2)

	up := startCurlStream(t, ctx, true, "-sS", "-k", "--http1.1", "-N", "-T", "-", st.baseURL+"/")
	if _, err := up.stdin.Write(part1); err != nil {
		t.Fatalf("write part1: %v", err)
	}

	// curl reads the response only between reads of its stdin, so a link
	// that arrives while curl is blocked on an idle stdin shows up with the
	// next input. Trickle part2 so the link must appear while stdin is open.
	trickleDone := make(chan error, 1)
	go func() {
		for off := 0; off < len(part2); off += 16 << 10 {
			if _, err := up.stdin.Write(part2[off : off+16<<10]); err != nil {
				trickleDone <- err
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		trickleDone <- nil
	}()

	link := readLineTimeout(t, up.stdout, 10*time.Second)
	assertLinkPrefix(t, link, st.baseURL+"/")
	select {
	case <-up.done:
		t.Fatalf("upload curl exited prematurely while stdin was open: %v\nstderr: %s", up.waitErr, up.stderr.String())
	default:
	}

	dl := startCurlStream(t, ctx, false, "-sS", "-f", "-k", "--http1.1", "-N", link)
	earlyBuf := make([]byte, 64<<10)
	earlyDone := make(chan error, 1)
	go func() { _, err := io.ReadFull(dl.stdout, earlyBuf); earlyDone <- err }()
	select {
	case err := <-earlyDone:
		if err != nil {
			t.Fatalf("read early streamed bytes: %v\nstderr: %s", err, dl.stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for downloader to receive bytes before upload completed")
	}

	select {
	case <-up.done:
		t.Fatalf("upload curl exited before stdin closed: %v\nstderr: %s", up.waitErr, up.stderr.String())
	default:
	}

	if err := <-trickleDone; err != nil {
		t.Fatalf("write part2: %v", err)
	}
	if err := up.stdin.Close(); err != nil {
		t.Fatalf("close upload stdin: %v", err)
	}
	rest, err := io.ReadAll(dl.stdout)
	if err != nil {
		t.Fatalf("read remaining download bytes: %v", err)
	}
	if err := dl.wait(); err != nil {
		t.Fatalf("download curl failed: %v\nstderr: %s", err, dl.stderr.String())
	}
	if err := up.wait(); err != nil {
		t.Fatalf("upload curl failed: %v\nstderr: %s", err, up.stderr.String())
	}
	got, want := append(earlyBuf, rest...), append(part1, part2...)
	if !bytes.Equal(got, want) {
		t.Fatalf("streamed payload mismatch: got %d bytes (sha256=%s), want %d bytes (sha256=%s)",
			len(got), sha256Bytes(got), len(want), sha256Bytes(want))
	}
}

func TestNginxLargeBackpressure(t *testing.T) {
	t.Parallel()
	st := startStack(t, "PIPEBIN_MAX_BUFFER=4MiB", "PIPEBIN_MAX_MEMORY=32MiB")
	ctx := testCtx(t, 90*time.Second)

	inPath := filepath.Join(t.TempDir(), "large.bin")
	wantHash := writeRandomFile(t, inPath, 24<<20)

	up := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-N", "-T", inPath, st.baseURL+"/")
	link := readLineTimeout(t, up.stdout, 10*time.Second)
	assertLinkPrefix(t, link, st.baseURL+"/")

	select {
	case <-up.done:
		t.Fatalf("upload curl finished early without a downloader: %v\nstderr: %s", up.waitErr, up.stderr.String())
	case <-time.After(2 * time.Second):
	}

	outPath := filepath.Join(t.TempDir(), "large-out.bin")
	if _, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", outPath, link); err != nil {
		t.Fatalf("download 24MiB failed: %v\nstderr: %s", err, stderr)
	}
	waitCurlExit(t, up, 15*time.Second, false)
	if gotHash := sha256File(t, outPath); gotHash != wantHash {
		t.Fatalf("24MiB sha256 mismatch: got %s, want %s", gotHash, wantHash)
	}
}

func TestNginxIdleOver60s(t *testing.T) {
	t.Parallel()
	st := startStack(t, "PIPEBIN_MAX_BUFFER=4MiB", "PIPEBIN_MAX_MEMORY=32MiB", "PIPEBIN_WAIT_TTL=5m")

	const idleWait = 70 * time.Second
	var wg sync.WaitGroup
	wg.Add(2)

	// (1) Large upload blocked on backpressure for 70s with no downloader, then downloaded.
	go func() {
		defer wg.Done()
		ctx := testCtx(t, 150*time.Second)
		inPath := filepath.Join(t.TempDir(), "idle-large.bin")
		wantHash := writeRandomFile(t, inPath, 16<<20)

		up := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-N", "-T", inPath, st.baseURL+"/")
		link := readLineTimeout(t, up.stdout, 10*time.Second)
		assertLinkPrefix(t, link, st.baseURL+"/")

		select {
		case <-up.done:
			t.Errorf("idle backpressure upload exited during 70s wait: %v\nstderr: %s", up.waitErr, up.stderr.String())
			return
		case <-time.After(idleWait):
		}

		outPath := filepath.Join(t.TempDir(), "idle-large-out.bin")
		if _, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", outPath, link); err != nil {
			t.Errorf("download after 70s backpressure idle failed: %v\nstderr: %s", err, stderr)
			return
		}
		select {
		case <-up.done:
			if up.waitErr != nil {
				t.Errorf("upload exited with error after 70s idle download: %v\nstderr: %s", up.waitErr, up.stderr.String())
				return
			}
		case <-time.After(15 * time.Second):
			t.Error("upload did not exit after download completed")
			return
		}
		if gotHash := sha256File(t, outPath); gotHash != wantHash {
			t.Errorf("idle backpressure sha256 mismatch: got %s, want %s", gotHash, wantHash)
		}
	}()

	// (2) Downloader waiting 70s on an uploader whose stdin is held open sending nothing.
	go func() {
		defer wg.Done()
		ctx := testCtx(t, 150*time.Second)
		up, link, part1 := startCurlStdinAndGetLink(t, ctx, st.baseURL+"/")
		if link == "" {
			return
		}
		assertLinkPrefix(t, link, st.baseURL+"/")

		dl := startCurlStream(t, ctx, false, "-sS", "-f", "-k", "--http1.1", "-N", link)
		gotPart1 := make([]byte, len(part1))
		if _, err := io.ReadFull(dl.stdout, gotPart1); err != nil {
			t.Errorf("read part1 from downloader: %v\nstderr: %s", err, dl.stderr.String())
			return
		}

		timer := time.NewTimer(idleWait)
		defer timer.Stop()
		select {
		case <-up.done:
			t.Errorf("idle stdin upload exited during 70s wait: %v\nstderr: %s", up.waitErr, up.stderr.String())
			return
		case <-dl.done:
			t.Errorf("idle waiting downloader exited during 70s wait: %v\nstderr: %s", dl.waitErr, dl.stderr.String())
			return
		case <-timer.C:
		}

		part2 := make([]byte, 256<<10)
		_, _ = rand.Read(part2)
		if _, err := up.stdin.Write(part2); err != nil {
			t.Errorf("write payload after 70s idle: %v", err)
			return
		}
		if err := up.stdin.Close(); err != nil {
			t.Errorf("close stdin after 70s idle: %v", err)
			return
		}
		gotPart2, err := io.ReadAll(dl.stdout)
		if err != nil {
			t.Errorf("read downloader stdout after 70s idle: %v", err)
			return
		}
		if err := dl.wait(); err != nil {
			t.Errorf("downloader failed after 70s idle: %v\nstderr: %s", err, dl.stderr.String())
			return
		}
		if err := up.wait(); err != nil {
			t.Errorf("uploader failed after 70s idle: %v\nstderr: %s", err, up.stderr.String())
			return
		}
		if got, want := append(gotPart1, gotPart2...), append(part1, part2...); !bytes.Equal(got, want) {
			t.Errorf("idle downloader payload mismatch: got %d bytes (sha256=%s), want %d bytes (sha256=%s)",
				len(got), sha256Bytes(got), len(want), sha256Bytes(want))
		}
	}()

	wg.Wait()
}

func TestNginxStatusPaths(t *testing.T) {
	t.Parallel()

	t.Run("second_get_409_and_after_complete_404", func(t *testing.T) {
		t.Parallel()
		st := startStack(t)
		ctx := testCtx(t, 60*time.Second)

		up, link, part1 := startCurlStdinAndGetLink(t, ctx, st.baseURL+"/")
		if link == "" {
			return
		}
		part2 := bytes.Repeat([]byte("B"), 16<<10)
		assertLinkPrefix(t, link, st.baseURL+"/")

		dl1 := startCurlStream(t, ctx, false, "-sS", "-f", "-k", "--http1.1", "-N", link)
		firstChunk := make([]byte, len(part1))
		if _, err := io.ReadFull(dl1.stdout, firstChunk); err != nil {
			t.Fatalf("dl1 read first chunk: %v\nstderr: %s", err, dl1.stderr.String())
		}

		expectStatus(t, ctx, nil, 409, "-k", "--http1.1", link)

		if _, err := up.stdin.Write(part2); err != nil {
			t.Fatal(err)
		}
		if err := up.stdin.Close(); err != nil {
			t.Fatal(err)
		}
		rest, err := io.ReadAll(dl1.stdout)
		if err != nil {
			t.Fatal(err)
		}
		if err := dl1.wait(); err != nil {
			t.Fatalf("dl1 failed: %v\nstderr: %s", err, dl1.stderr.String())
		}
		if err := up.wait(); err != nil {
			t.Fatalf("upload failed: %v\nstderr: %s", err, up.stderr.String())
		}
		if !bytes.Equal(append(firstChunk, rest...), append(part1, part2...)) {
			t.Fatal("dl1 payload mismatch")
		}
		expectStatus(t, ctx, nil, 404, "-k", "--http1.1", link)
	})

	t.Run("bot_ua_403_does_not_consume", func(t *testing.T) {
		t.Parallel()
		st := startStack(t)
		ctx := testCtx(t, 30*time.Second)

		payload := []byte("secret link preview content\n")
		_, body := expectStatus(t, ctx, bytes.NewReader(payload), 200, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
		link := strings.TrimSpace(string(body))

		for _, ua := range []string{"Slackbot-LinkExpanding 1.0", "Mozilla/5.0 (compatible; Discordbot/2.0)"} {
			expectStatus(t, ctx, nil, 403, "-k", "--http1.1", "-A", ua, link)
		}
		_, dlBody := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", link)
		if !bytes.Equal(dlBody, payload) {
			t.Fatalf("downloaded %q, want %q", dlBody, payload)
		}
	})

	t.Run("max_active_503", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_MAX_ACTIVE=2")
		ctx := testCtx(t, 30*time.Second)

		for range 2 {
			expectStatus(t, ctx, strings.NewReader("small\n"), 200, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
		}
		expectStatus(t, ctx, strings.NewReader("third\n"), 503, "-k", "--http1.1", "-T", "-", st.baseURL+"/")

		// A rejected body much larger than what the server drains must still
		// reach the client as a 503 through nginx's HTTP/2 upstream.
		big := filepath.Join(t.TempDir(), "big.bin")
		writeRandomFile(t, big, 30<<20)
		for range 5 {
			expectStatus(t, ctx, nil, 503, "-k", "--http1.1", "-T", big, st.baseURL+"/")
			f, err := os.Open(big)
			if err != nil {
				t.Fatal(err)
			}
			expectStatus(t, ctx, f, 503, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
			f.Close()
		}
	})

	t.Run("max_memory_503", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_MAX_BUFFER=4MiB", "PIPEBIN_MAX_MEMORY=4MiB", "PIPEBIN_MAX_ACTIVE=8")
		ctx := testCtx(t, 30*time.Second)

		expectStatus(t, ctx, strings.NewReader("first\n"), 200, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
		expectStatus(t, ctx, strings.NewReader("second\n"), 503, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
	})

	t.Run("head_does_not_consume", func(t *testing.T) {
		t.Parallel()
		st := startStack(t)
		ctx := testCtx(t, 30*time.Second)

		inPath := filepath.Join(t.TempDir(), "head.txt")
		payload := []byte("head check payload\n")
		if err := os.WriteFile(inPath, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		_, body := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-T", inPath, st.baseURL+"/")
		link := strings.TrimSpace(string(body))

		for i := range 2 {
			hdrs, _ := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-I", link)
			if got := hdrs["content-length"]; got != fmt.Sprintf("%d", len(payload)) {
				t.Fatalf("HEAD #%d Content-Length = %q, want %d", i+1, got, len(payload))
			}
		}
		_, dlBody := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", link)
		if !bytes.Equal(dlBody, payload) {
			t.Fatalf("GET body = %q, want %q", dlBody, payload)
		}
	})

	t.Run("wait_ttl_expiry_direct", func(t *testing.T) {
		t.Parallel()
		pb := startPipebin(t, "PIPEBIN_WAIT_TTL=3s", "PIPEBIN_MAX_BUFFER=256KiB")
		ctx := testCtx(t, 30*time.Second)

		inPath := filepath.Join(t.TempDir(), "expire.bin")
		writeRandomFile(t, inPath, 4<<20)
		base := "http://" + pb.addr
		up := startCurlStream(t, ctx, false, "-sS", "--http1.1", "-N", "-T", inPath, base+"/")
		link := readLineTimeout(t, up.stdout, 10*time.Second)
		assertLinkPrefix(t, link, base+"/")

		waitCurlExit(t, up, 15*time.Second, true)
		expectStatus(t, ctx, nil, 404, "--http1.1", link)
	})

	t.Run("downloader_drop_kills_uploader", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_MAX_BUFFER=256KiB", "PIPEBIN_MAX_MEMORY=4MiB")
		ctx := testCtx(t, 45*time.Second)

		inPath := filepath.Join(t.TempDir(), "drop.bin")
		writeRandomFile(t, inPath, 16<<20)
		up := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-N", "-T", inPath, st.baseURL+"/")
		link := readLineTimeout(t, up.stdout, 10*time.Second)
		assertLinkPrefix(t, link, st.baseURL+"/")

		dl := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-N", link)
		if _, err := io.ReadFull(dl.stdout, make([]byte, 128<<10)); err != nil {
			t.Fatalf("read initial 128KiB from downloader: %v\nstderr: %s", err, dl.stderr.String())
		}
		if err := dl.cmd.Process.Kill(); err != nil {
			t.Fatalf("kill downloader: %v", err)
		}
		<-dl.done
		waitCurlExit(t, up, 15*time.Second, true)
	})
}

func TestNginxPaths(t *testing.T) {
	t.Parallel()

	t.Run("random_named_and_namespaced", func(t *testing.T) {
		t.Parallel()
		st := startStack(t)
		ctx := testCtx(t, 45*time.Second)

		upload := func(target string, payload []byte) string {
			t.Helper()
			_, body := expectStatus(t, ctx, bytes.NewReader(payload), 200, "-k", "--http1.1", "-T", "-", st.baseURL+target)
			return strings.TrimSpace(string(body))
		}
		download := func(link string, want []byte) map[string]string {
			t.Helper()
			hdrs, body := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", link)
			if !bytes.Equal(body, want) {
				t.Fatalf("download %s body=%q, want %q", link, body, want)
			}
			return hdrs
		}

		nsLink := upload("/mysecret/", []byte("namespaced\n"))
		assertLinkPrefix(t, nsLink, st.baseURL+"/mysecret/")
		id := strings.TrimPrefix(nsLink, st.baseURL+"/mysecret/")
		expectStatus(t, ctx, nil, 404, "-k", "--http1.1", st.baseURL+"/"+id)
		download(nsLink, []byte("namespaced\n"))

		for _, target := range []string{"/myfile.txt", "/mysecret/report.txt"} {
			payload := []byte("named " + target + "\n")
			if link := upload(target, payload); link != st.baseURL+target {
				t.Fatalf("upload to %s link = %q, want %q", target, link, st.baseURL+target)
			}
			hdrs := download(st.baseURL+target, payload)
			if want := `filename="` + path.Base(target) + `"`; !strings.Contains(hdrs["content-disposition"], want) {
				t.Fatalf("Content-Disposition %q, want %s", hdrs["content-disposition"], want)
			}
		}

		inPath := filepath.Join(t.TempDir(), "notes.txt")
		if err := os.WriteFile(inPath, []byte("from a file\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, body := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-T", inPath, st.baseURL+"/")
		if link := strings.TrimSpace(string(body)); link != st.baseURL+"/notes.txt" {
			t.Fatalf("curl -T notes.txt link = %q", link)
		}
		download(st.baseURL+"/notes.txt", []byte("from a file\n"))

		expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-X", "POST", st.baseURL+"/held.txt?reserve&size=3")
		expectStatus(t, ctx, strings.NewReader("abc"), 409, "-k", "--http1.1", "-T", "-", st.baseURL+"/held.txt")

		for _, target := range []string{"/nothing", "/mysecret/", "/mysecret/?list"} {
			hdrs, _ := expectStatus(t, ctx, nil, 404, "-k", "--http1.1", st.baseURL+target)
			if !strings.HasPrefix(hdrs["content-type"], "text/plain") {
				t.Fatalf("GET %s ct=%q, want text/plain", target, hdrs["content-type"])
			}
			hdrs, body := expectStatus(t, ctx, nil, 404, "-k", "--http1.1", "-H", "Accept: text/html", st.baseURL+target)
			if !strings.HasPrefix(hdrs["content-type"], "text/html") || !bytes.Contains(body, []byte("Nothing is waiting")) {
				t.Fatalf("browser GET %s ct=%q, want HTML 404", target, hdrs["content-type"])
			}
		}

		for _, target := range []string{"/a/b/c", "/a/b/", "/a//b", "/a%2Fb"} {
			expectStatus(t, ctx, strings.NewReader("x"), 400, "-k", "--http1.1", "--path-as-is", "-T", "-", st.baseURL+target)
		}
	})

	t.Run("restricted_upload_passwords", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_UPLOAD_PASSWORDS=a,b")
		ctx := testCtx(t, 30*time.Second)

		for _, target := range []string{"/", "/c/", "/a", "/c/name.txt"} {
			expectStatus(t, ctx, strings.NewReader("nope\n"), 403, "-k", "--http1.1", "-T", "-", st.baseURL+target)
		}

		_, pageBody := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-H", "Accept: text/html", st.baseURL+"/")
		if !bytes.Contains(pageBody, []byte("<form")) || !bytes.Contains(pageBody, []byte(" required")) {
			t.Fatalf("root page missing form with required password")
		}

		for _, tc := range []struct{ target, prefix string }{
			{"/a/", st.baseURL + "/a/"},
			{"/b/name.txt", st.baseURL + "/b/name.txt"},
		} {
			payload := []byte("authorized upload " + tc.target + "\n")
			_, body := expectStatus(t, ctx, bytes.NewReader(payload), 200, "-k", "--http1.1", "-T", "-", st.baseURL+tc.target)
			link := strings.TrimSpace(string(body))
			if strings.HasSuffix(tc.target, "/") {
				assertLinkPrefix(t, link, tc.prefix)
			} else if link != tc.prefix {
				t.Fatalf("upload to %s link = %q, want %q", tc.target, link, tc.prefix)
			}
			_, dlBody := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", link)
			if !bytes.Equal(dlBody, payload) {
				t.Fatalf("download %s body=%q, want %q", link, dlBody, payload)
			}
		}
	})
}

func TestNginxReservedUploadFlow(t *testing.T) {
	t.Parallel()
	st := startStack(t)
	ctx := testCtx(t, 45*time.Second)

	payload := []byte("hello wörld payload\n")
	inPath := filepath.Join(t.TempDir(), "payload.txt")
	if err := os.WriteFile(inPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	reserveURL := fmt.Sprintf("%s/pw/?reserve&name=hello%%20w%%C3%%B6rld.txt&size=%d", st.baseURL, len(payload))
	_, body := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-X", "POST", reserveURL)
	var res struct {
		ID    string `json:"id"`
		URL   string `json:"url"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		t.Fatalf("unmarshal reserve %q: %v", body, err)
	}
	if res.ID == "" || res.Token == "" || res.URL != st.baseURL+"/pw/"+res.ID {
		t.Fatalf("unexpected reserve response: %+v", res)
	}

	expectStatus(t, ctx, nil, 403, "-k", "--http1.1", "-T", inPath, fmt.Sprintf("%s/pw/%s?token=00000000000000000000000000000000", st.baseURL, res.ID))
	expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-T", inPath, fmt.Sprintf("%s/pw/%s?token=%s", st.baseURL, res.ID, res.Token))

	dlDir, hdrs := curlDownloadOJ(t, ctx, res.URL)
	cd := hdrs["content-disposition"]
	if !strings.Contains(strings.ToLower(cd), "filename*=utf-8''hello%20w%c3%b6rld.txt") {
		t.Fatalf("Content-Disposition %q missing UTF-8 filename*", cd)
	}
	entries, err := os.ReadDir(dlDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("curl -OJ entries = (%v, %v), want 1 file", entries, err)
	}
	savedName := entries[0].Name()
	if !strings.HasSuffix(savedName, ".txt") || !strings.HasPrefix(savedName, "hello") {
		t.Fatalf("unexpected saved filename %q (Content-Disposition: %q)", savedName, cd)
	}
	if savedBytes, err := os.ReadFile(filepath.Join(dlDir, savedName)); err != nil || !bytes.Equal(savedBytes, payload) {
		t.Fatalf("saved content = (%q, %v), want %q", savedBytes, err, payload)
	}

	// Reserving a chosen name, as the web UI does when the filename field is set.
	_, body = expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-X", "POST",
		fmt.Sprintf("%s/pw/chosen.txt?reserve&size=%d", st.baseURL, len(payload)))
	if err := json.Unmarshal(body, &res); err != nil {
		t.Fatal(err)
	}
	if res.ID != "chosen.txt" || res.URL != st.baseURL+"/pw/chosen.txt" {
		t.Fatalf("named reserve response %+v", res)
	}
	expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-T", inPath, res.URL+"?token="+res.Token)
	hdrs, dl := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", res.URL)
	if !bytes.Equal(dl, payload) || !strings.Contains(hdrs["content-disposition"], `filename="chosen.txt"`) {
		t.Fatalf("named download body=%q cd=%q", dl, hdrs["content-disposition"])
	}
}

func TestNginxDownloadHeaders(t *testing.T) {
	t.Parallel()
	st := startStack(t)
	ctx := testCtx(t, 45*time.Second)

	var pngBuf bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, 2, 2))
	img.Set(0, 0, color.RGBA{R: 255, A: 255})
	if err := png.Encode(&pngBuf, img); err != nil {
		t.Fatal(err)
	}
	binData := make([]byte, 4096)
	_, _ = rand.Read(binData)
	copy(binData[:8], []byte{0x00, 0x01, 0x02, 0x03, 0xff, 0xfe, 0xfd, 0xfc})

	cases := []struct {
		name, wantType, wantDisp, wantExt string
		payload                           []byte
	}{
		{"text", "text/plain; charset=utf-8", "inline", ".txt", []byte("plain text file content\nsecond line\n")},
		{"png", "image/png", "inline", ".png", pngBuf.Bytes()},
		{"binary", "application/octet-stream", "attachment", ".bin", binData},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, body := expectStatus(t, ctx, bytes.NewReader(tc.payload), 200, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
			link := strings.TrimSpace(string(body))
			assertLinkPrefix(t, link, st.baseURL+"/")
			wantFile := strings.TrimPrefix(link, st.baseURL+"/") + tc.wantExt

			dlDir, hdrs := curlDownloadOJ(t, ctx, link)
			if hdrs["content-type"] != tc.wantType {
				t.Fatalf("Content-Type = %q, want %q", hdrs["content-type"], tc.wantType)
			}
			cd := hdrs["content-disposition"]
			if !strings.HasPrefix(cd, tc.wantDisp) || !strings.Contains(cd, `filename="`+wantFile+`"`) {
				t.Fatalf("Content-Disposition = %q, want %s with filename=%q", cd, tc.wantDisp, wantFile)
			}
			for k, want := range map[string]string{
				"x-content-type-options": "nosniff",
				"cache-control":          "no-store",
				"referrer-policy":        "no-referrer",
			} {
				if hdrs[k] != want {
					t.Fatalf("%s = %q, want %q", k, hdrs[k], want)
				}
			}
			if saved, err := os.ReadFile(filepath.Join(dlDir, wantFile)); err != nil || !bytes.Equal(saved, tc.payload) {
				t.Fatalf("saved %s: err=%v mismatch=%v", wantFile, err, !bytes.Equal(saved, tc.payload))
			}
		})
	}
}

func TestDirectPlaintextAndTLSHTTP2(t *testing.T) {
	t.Parallel()

	t.Run("direct_http1_plaintext", func(t *testing.T) {
		t.Parallel()
		pb := startPipebin(t, "PIPEBIN_MAX_BUFFER=2MiB", "PIPEBIN_MAX_MEMORY=16MiB")
		base := "http://" + pb.addr
		ctx := testCtx(t, 60*time.Second)

		up := startCurlStream(t, ctx, true, "-sS", "--http1.1", "-N", "-T", "-", base+"/")
		part1 := bytes.Repeat([]byte("direct-http1\n"), 2048)
		part2 := bytes.Repeat([]byte("more-direct-http1\n"), 2048)
		if _, err := up.stdin.Write(part1); err != nil {
			t.Fatal(err)
		}
		// curl reads the response only between stdin reads; trickle part2 so
		// the link must appear while stdin is still open.
		trickleDone := make(chan error, 1)
		go func() {
			for off := 0; off < len(part2); off += 1024 {
				if _, err := up.stdin.Write(part2[off:min(off+1024, len(part2))]); err != nil {
					trickleDone <- err
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			trickleDone <- nil
		}()
		link := readLineTimeout(t, up.stdout, 10*time.Second)
		assertLinkPrefix(t, link, base+"/")
		select {
		case <-up.done:
			t.Fatalf("direct stdin upload exited before stdin closed: %v\nstderr: %s", up.waitErr, up.stderr.String())
		default:
		}
		if err := <-trickleDone; err != nil {
			t.Fatal(err)
		}
		if err := up.stdin.Close(); err != nil {
			t.Fatal(err)
		}
		if err := up.wait(); err != nil {
			t.Fatalf("direct stdin upload failed: %v\nstderr: %s", err, up.stderr.String())
		}
		if _, dlBody := expectStatus(t, ctx, nil, 200, "--http1.1", link); !bytes.Equal(dlBody, append(part1, part2...)) {
			t.Fatalf("direct stdin download mismatch: len=%d", len(dlBody))
		}

		inPath := filepath.Join(t.TempDir(), "direct-large.bin")
		wantHash := writeRandomFile(t, inPath, 8<<20)
		up2 := startCurlStream(t, ctx, false, "-sS", "--http1.1", "-N", "-T", inPath, base+"/")
		link2 := readLineTimeout(t, up2.stdout, 10*time.Second)
		assertLinkPrefix(t, link2, base+"/")

		outPath := filepath.Join(t.TempDir(), "direct-large-out.bin")
		if _, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "--http1.1", "-o", outPath, link2); err != nil {
			t.Fatalf("direct large download failed: %v\nstderr: %s", err, stderr)
		}
		if err := up2.wait(); err != nil {
			t.Fatalf("direct large upload failed: %v\nstderr: %s", err, up2.stderr.String())
		}
		if gotHash := sha256File(t, outPath); gotHash != wantHash {
			t.Fatalf("direct large sha256 mismatch: got %s, want %s", gotHash, wantHash)
		}
	})

	t.Run("direct_http2_tls", func(t *testing.T) {
		t.Parallel()
		certPath, keyPath := generateSelfSignedCert(t, t.TempDir())
		pb := startPipebin(t, "PIPEBIN_TLS_CERT="+certPath, "PIPEBIN_TLS_KEY="+keyPath)
		base := "https://" + pb.addr
		ctx := testCtx(t, 20*time.Second)

		h2RoundTrip := func(stdin io.Reader, targetArg string) string {
			t.Helper()
			out, stderr, err := runCurl(t, ctx, stdin, "", "-sS", "-f", "-k", "--http2", "-T", targetArg, "-w", "%{http_version}", base+"/")
			if err != nil {
				t.Fatalf("http2 upload failed: %v\nstderr: %s", err, stderr)
			}
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			if len(lines) < 2 || strings.TrimSpace(lines[len(lines)-1]) != "2" {
				t.Fatalf("unexpected http2 upload output: %q", out)
			}
			link := strings.TrimSpace(lines[0])
			assertLinkPrefix(t, link, base+"/")

			dlOut := filepath.Join(t.TempDir(), "h2.out")
			dlVer, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http2", "-o", dlOut, "-w", "%{http_version}", link)
			if err != nil || strings.TrimSpace(string(dlVer)) != "2" {
				t.Fatalf("http2 download = (ver=%q, err=%v)\nstderr: %s", dlVer, err, stderr)
			}
			return dlOut
		}

		stdinPayload := bytes.Repeat([]byte("http2-tls-stdin\n"), 4096)
		if got, err := os.ReadFile(h2RoundTrip(bytes.NewReader(stdinPayload), "-")); err != nil || !bytes.Equal(got, stdinPayload) {
			t.Fatalf("http2 stdin mismatch: len=%d err=%v", len(got), err)
		}

		inPath := filepath.Join(t.TempDir(), "h2-file.bin")
		wantHash := writeRandomFile(t, inPath, 2<<20)
		if gotHash := sha256File(t, h2RoundTrip(nil, inPath)); gotHash != wantHash {
			t.Fatalf("http2 file sha256 mismatch: got %s, want %s", gotHash, wantHash)
		}
	})
}

func assertLinkPrefix(t *testing.T, link, prefix string) {
	t.Helper()
	if !strings.HasPrefix(link, prefix) || len(link) <= len(prefix) {
		t.Fatalf("link = %q, want prefix %q with non-empty suffix", link, prefix)
	}
}

func waitCurlExit(t *testing.T, cs *curlStream, timeout time.Duration, wantErr bool) {
	t.Helper()
	select {
	case <-cs.done:
		if wantErr && cs.waitErr == nil {
			t.Fatalf("expected curl to exit non-zero, but it exited 0")
		}
		if !wantErr && cs.waitErr != nil {
			t.Fatalf("curl exited with error: %v\nstderr: %s", cs.waitErr, cs.stderr.String())
		}
	case <-time.After(timeout):
		t.Fatalf("curl did not exit within %s", timeout)
	}
}

// startCurlStdinAndGetLink starts a chunked stdin upload via curl -T - and
// feeds 64 KiB chunks periodically until curl's blocking fread(stdin) yields
// to its event loop and prints the early link line.
func startCurlStdinAndGetLink(t *testing.T, ctx context.Context, targetURL string) (*curlStream, string, []byte) {
	t.Helper()
	up := startCurlStream(t, ctx, true, "-sS", "-k", "--http1.1", "-N", "-T", "-", targetURL)

	type lineRes struct {
		line string
		err  error
	}
	lineCh := make(chan lineRes, 1)
	go func() {
		line, err := up.stdout.ReadString('\n')
		lineCh <- lineRes{strings.TrimSpace(line), err}
	}()

	var sent []byte
	chunk := make([]byte, 64<<10)
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		_, _ = rand.Read(chunk)
		if _, err := up.stdin.Write(chunk); err != nil {
			t.Errorf("write stdin chunk: %v", err)
			return up, "", nil
		}
		sent = append(sent, chunk...)
		select {
		case res := <-lineCh:
			if res.err != nil {
				t.Errorf("read early link failed: %v (stderr=%s)", res.err, up.stderr.String())
				return up, "", nil
			}
			return up, res.line, sent
		case <-ticker.C:
		case <-deadline.C:
			t.Errorf("timed out waiting for early link after sending %d bytes", len(sent))
			return up, "", nil
		}
	}
}

func TestNginxIdleAndExpiryRelease(t *testing.T) {
	t.Parallel()

	t.Run("expired_reservation_410", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_WAIT_TTL=1s")
		ctx := testCtx(t, 30*time.Second)

		_, body := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-X", "POST", st.baseURL+"/?reserve")
		var res struct{ URL string }
		if err := json.Unmarshal(body, &res); err != nil {
			t.Fatal(err)
		}
		expectStatus(t, ctx, nil, 410, "-k", "--http1.1", res.URL)
	})

	t.Run("stalled_downloader_released", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_IDLE_TIMEOUT=1s", "PIPEBIN_MAX_BUFFER=32MiB", "PIPEBIN_MAX_MEMORY=32MiB")
		ctx := testCtx(t, 60*time.Second)

		in := filepath.Join(t.TempDir(), "in.bin")
		writeRandomFile(t, in, 32<<20)
		_, body := expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-T", in, st.baseURL+"/")
		link, err := url.Parse(strings.TrimSpace(string(body)))
		if err != nil {
			t.Fatal(err)
		}

		conn, err := tls.Dial("tcp", link.Host, &tls.Config{InsecureSkipVerify: true})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", link.Path, link.Host); err != nil {
			t.Fatal(err)
		}

		deadline := time.Now().Add(15 * time.Second)
		for !strings.Contains(st.pipebin.stderr.String(), "route=download") {
			if time.Now().After(deadline) {
				t.Fatal("download handler still running 15 s after the idle timeout")
			}
			time.Sleep(100 * time.Millisecond)
		}
		expectStatus(t, ctx, nil, 200, "-k", "--http1.1", "-X", "POST", st.baseURL+"/?reserve")
	})
}
