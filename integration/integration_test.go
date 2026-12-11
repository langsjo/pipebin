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
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		payload := bytes.Repeat([]byte("stdin upload line\n"), 4096)
		status, _, body := runCurlStatus(t, ctx, bytes.NewReader(payload),
			"-k", "--http1.1", "-T", "-", st.baseURL+"/")
		if status != 200 {
			t.Fatalf("upload status = %d, body = %q", status, body)
		}
		link := strings.TrimSpace(string(body))
		assertLinkPrefix(t, link, st.baseURL+"/")

		dlStatus, _, dlBody := runCurlStatus(t, ctx, nil, "-k", "--http1.1", link)
		if dlStatus != 200 {
			t.Fatalf("download status = %d, body = %q", dlStatus, dlBody)
		}
		if !bytes.Equal(dlBody, payload) {
			t.Fatalf("downloaded %d bytes (sha256=%s), want %d bytes (sha256=%s)",
				len(dlBody), sha256Bytes(dlBody), len(payload), sha256Bytes(payload))
		}
	})

	t.Run("file_put", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		inPath := filepath.Join(t.TempDir(), "upload.dat")
		wantHash := writeRandomFile(t, inPath, 512<<10)

		status, _, body := runCurlStatus(t, ctx, nil,
			"-k", "--http1.1", "-T", inPath, st.baseURL+"/")
		if status != 200 {
			t.Fatalf("upload status = %d, body = %q", status, body)
		}
		link := strings.TrimSpace(string(body))
		assertLinkPrefix(t, link, st.baseURL+"/")

		outPath := filepath.Join(t.TempDir(), "downloaded.dat")
		_, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", outPath, link)
		if err != nil {
			t.Fatalf("download failed: %v\nstderr: %s", err, stderr)
		}
		if gotHash := sha256File(t, outPath); gotHash != wantHash {
			t.Fatalf("sha256 mismatch: got %s, want %s", gotHash, wantHash)
		}
	})

	t.Run("file_data_binary", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		inPath := filepath.Join(t.TempDir(), "post.dat")
		wantHash := writeRandomFile(t, inPath, 512<<10)

		status, _, body := runCurlStatus(t, ctx, nil,
			"-k", "--http1.1", "--data-binary", "@"+inPath, st.baseURL+"/")
		if status != 200 {
			t.Fatalf("upload status = %d, body = %q", status, body)
		}
		link := strings.TrimSpace(string(body))
		assertLinkPrefix(t, link, st.baseURL+"/")

		outPath := filepath.Join(t.TempDir(), "downloaded.dat")
		_, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", outPath, link)
		if err != nil {
			t.Fatalf("download failed: %v\nstderr: %s", err, stderr)
		}
		if gotHash := sha256File(t, outPath); gotHash != wantHash {
			t.Fatalf("sha256 mismatch: got %s, want %s", gotHash, wantHash)
		}
	})
}

func TestNginxEarlyLinkAndStreaming(t *testing.T) {
	t.Parallel()
	st := startStack(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	part1 := make([]byte, 1<<20)
	part2 := make([]byte, 1<<20)
	if _, err := rand.Read(part1); err != nil {
		t.Fatal(err)
	}
	if _, err := rand.Read(part2); err != nil {
		t.Fatal(err)
	}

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

	// Start downloading before the uploader finishes; verify bytes stream through early.
	dl := startCurlStream(t, ctx, false, "-sS", "-f", "-k", "--http1.1", "-N", link)

	earlyBuf := make([]byte, 64<<10)
	earlyDone := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(dl.stdout, earlyBuf)
		earlyDone <- err
	}()

	select {
	case err := <-earlyDone:
		if err != nil {
			t.Fatalf("read early streamed bytes: %v\nstderr: %s", err, dl.stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for downloader to receive bytes before upload completed")
	}

	// Upload must still be open until we finish writing part2 and close stdin.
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
		t.Fatalf("download curl exited with error: %v\nstderr: %s", err, dl.stderr.String())
	}
	if err := up.wait(); err != nil {
		t.Fatalf("upload curl exited with error: %v\nstderr: %s", err, up.stderr.String())
	}

	got := append(earlyBuf, rest...)
	want := append(part1, part2...)
	if !bytes.Equal(got, want) {
		t.Fatalf("streamed payload mismatch: got %d bytes (sha256=%s), want %d bytes (sha256=%s)",
			len(got), sha256Bytes(got), len(want), sha256Bytes(want))
	}
}

func TestNginxLargeBackpressure(t *testing.T) {
	t.Parallel()
	st := startStack(t,
		"PIPEBIN_MAX_BUFFER=4MiB",
		"PIPEBIN_MAX_MEMORY=32MiB",
	)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	inPath := filepath.Join(t.TempDir(), "large.bin")
	wantHash := writeRandomFile(t, inPath, 24<<20)

	up := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-N", "-T", inPath, st.baseURL+"/")
	link := readLineTimeout(t, up.stdout, 10*time.Second)
	assertLinkPrefix(t, link, st.baseURL+"/")

	// Without a downloader, backpressure must hold the 24 MiB upload open past 2s.
	select {
	case <-up.done:
		t.Fatalf("upload curl finished early without a downloader (expected backpressure): %v\nstderr: %s", up.waitErr, up.stderr.String())
	case <-time.After(2 * time.Second):
	}

	outPath := filepath.Join(t.TempDir(), "large-out.bin")
	_, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", outPath, link)
	if err != nil {
		t.Fatalf("download 24MiB failed: %v\nstderr: %s", err, stderr)
	}

	select {
	case <-up.done:
		if up.waitErr != nil {
			t.Fatalf("upload curl exited with error: %v\nstderr: %s", up.waitErr, up.stderr.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("upload curl did not exit after download completed")
	}

	if gotHash := sha256File(t, outPath); gotHash != wantHash {
		t.Fatalf("24MiB sha256 mismatch: got %s, want %s", gotHash, wantHash)
	}
}

func TestNginxIdleOver60s(t *testing.T) {
	t.Parallel()
	st := startStack(t,
		"PIPEBIN_MAX_BUFFER=4MiB",
		"PIPEBIN_MAX_MEMORY=32MiB",
		"PIPEBIN_WAIT_TTL=5m",
	)

	const idleWait = 70 * time.Second

	var wg sync.WaitGroup
	wg.Add(2)

	// (1) Large upload blocked on backpressure for 70s with no downloader, then downloaded.
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
		defer cancel()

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
		_, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "-k", "--http1.1", "-o", outPath, link)
		if err != nil {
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
			t.Errorf("upload did not exit after download completed")
			return
		}
		if gotHash := sha256File(t, outPath); gotHash != wantHash {
			t.Errorf("idle backpressure sha256 mismatch: got %s, want %s", gotHash, wantHash)
		}
	}()

	// (2) Downloader waiting 70s on an uploader whose stdin is held open sending nothing.
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
		defer cancel()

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
		if _, err := rand.Read(part2); err != nil {
			t.Errorf("rand read part2: %v", err)
			return
		}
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
			t.Errorf("downloader exited with error after 70s idle: %v\nstderr: %s", err, dl.stderr.String())
			return
		}
		if err := up.wait(); err != nil {
			t.Errorf("uploader exited with error after 70s idle: %v\nstderr: %s", err, up.stderr.String())
			return
		}
		got := append(gotPart1, gotPart2...)
		want := append(part1, part2...)
		if !bytes.Equal(got, want) {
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
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		up, link, part1 := startCurlStdinAndGetLink(t, ctx, st.baseURL+"/")
		if link == "" {
			return
		}
		part2 := bytes.Repeat([]byte("B"), 16<<10)
		assertLinkPrefix(t, link, st.baseURL+"/")

		// Start first downloader and read part1 to prove it has claimed the pipe.
		dl1 := startCurlStream(t, ctx, false, "-sS", "-f", "-k", "--http1.1", "-N", link)
		firstChunk := make([]byte, len(part1))
		if _, err := io.ReadFull(dl1.stdout, firstChunk); err != nil {
			t.Fatalf("dl1 read first chunk: %v\nstderr: %s", err, dl1.stderr.String())
		}

		// Second GET while transfer is active must return 409.
		status2, _, body2 := runCurlStatus(t, ctx, nil, "-k", "--http1.1", link)
		if status2 != 409 {
			t.Fatalf("second GET during transfer status = %d, want 409 (body=%q)", status2, body2)
		}

		// Finish transfer.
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
			t.Fatalf("dl1 payload mismatch")
		}

		// GET after completion must return 404.
		status3, _, body3 := runCurlStatus(t, ctx, nil, "-k", "--http1.1", link)
		if status3 != 404 {
			t.Fatalf("GET after completion status = %d, want 404 (body=%q)", status3, body3)
		}
	})

	t.Run("bot_ua_403_does_not_consume", func(t *testing.T) {
		t.Parallel()
		st := startStack(t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		payload := []byte("secret link preview content\n")
		status, _, body := runCurlStatus(t, ctx, bytes.NewReader(payload),
			"-k", "--http1.1", "-T", "-", st.baseURL+"/")
		if status != 200 {
			t.Fatalf("upload status = %d, body = %q", status, body)
		}
		link := strings.TrimSpace(string(body))

		for _, ua := range []string{
			"Slackbot-LinkExpanding 1.0",
			"Mozilla/5.0 (compatible; Discordbot/2.0)",
		} {
			botStatus, _, botBody := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-A", ua, link)
			if botStatus != 403 {
				t.Fatalf("GET with UA %q status = %d, want 403 (body=%q)", ua, botStatus, botBody)
			}
		}

		dlStatus, _, dlBody := runCurlStatus(t, ctx, nil, "-k", "--http1.1", link)
		if dlStatus != 200 {
			t.Fatalf("GET after bot requests status = %d, want 200 (body=%q)", dlStatus, dlBody)
		}
		if !bytes.Equal(dlBody, payload) {
			t.Fatalf("downloaded %q, want %q", dlBody, payload)
		}
	})

	t.Run("max_active_503", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_MAX_ACTIVE=2")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		for i := range 2 {
			status, _, body := runCurlStatus(t, ctx, strings.NewReader("small\n"),
				"-k", "--http1.1", "-T", "-", st.baseURL+"/")
			if status != 200 {
				t.Fatalf("upload %d status = %d, want 200 (body=%q)", i, status, body)
			}
		}

		status, _, body := runCurlStatus(t, ctx, strings.NewReader("third\n"),
			"-k", "--http1.1", "-T", "-", st.baseURL+"/")
		if status != 503 {
			t.Fatalf("3rd upload at max_active=2 status = %d, want 503 (body=%q)", status, body)
		}

		// A rejected body much larger than what the server drains must still
		// reach the client as a 503 through nginx's HTTP/2 upstream.
		big := filepath.Join(t.TempDir(), "big.bin")
		writeRandomFile(t, big, 30<<20)
		for i := range 5 {
			status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-T", big, st.baseURL+"/")
			if status != 503 {
				t.Fatalf("large file upload %d at max_active=2 status = %d, want 503 (body=%q)", i, status, body)
			}
			f, err := os.Open(big)
			if err != nil {
				t.Fatal(err)
			}
			status, _, body = runCurlStatus(t, ctx, f, "-k", "--http1.1", "-T", "-", st.baseURL+"/")
			f.Close()
			if status != 503 {
				t.Fatalf("large stdin upload %d at max_active=2 status = %d, want 503 (body=%q)", i, status, body)
			}
		}
	})

	t.Run("max_memory_503", func(t *testing.T) {
		t.Parallel()
		st := startStack(t,
			"PIPEBIN_MAX_BUFFER=4MiB",
			"PIPEBIN_MAX_MEMORY=4MiB",
			"PIPEBIN_MAX_ACTIVE=8",
		)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		// First unknown-size upload reserves the full 4MiB MaxMemory.
		status1, _, body1 := runCurlStatus(t, ctx, strings.NewReader("first\n"),
			"-k", "--http1.1", "-T", "-", st.baseURL+"/")
		if status1 != 200 {
			t.Fatalf("first upload status = %d, want 200 (body=%q)", status1, body1)
		}

		// Second unknown-size upload cannot fit its buffer reservation.
		status2, _, body2 := runCurlStatus(t, ctx, strings.NewReader("second\n"),
			"-k", "--http1.1", "-T", "-", st.baseURL+"/")
		if status2 != 503 {
			t.Fatalf("second upload exceeding max_memory status = %d, want 503 (body=%q)", status2, body2)
		}
	})

	t.Run("head_does_not_consume", func(t *testing.T) {
		t.Parallel()
		st := startStack(t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		inPath := filepath.Join(t.TempDir(), "head.txt")
		payload := []byte("head check payload\n")
		if err := os.WriteFile(inPath, payload, 0o600); err != nil {
			t.Fatal(err)
		}

		status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-T", inPath, st.baseURL+"/")
		if status != 200 {
			t.Fatalf("upload status = %d, body = %q", status, body)
		}
		link := strings.TrimSpace(string(body))

		for i := range 2 {
			hStatus, hdrs, _ := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-I", link)
			if hStatus != 200 {
				t.Fatalf("HEAD #%d status = %d, want 200", i+1, hStatus)
			}
			if got := hdrs["content-length"]; got != fmt.Sprintf("%d", len(payload)) {
				t.Fatalf("HEAD #%d Content-Length = %q, want %d", i+1, got, len(payload))
			}
		}

		dlStatus, _, dlBody := runCurlStatus(t, ctx, nil, "-k", "--http1.1", link)
		if dlStatus != 200 {
			t.Fatalf("GET after HEAD status = %d, want 200", dlStatus)
		}
		if !bytes.Equal(dlBody, payload) {
			t.Fatalf("GET body = %q, want %q", dlBody, payload)
		}
	})

	t.Run("wait_ttl_expiry_direct", func(t *testing.T) {
		t.Parallel()
		pb := startPipebin(t,
			"PIPEBIN_WAIT_TTL=3s",
			"PIPEBIN_MAX_BUFFER=256KiB",
		)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		inPath := filepath.Join(t.TempDir(), "expire.bin")
		writeRandomFile(t, inPath, 4<<20)

		base := "http://" + pb.addr
		up := startCurlStream(t, ctx, false, "-sS", "--http1.1", "-N", "-T", inPath, base+"/")
		link := readLineTimeout(t, up.stdout, 10*time.Second)
		assertLinkPrefix(t, link, base+"/")

		select {
		case <-up.done:
			if up.waitErr == nil {
				t.Fatalf("expected upload curl to exit non-zero on WAIT_TTL expiry, but it exited 0")
			}
		case <-time.After(15 * time.Second):
			t.Fatalf("upload curl did not terminate after WAIT_TTL expiry")
		}

		status, _, body := runCurlStatus(t, ctx, nil, "--http1.1", link)
		if status != 404 {
			t.Fatalf("GET expired link status = %d, want 404 (body=%q)", status, body)
		}
	})

	t.Run("downloader_drop_kills_uploader", func(t *testing.T) {
		t.Parallel()
		st := startStack(t,
			"PIPEBIN_MAX_BUFFER=256KiB",
			"PIPEBIN_MAX_MEMORY=4MiB",
		)
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		inPath := filepath.Join(t.TempDir(), "drop.bin")
		writeRandomFile(t, inPath, 16<<20)

		up := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-N", "-T", inPath, st.baseURL+"/")
		link := readLineTimeout(t, up.stdout, 10*time.Second)
		assertLinkPrefix(t, link, st.baseURL+"/")

		dl := startCurlStream(t, ctx, false, "-sS", "-k", "--http1.1", "-N", link)
		buf := make([]byte, 128<<10)
		if _, err := io.ReadFull(dl.stdout, buf); err != nil {
			t.Fatalf("read initial 128KiB from downloader: %v\nstderr: %s", err, dl.stderr.String())
		}

		// Abruptly kill the downloader mid-stream.
		if err := dl.cmd.Process.Kill(); err != nil {
			t.Fatalf("kill downloader: %v", err)
		}
		<-dl.done

		select {
		case <-up.done:
			if up.waitErr == nil {
				t.Fatalf("expected upload curl to exit non-zero after downloader dropped, but it exited 0")
			}
		case <-time.After(15 * time.Second):
			t.Fatalf("upload curl did not exit after downloader dropped mid-stream")
		}
	})
}

func TestNginxPaths(t *testing.T) {
	t.Parallel()

	t.Run("random_named_and_namespaced", func(t *testing.T) {
		t.Parallel()
		st := startStack(t)
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		upload := func(target string, payload []byte) string {
			t.Helper()
			status, _, body := runCurlStatus(t, ctx, bytes.NewReader(payload), "-k", "--http1.1", "-T", "-", st.baseURL+target)
			if status != 200 {
				t.Fatalf("upload to %s status = %d, body = %q", target, status, body)
			}
			return strings.TrimSpace(string(body))
		}
		download := func(link string, want []byte) map[string]string {
			t.Helper()
			status, hdrs, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", link)
			if status != 200 || !bytes.Equal(body, want) {
				t.Fatalf("download %s status=%d body=%q, want %q", link, status, body, want)
			}
			return hdrs
		}

		// "/<ns>/" gets a random ID under the namespace, unreachable from the root.
		nsLink := upload("/mysecret/", []byte("namespaced\n"))
		assertLinkPrefix(t, nsLink, st.baseURL+"/mysecret/")
		id := strings.TrimPrefix(nsLink, st.baseURL+"/mysecret/")
		if status, _, _ := runCurlStatus(t, ctx, nil, "-k", "--http1.1", st.baseURL+"/"+id); status != 404 {
			t.Fatalf("GET /%s from the root status = %d, want 404", id, status)
		}
		download(nsLink, []byte("namespaced\n"))

		// "/<name>" and "/<ns>/<name>" are the link itself; the last segment is the filename.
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

		// curl -T file host/ sends PUT /<file>.
		inPath := filepath.Join(t.TempDir(), "notes.txt")
		if err := os.WriteFile(inPath, []byte("from a file\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-T", inPath, st.baseURL+"/")
		if link := strings.TrimSpace(string(body)); status != 200 || link != st.baseURL+"/notes.txt" {
			t.Fatalf("curl -T notes.txt: status %d link %q", status, link)
		}
		download(st.baseURL+"/notes.txt", []byte("from a file\n"))

		// A live name is taken: a reservation holds it, a direct upload gets 409.
		if status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-X", "POST", st.baseURL+"/held.txt?reserve&size=3"); status != 200 {
			t.Fatalf("reserve /held.txt status = %d (body=%q)", status, body)
		}
		if status, _, body := runCurlStatus(t, ctx, strings.NewReader("abc"), "-k", "--http1.1", "-T", "-", st.baseURL+"/held.txt"); status != 409 {
			t.Fatalf("upload to a held name status = %d, want 409 (body=%q)", status, body)
		}

		// Misses are 404: a page for browsers, text for curl. Namespaces have no listing.
		for _, target := range []string{"/nothing", "/mysecret/", "/mysecret/?list"} {
			status, hdrs, _ := runCurlStatus(t, ctx, nil, "-k", "--http1.1", st.baseURL+target)
			if status != 404 || !strings.HasPrefix(hdrs["content-type"], "text/plain") {
				t.Fatalf("GET %s = %d %q, want plain 404", target, status, hdrs["content-type"])
			}
			status, hdrs, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-H", "Accept: text/html", st.baseURL+target)
			if status != 404 || !strings.HasPrefix(hdrs["content-type"], "text/html") || !bytes.Contains(body, []byte("Nothing is waiting")) {
				t.Fatalf("browser GET %s = %d %q, want the HTML 404 page", target, status, hdrs["content-type"])
			}
		}

		// Deeper paths and empty segments are 400.
		for _, target := range []string{"/a/b/c", "/a/b/", "/a//b", "/a%2Fb"} {
			status, _, _ := runCurlStatus(t, ctx, strings.NewReader("x"), "-k", "--http1.1", "--path-as-is", "-T", "-", st.baseURL+target)
			if status != 400 {
				t.Fatalf("upload to %s status = %d, want 400", target, status)
			}
		}
	})

	t.Run("restricted_upload_passwords", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_UPLOAD_PASSWORDS=a,b")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		for _, target := range []string{"/", "/c/", "/a", "/c/name.txt"} {
			status, _, body := runCurlStatus(t, ctx, strings.NewReader("nope\n"),
				"-k", "--http1.1", "-T", "-", st.baseURL+target)
			if status != 403 {
				t.Fatalf("upload to %s status = %d, want 403 (body=%q)", target, status, body)
			}
		}

		// The root page keeps the form and requires the password.
		pageStatus, _, pageBody := runCurlStatus(t, ctx, nil,
			"-k", "--http1.1", "-H", "Accept: text/html", st.baseURL+"/")
		if pageStatus != 200 || !bytes.Contains(pageBody, []byte("<form")) || !bytes.Contains(pageBody, []byte(" required")) {
			t.Fatalf("root page status %d, want the form with a required password: %q", pageStatus, pageBody)
		}

		for _, tc := range []struct{ target, prefix string }{
			{"/a/", st.baseURL + "/a/"},
			{"/b/name.txt", st.baseURL + "/b/name.txt"},
		} {
			payload := []byte("authorized upload " + tc.target + "\n")
			status, _, body := runCurlStatus(t, ctx, bytes.NewReader(payload),
				"-k", "--http1.1", "-T", "-", st.baseURL+tc.target)
			if status != 200 {
				t.Fatalf("upload to %s status = %d, want 200 (body=%q)", tc.target, status, body)
			}
			link := strings.TrimSpace(string(body))
			if strings.HasSuffix(tc.target, "/") {
				assertLinkPrefix(t, link, tc.prefix)
			} else if link != tc.prefix {
				t.Fatalf("upload to %s link = %q, want %q", tc.target, link, tc.prefix)
			}
			dlStatus, _, dlBody := runCurlStatus(t, ctx, nil, "-k", "--http1.1", link)
			if dlStatus != 200 || !bytes.Equal(dlBody, payload) {
				t.Fatalf("download %s status=%d body=%q", link, dlStatus, dlBody)
			}
		}
	})
}

func TestNginxReservedUploadFlow(t *testing.T) {
	t.Parallel()
	st := startStack(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	payload := []byte("hello wörld payload\n")
	inPath := filepath.Join(t.TempDir(), "payload.txt")
	if err := os.WriteFile(inPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	reserveURL := fmt.Sprintf("%s/pw/?reserve&name=hello%%20w%%C3%%B6rld.txt&size=%d", st.baseURL, len(payload))
	status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-X", "POST", reserveURL)
	if status != 200 {
		t.Fatalf("reserve status = %d, want 200 (body=%q)", status, body)
	}

	var res struct {
		ID    string `json:"id"`
		URL   string `json:"url"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		t.Fatalf("unmarshal reserve response %q: %v", body, err)
	}
	if res.ID == "" || res.Token == "" {
		t.Fatalf("missing id or token in reserve response: %+v", res)
	}
	wantURL := st.baseURL + "/pw/" + res.ID
	if res.URL != wantURL {
		t.Fatalf("reserve url = %q, want %q", res.URL, wantURL)
	}

	// Bad token must return 403.
	badURL := fmt.Sprintf("%s/pw/%s?token=00000000000000000000000000000000", st.baseURL, res.ID)
	badStatus, _, badBody := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-T", inPath, badURL)
	if badStatus != 403 {
		t.Fatalf("reserved PUT with bad token status = %d, want 403 (body=%q)", badStatus, badBody)
	}

	// Valid token PUT with Content-Length succeeds.
	putURL := fmt.Sprintf("%s/pw/%s?token=%s", st.baseURL, res.ID, res.Token)
	putStatus, _, putBody := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-T", inPath, putURL)
	if putStatus != 200 {
		t.Fatalf("reserved PUT status = %d, want 200 (body=%q)", putStatus, putBody)
	}

	// Download with curl -OJ in a temp dir and inspect headers + saved filename.
	dlDir := t.TempDir()
	hdrFile := filepath.Join(t.TempDir(), "reserved-headers.txt")
	_, stderr, err := runCurl(t, ctx, nil, dlDir, "-sS", "-f", "-k", "--http1.1", "-D", hdrFile, "-OJ", res.URL)
	if err != nil {
		t.Fatalf("curl -OJ failed: %v\nstderr: %s", err, stderr)
	}

	rawHdr, err := os.ReadFile(hdrFile)
	if err != nil {
		t.Fatal(err)
	}
	hdrs := parseFinalHeaders(string(rawHdr))
	cd := hdrs["content-disposition"]
	if !strings.Contains(cd, "filename*=UTF-8''hello%20w%C3%B6rld.txt") &&
		!strings.Contains(cd, "filename*=utf-8''hello%20w%C3%B6rld.txt") {
		t.Fatalf("Content-Disposition %q missing UTF-8 filename* for hello wörld.txt", cd)
	}

	entries, err := os.ReadDir(dlDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 file saved by curl -OJ, got %d: %v", len(entries), entries)
	}
	savedName := entries[0].Name()
	if !strings.HasSuffix(savedName, ".txt") || !strings.HasPrefix(savedName, "hello") {
		t.Fatalf("unexpected curl -OJ saved filename %q (Content-Disposition: %q)", savedName, cd)
	}
	savedBytes, err := os.ReadFile(filepath.Join(dlDir, savedName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(savedBytes, payload) {
		t.Fatalf("saved file content mismatch: got %q, want %q", savedBytes, payload)
	}

	// Reserving a chosen name, as the web UI does when the filename field is set.
	status, _, body = runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-X", "POST",
		fmt.Sprintf("%s/pw/chosen.txt?reserve&size=%d", st.baseURL, len(payload)))
	if status != 200 {
		t.Fatalf("named reserve status = %d (body=%q)", status, body)
	}
	if err := json.Unmarshal(body, &res); err != nil {
		t.Fatal(err)
	}
	if res.ID != "chosen.txt" || res.URL != st.baseURL+"/pw/chosen.txt" {
		t.Fatalf("named reserve response %+v", res)
	}
	if status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-T", inPath, res.URL+"?token="+res.Token); status != 200 {
		t.Fatalf("named reserved PUT status = %d (body=%q)", status, body)
	}
	status, hdrs, dl := runCurlStatus(t, ctx, nil, "-k", "--http1.1", res.URL)
	if status != 200 || !bytes.Equal(dl, payload) || !strings.Contains(hdrs["content-disposition"], `filename="chosen.txt"`) {
		t.Fatalf("named download status %d body %q Content-Disposition %q", status, dl, hdrs["content-disposition"])
	}
}

func TestNginxDownloadHeaders(t *testing.T) {
	t.Parallel()
	st := startStack(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// Build a valid 2x2 PNG.
	var pngBuf bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, 2, 2))
	img.Set(0, 0, color.RGBA{R: 255, A: 255})
	if err := png.Encode(&pngBuf, img); err != nil {
		t.Fatal(err)
	}

	// Build binary payload that sniffs unambiguously as application/octet-stream.
	binData := make([]byte, 4096)
	if _, err := rand.Read(binData); err != nil {
		t.Fatal(err)
	}
	copy(binData[:8], []byte{0x00, 0x01, 0x02, 0x03, 0xff, 0xfe, 0xfd, 0xfc})

	cases := []struct {
		name     string
		payload  []byte
		wantType string
		wantDisp string
		wantExt  string
	}{
		{
			name:     "text",
			payload:  []byte("plain text file content\nsecond line\n"),
			wantType: "text/plain; charset=utf-8",
			wantDisp: "inline",
			wantExt:  ".txt",
		},
		{
			name:     "png",
			payload:  pngBuf.Bytes(),
			wantType: "image/png",
			wantDisp: "inline",
			wantExt:  ".png",
		},
		{
			name:     "binary",
			payload:  binData,
			wantType: "application/octet-stream",
			wantDisp: "attachment",
			wantExt:  ".bin",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, _, body := runCurlStatus(t, ctx, bytes.NewReader(tc.payload),
				"-k", "--http1.1", "-T", "-", st.baseURL+"/")
			if status != 200 {
				t.Fatalf("upload status = %d, body = %q", status, body)
			}
			link := strings.TrimSpace(string(body))
			assertLinkPrefix(t, link, st.baseURL+"/")
			id := strings.TrimPrefix(link, st.baseURL+"/")
			wantFile := id + tc.wantExt

			dlDir := t.TempDir()
			hdrFile := filepath.Join(t.TempDir(), "hdr.txt")
			_, stderr, err := runCurl(t, ctx, nil, dlDir, "-sS", "-f", "-k", "--http1.1", "-D", hdrFile, "-OJ", link)
			if err != nil {
				t.Fatalf("curl -OJ failed: %v\nstderr: %s", err, stderr)
			}

			rawHdr, err := os.ReadFile(hdrFile)
			if err != nil {
				t.Fatal(err)
			}
			hdrs := parseFinalHeaders(string(rawHdr))

			if got := hdrs["content-type"]; got != tc.wantType {
				t.Fatalf("Content-Type = %q, want %q", got, tc.wantType)
			}
			cd := hdrs["content-disposition"]
			if !strings.HasPrefix(cd, tc.wantDisp) || !strings.Contains(cd, `filename="`+wantFile+`"`) {
				t.Fatalf("Content-Disposition = %q, want %s with filename=%q", cd, tc.wantDisp, wantFile)
			}
			if got := hdrs["x-content-type-options"]; got != "nosniff" {
				t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
			}
			if got := hdrs["cache-control"]; got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
			if got := hdrs["referrer-policy"]; got != "no-referrer" {
				t.Fatalf("Referrer-Policy = %q, want no-referrer", got)
			}

			savedPath := filepath.Join(dlDir, wantFile)
			saved, err := os.ReadFile(savedPath)
			if err != nil {
				entries, _ := os.ReadDir(dlDir)
				t.Fatalf("expected curl -OJ to save %s: %v (dir entries: %v)", wantFile, err, entries)
			}
			if !bytes.Equal(saved, tc.payload) {
				t.Fatalf("saved file content mismatch for %s", wantFile)
			}
		})
	}
}

func TestDirectPlaintextAndTLSHTTP2(t *testing.T) {
	t.Parallel()

	t.Run("direct_http1_plaintext", func(t *testing.T) {
		t.Parallel()
		pb := startPipebin(t,
			"PIPEBIN_MAX_BUFFER=2MiB",
			"PIPEBIN_MAX_MEMORY=16MiB",
		)
		base := "http://" + pb.addr
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		// Stdin upload with early link.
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

		dlStatus, _, dlBody := runCurlStatus(t, ctx, nil, "--http1.1", link)
		if dlStatus != 200 || !bytes.Equal(dlBody, append(part1, part2...)) {
			t.Fatalf("direct stdin download mismatch: status=%d len=%d", dlStatus, len(dlBody))
		}

		// Large file >= 2x buffer byte-exact.
		inPath := filepath.Join(t.TempDir(), "direct-large.bin")
		wantHash := writeRandomFile(t, inPath, 8<<20)

		up2 := startCurlStream(t, ctx, false, "-sS", "--http1.1", "-N", "-T", inPath, base+"/")
		link2 := readLineTimeout(t, up2.stdout, 10*time.Second)
		assertLinkPrefix(t, link2, base+"/")

		outPath := filepath.Join(t.TempDir(), "direct-large-out.bin")
		_, stderr, err := runCurl(t, ctx, nil, "", "-sS", "-f", "--http1.1", "-o", outPath, link2)
		if err != nil {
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
		pb := startPipebin(t,
			"PIPEBIN_TLS_CERT="+certPath,
			"PIPEBIN_TLS_KEY="+keyPath,
		)
		base := "https://" + pb.addr
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		// Stdin upload over HTTP/2 TLS.
		stdinPayload := bytes.Repeat([]byte("http2-tls-stdin\n"), 4096)
		out, stderr, err := runCurl(t, ctx, bytes.NewReader(stdinPayload), "",
			"-sS", "-f", "-k", "--http2", "-T", "-", "-w", "%{http_version}", base+"/")
		if err != nil {
			t.Fatalf("http2 stdin upload failed: %v\nstderr: %s", err, stderr)
		}
		lines := strings.Split(strings.TrimSpace(string(out)), "\n")
		if len(lines) < 2 {
			t.Fatalf("unexpected http2 stdin upload output: %q", out)
		}
		link := strings.TrimSpace(lines[0])
		ver := strings.TrimSpace(lines[len(lines)-1])
		if ver != "2" {
			t.Fatalf("upload http_version = %q, want 2", ver)
		}
		assertLinkPrefix(t, link, base+"/")

		dlOut := filepath.Join(t.TempDir(), "h2-stdin.out")
		dlVer, stderr, err := runCurl(t, ctx, nil, "",
			"-sS", "-f", "-k", "--http2", "-o", dlOut, "-w", "%{http_version}", link)
		if err != nil {
			t.Fatalf("http2 stdin download failed: %v\nstderr: %s", err, stderr)
		}
		if strings.TrimSpace(string(dlVer)) != "2" {
			t.Fatalf("download http_version = %q, want 2", dlVer)
		}
		gotBytes, err := os.ReadFile(dlOut)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, stdinPayload) {
			t.Fatalf("http2 stdin payload mismatch: got %d bytes, want %d", len(gotBytes), len(stdinPayload))
		}

		// File upload over HTTP/2 TLS.
		inPath := filepath.Join(t.TempDir(), "h2-file.bin")
		wantHash := writeRandomFile(t, inPath, 2<<20)

		out, stderr, err = runCurl(t, ctx, nil, "",
			"-sS", "-f", "-k", "--http2", "-T", inPath, "-w", "%{http_version}", base+"/")
		if err != nil {
			t.Fatalf("http2 file upload failed: %v\nstderr: %s", err, stderr)
		}
		lines = strings.Split(strings.TrimSpace(string(out)), "\n")
		if len(lines) < 2 {
			t.Fatalf("unexpected http2 file upload output: %q", out)
		}
		link2 := strings.TrimSpace(lines[0])
		ver2 := strings.TrimSpace(lines[len(lines)-1])
		if ver2 != "2" {
			t.Fatalf("file upload http_version = %q, want 2", ver2)
		}
		assertLinkPrefix(t, link2, base+"/")

		dlOut2 := filepath.Join(t.TempDir(), "h2-file.out")
		dlVer2, stderr, err := runCurl(t, ctx, nil, "",
			"-sS", "-f", "-k", "--http2", "-o", dlOut2, "-w", "%{http_version}", link2)
		if err != nil {
			t.Fatalf("http2 file download failed: %v\nstderr: %s", err, stderr)
		}
		if strings.TrimSpace(string(dlVer2)) != "2" {
			t.Fatalf("file download http_version = %q, want 2", dlVer2)
		}
		if gotHash := sha256File(t, dlOut2); gotHash != wantHash {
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

// startCurlStdinAndGetLink starts a chunked stdin upload via curl -T - and
// feeds 64 KiB chunks periodically until curl's blocking fread(stdin) yields
// to its event loop and prints the early link line.
func startCurlStdinAndGetLink(t *testing.T, ctx context.Context, url string) (*curlStream, string, []byte) {
	t.Helper()
	up := startCurlStream(t, ctx, true, "-sS", "-k", "--http1.1", "-N", "-T", "-", url)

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
		if _, err := rand.Read(chunk); err != nil {
			t.Errorf("rand read: %v", err)
			return up, "", nil
		}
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

	// A pipe that expires while its downloader waits for data must still
	// answer that downloader with 410 through nginx.
	t.Run("expired_reservation_410", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_WAIT_TTL=1s")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-X", "POST", st.baseURL+"/?reserve")
		if status != 200 {
			t.Fatalf("reserve status = %d (body=%q)", status, body)
		}
		var res struct{ URL string }
		if err := json.Unmarshal(body, &res); err != nil {
			t.Fatal(err)
		}
		status, _, body = runCurlStatus(t, ctx, nil, "-k", "--http1.1", res.URL)
		if status != 410 {
			t.Fatalf("GET on expired reservation status = %d, want 410 (body=%q)", status, body)
		}
	})

	// A downloader that stops reading is cut by the idle timeout: its
	// handler returns and the slot is released.
	t.Run("stalled_downloader_released", func(t *testing.T) {
		t.Parallel()
		st := startStack(t, "PIPEBIN_IDLE_TIMEOUT=1s", "PIPEBIN_MAX_BUFFER=32MiB", "PIPEBIN_MAX_MEMORY=32MiB")
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		in := filepath.Join(t.TempDir(), "in.bin")
		writeRandomFile(t, in, 32<<20)
		status, _, body := runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-T", in, st.baseURL+"/")
		if status != 200 {
			t.Fatalf("upload status = %d (body=%q)", status, body)
		}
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
		status, _, body = runCurlStatus(t, ctx, nil, "-k", "--http1.1", "-X", "POST", st.baseURL+"/?reserve")
		if status != 200 {
			t.Fatalf("reserve after idle kill status = %d (body=%q)", status, body)
		}
	})
}
