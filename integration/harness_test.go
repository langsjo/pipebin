package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

var (
	pipebinBin string
	curlBin    string
	nginxBin   string
)

func TestMain(m *testing.M) {
	var err error
	if curlBin, err = exec.LookPath("curl"); err != nil {
		fmt.Fprintf(os.Stderr, "integration tests require curl in PATH (enter nix develop): %v\n", err)
		os.Exit(1)
	}
	if nginxBin, err = exec.LookPath("nginx"); err != nil {
		fmt.Fprintf(os.Stderr, "integration tests require nginx in PATH (enter nix develop): %v\n", err)
		os.Exit(1)
	}

	tmpDir, err := os.MkdirTemp("", "pipebin-integration-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
		os.Exit(1)
	}
	pipebinBin = filepath.Join(tmpDir, "pipebin")
	if out, err := exec.Command("go", "build", "-o", pipebinBin, "..").CombinedOutput(); err != nil {
		_ = os.RemoveAll(tmpDir)
		fmt.Fprintf(os.Stderr, "build pipebin binary: %v\n%s\n", err, out)
		os.Exit(1)
	}

	code := m.Run()
	_ = os.RemoveAll(tmpDir)
	os.Exit(code)
}

func testCtx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type pipebinProc struct {
	addr   string
	stderr *lockedBuffer
}

func startPipebin(t *testing.T, extraEnv ...string) *pipebinProc {
	t.Helper()

	cmd := exec.Command(pipebinBin)
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "PIPEBIN_") {
			env = append(env, kv)
		}
	}
	hasListen := false
	for _, kv := range extraEnv {
		if strings.HasPrefix(kv, "PIPEBIN_LISTEN=") {
			hasListen = true
		}
	}
	if !hasListen {
		env = append(env, "PIPEBIN_LISTEN=127.0.0.1:0")
	}
	cmd.Env = append(env, extraEnv...)

	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("pipebin stderr pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start pipebin: %v", err)
	}

	buf := &lockedBuffer{}
	addrCh := make(chan string, 1)
	done := make(chan struct{})
	var waitErr error

	go func() {
		sc := bufio.NewScanner(stderrPipe)
		sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
		found := false
		for sc.Scan() {
			line := sc.Text()
			_, _ = buf.Write([]byte(line + "\n"))
			if !found && strings.Contains(line, "msg=listening") {
				if addr := extractLogField(line, "listen"); addr != "" {
					found = true
					addrCh <- addr
				}
			}
		}
	}()
	go func() { waitErr = cmd.Wait(); close(done) }()

	t.Cleanup(func() {
		stopProcess(cmd, done)
		if t.Failed() {
			t.Logf("pipebin stderr:\n%s", buf.String())
		}
	})

	select {
	case addr := <-addrCh:
		return &pipebinProc{addr: addr, stderr: buf}
	case <-done:
		t.Fatalf("pipebin exited before listening: %v\nstderr:\n%s", waitErr, buf.String())
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for pipebin to listen\nstderr:\n%s", buf.String())
	}
	return nil
}

func extractLogField(line, key string) string {
	prefix := key + "="
	for _, tok := range strings.Fields(line) {
		if v, ok := strings.CutPrefix(tok, prefix); ok {
			return strings.Trim(v, `"`)
		}
	}
	return ""
}

func startNginx(t *testing.T, upstreamAddr string) string {
	t.Helper()

	dir := t.TempDir()
	certPath, keyPath := generateSelfSignedCert(t, dir)
	addr := freeLoopbackAddr(t)

	for _, sub := range []string{"body", "proxy", "fastcgi", "uwsgi", "scgi"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatalf("mkdir nginx temp dir: %v", err)
		}
	}

	errLogPath := filepath.Join(dir, "error.log")
	confPath := filepath.Join(dir, "nginx.conf")

	// Mirrors NixOS nginx recommendedProxySettings + http2=false + TLS at nginx.
	// Uses $http_host rather than $host so the ephemeral loopback port survives
	// in Host (on production port 443, $host and $http_host are equivalent).
	conf := fmt.Sprintf(`daemon off;
pid %[1]s/nginx.pid;
error_log %[2]s notice;
events {}
http {
  access_log off;
  client_body_temp_path %[1]s/body;
  proxy_temp_path %[1]s/proxy;
  fastcgi_temp_path %[1]s/fastcgi;
  uwsgi_temp_path %[1]s/uwsgi;
  scgi_temp_path %[1]s/scgi;

  proxy_redirect off;
  proxy_connect_timeout 60s;
  proxy_send_timeout 60s;
  proxy_read_timeout 60s;
  proxy_set_header Host $http_host;
  proxy_set_header X-Real-IP $remote_addr;
  proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
  proxy_set_header X-Forwarded-Proto $scheme;
  proxy_set_header X-Forwarded-Host $http_host;
  proxy_set_header X-Forwarded-Server $hostname;

  server {
    listen %[3]s ssl;
    ssl_certificate %[4]s;
    ssl_certificate_key %[5]s;

    location / {
      proxy_pass http://%[6]s;
      proxy_http_version 2;
      proxy_request_buffering off;
      proxy_buffering off;
      client_max_body_size 0;
      proxy_read_timeout 1h;
      proxy_send_timeout 1h;
      client_body_timeout 1h;
      access_log off;
      proxy_set_header Host $http_host;
      proxy_set_header X-Real-IP $remote_addr;
      proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
      proxy_set_header X-Forwarded-Proto $scheme;
      proxy_set_header X-Forwarded-Host $http_host;
      proxy_set_header X-Forwarded-Server $hostname;
    }
  }
}
`, dir, errLogPath, addr, certPath, keyPath, upstreamAddr)

	if err := os.WriteFile(confPath, []byte(conf), 0o600); err != nil {
		t.Fatalf("write nginx.conf: %v", err)
	}

	cmd := exec.Command(nginxBin, "-e", errLogPath, "-p", dir, "-c", confPath)
	stderrBuf := &lockedBuffer{}
	cmd.Stderr = stderrBuf
	cmd.Stdout = stderrBuf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nginx: %v", err)
	}

	done := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); close(done) }()

	t.Cleanup(func() {
		stopProcess(cmd, done)
		if t.Failed() {
			t.Logf("nginx stderr:\n%s", stderrBuf.String())
			if data, err := os.ReadFile(errLogPath); err == nil && len(data) > 0 {
				t.Logf("nginx error.log:\n%s", data)
			}
		}
	})

	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case <-done:
			errLog, _ := os.ReadFile(errLogPath)
			t.Fatalf("nginx exited before listening: %v\nstderr:\n%s\nerror.log:\n%s", waitErr, stderrBuf.String(), errLog)
		default:
		}
		if conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			_ = conn.Close()
			return "https://" + addr
		}
		if time.Now().After(deadline) {
			errLog, _ := os.ReadFile(errLogPath)
			t.Fatalf("timed out waiting for nginx on %s\nstderr:\n%s\nerror.log:\n%s", addr, stderrBuf.String(), errLog)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type stack struct {
	pipebin *pipebinProc
	baseURL string
}

func startStack(t *testing.T, extraEnv ...string) *stack {
	t.Helper()
	pb := startPipebin(t, append([]string{"PIPEBIN_TRUSTED_PROXIES=127.0.0.1"}, extraEnv...)...)
	return &stack{pipebin: pb, baseURL: startNginx(t, pb.addr)}
}

func stopProcess(cmd *exec.Cmd, done <-chan struct{}) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	select {
	case <-done:
		return
	default:
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-done:
		return
	case <-time.After(2 * time.Second):
	}
	_ = cmd.Process.Kill()
	<-done
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func generateSelfSignedCert(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ecdsa key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create self-signed cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal private key: %v", err)
	}
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

type curlStream struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdout  *bufio.Reader
	stderr  *lockedBuffer
	done    chan struct{}
	waitErr error
}

func (c *curlStream) wait() error {
	<-c.done
	return c.waitErr
}

func startCurlStream(t *testing.T, ctx context.Context, withStdin bool, args ...string) *curlStream {
	t.Helper()

	cmd := exec.CommandContext(ctx, curlBin, args...)
	var stdin io.WriteCloser
	var err error
	if withStdin {
		if stdin, err = cmd.StdinPipe(); err != nil {
			t.Fatalf("curl stdin pipe: %v", err)
		}
	}
	// An os.Pipe instead of StdoutPipe: Wait closes StdoutPipe's read end
	// when curl exits, which loses output the test has not read yet.
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatalf("curl stdout pipe: %v", err)
	}
	cmd.Stdout = stdoutW
	stderrBuf := &lockedBuffer{}
	cmd.Stderr = stderrBuf

	err = cmd.Start()
	stdoutW.Close()
	if err != nil {
		stdoutR.Close()
		t.Fatalf("start curl %v: %v", args, err)
	}

	done := make(chan struct{})
	cs := &curlStream{
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReader(stdoutR),
		stderr: stderrBuf,
		done:   done,
	}
	go func() { cs.waitErr = cmd.Wait(); close(done) }()

	t.Cleanup(func() {
		if stdin != nil {
			_ = stdin.Close()
		}
		stopProcess(cmd, done)
		stdoutR.Close()
	})
	return cs
}

func readLineTimeout(t *testing.T, r *bufio.Reader, timeout time.Duration) string {
	t.Helper()
	type res struct {
		line string
		err  error
	}
	ch := make(chan res, 1)
	go func() { line, err := r.ReadString('\n'); ch <- res{line, err} }()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("read line failed: %v (partial=%q)", r.err, r.line)
		}
		return strings.TrimSpace(r.line)
	case <-time.After(timeout):
		t.Fatalf("timed out after %s waiting for line", timeout)
		return ""
	}
}

func runCurl(t *testing.T, ctx context.Context, stdin io.Reader, dir string, args ...string) (stdout, stderr []byte, err error) {
	t.Helper()
	cmd := exec.CommandContext(ctx, curlBin, args...)
	cmd.Stdin = stdin
	cmd.Dir = dir
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err = cmd.Run()
	return outBuf.Bytes(), errBuf.Bytes(), err
}

func runCurlStatus(t *testing.T, ctx context.Context, stdin io.Reader, args ...string) (status int, headers map[string]string, body []byte) {
	t.Helper()
	hdrFile := filepath.Join(t.TempDir(), "headers.txt")
	fullArgs := append([]string{"-sS", "-D", hdrFile, "-w", "\n%{http_code}"}, args...)
	out, stderr, err := runCurl(t, ctx, stdin, "", fullArgs...)
	if err != nil {
		t.Fatalf("curl %v failed: %v\nstderr: %s\nstdout: %s", args, err, stderr, out)
	}
	idx := bytes.LastIndexByte(out, '\n')
	if idx < 0 {
		t.Fatalf("unexpected curl output without status line: %q", out)
	}
	status, err = strconv.Atoi(strings.TrimSpace(string(out[idx+1:])))
	if err != nil {
		t.Fatalf("parse curl http_code %q: %v", out[idx+1:], err)
	}
	rawHdr, err := os.ReadFile(hdrFile)
	if err != nil {
		t.Fatalf("read curl headers: %v", err)
	}
	return status, parseFinalHeaders(string(rawHdr)), out[:idx]
}

func expectStatus(t *testing.T, ctx context.Context, stdin io.Reader, want int, args ...string) (map[string]string, []byte) {
	t.Helper()
	status, hdrs, body := runCurlStatus(t, ctx, stdin, args...)
	if status != want {
		t.Fatalf("curl %v status = %d, want %d (body=%q)", args, status, want, body)
	}
	return hdrs, body
}

func curlDownloadOJ(t *testing.T, ctx context.Context, link string) (string, map[string]string) {
	t.Helper()
	dlDir := t.TempDir()
	hdrFile := filepath.Join(t.TempDir(), "hdr.txt")
	if _, stderr, err := runCurl(t, ctx, nil, dlDir, "-sS", "-f", "-k", "--http1.1", "-D", hdrFile, "-OJ", link); err != nil {
		t.Fatalf("curl -OJ %s failed: %v\nstderr: %s", link, err, stderr)
	}
	rawHdr, err := os.ReadFile(hdrFile)
	if err != nil {
		t.Fatal(err)
	}
	return dlDir, parseFinalHeaders(string(rawHdr))
}

func parseFinalHeaders(raw string) map[string]string {
	out := make(map[string]string)
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	blocks := strings.Split(strings.TrimSpace(raw), "\n\n")
	for _, line := range strings.Split(blocks[len(blocks)-1], "\n")[1:] {
		if k, v, ok := strings.Cut(line, ":"); ok {
			out[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
		}
	}
	return out
}

func writeRandomFile(t *testing.T, path string, size int64) string {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(f, h), rand.Reader, size); err != nil {
		t.Fatalf("write random file %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sha256File(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatalf("hash %s: %v", path, err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sha256Bytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
