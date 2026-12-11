package main

import (
	"bytes"
	"errors"
	"flag"
	"net/netip"
	"reflect"
	"testing"
	"time"
)

func mapEnv(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestParseSize(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   string
		want int64
	}{
		{"0", 0},
		{"123", 123},
		{"512B", 512},
		{"512b", 512},
		{"1K", 1 << 10},
		{"1k", 1 << 10},
		{"2KiB", 2 << 10},
		{"64M", 64 << 20},
		{"64MiB", 64 << 20},
		{"2G", 2 << 30},
		{"2GiB", 2 << 30},
		{"1T", 1 << 40},
		{"1TiB", 1 << 40},
		{"1KB", 1_000},
		{"5MB", 5_000_000},
		{"3GB", 3_000_000_000},
		{"1TB", 1_000_000_000_000},
		{"  16 MiB ", 16 << 20},
	}

	for _, tc := range cases {
		got, err := parseSize(tc.in)
		if err != nil {
			t.Errorf("parseSize(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseSize(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}

	bad := []string{
		"",
		"   ",
		"-1",
		"-10MiB",
		"abc",
		"10XB",
		"1.5MiB",
		"999999999TiB",
	}
	for _, in := range bad {
		if got, err := parseSize(in); err == nil {
			t.Errorf("parseSize(%q) = %d, want error", in, got)
		}
	}
}

func TestParseConfigDefaults(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	cfg, err := parseConfig(nil, mapEnv(nil), &stderr)
	if err != nil {
		t.Fatalf("parseConfig defaults failed: %v", err)
	}

	want := Config{
		Listen:      ":8080",
		MaxBuffer:   64 << 20,
		MaxActive:   8,
		MaxMemory:   512 << 20,
		MaxSize:     0,
		WaitTTL:     10 * time.Minute,
		IdleTimeout: 10 * time.Minute,
		IDLength:    4,
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
	if cfg.TLSEnabled() {
		t.Fatalf("expected TLSEnabled() == false")
	}
}

func TestParseConfigPrecedence(t *testing.T) {
	t.Parallel()

	env := map[string]string{
		"PIPEBIN_LISTEN":           "127.0.0.1:9000",
		"PIPEBIN_BASE_URL":         "https://env.example.com",
		"PIPEBIN_TRUSTED_PROXIES":  "127.0.0.1, 10.0.0.0/8, ::1",
		"PIPEBIN_MAX_BUFFER":       "8MiB",
		"PIPEBIN_MAX_ACTIVE":       "16",
		"PIPEBIN_MAX_MEMORY":       "128MB",
		"PIPEBIN_MAX_SIZE":         "1G",
		"PIPEBIN_WAIT_TTL":         "30s",
		"PIPEBIN_IDLE_TIMEOUT":     "0",
		"PIPEBIN_ID_LENGTH":        "6",
		"PIPEBIN_TLS_CERT":         "/env/cert.pem",
		"PIPEBIN_TLS_KEY":          "/env/key.pem",
		"PIPEBIN_UPLOAD_PASSWORDS": "alpha, beta , , gamma",
	}

	// Env overrides defaults.
	var stderr bytes.Buffer
	cfg, err := parseConfig(nil, mapEnv(env), &stderr)
	if err != nil {
		t.Fatalf("parseConfig env failed: %v", err)
	}
	if cfg.Listen != "127.0.0.1:9000" ||
		cfg.BaseURL != "https://env.example.com" ||
		cfg.MaxBuffer != 8<<20 ||
		cfg.MaxActive != 16 ||
		cfg.MaxMemory != 128_000_000 ||
		cfg.MaxSize != 1<<30 ||
		cfg.WaitTTL != 30*time.Second ||
		cfg.IdleTimeout != 0 ||
		cfg.IDLength != 6 ||
		cfg.TLSCert != "/env/cert.pem" ||
		cfg.TLSKey != "/env/key.pem" ||
		!cfg.TLSEnabled() {
		t.Fatalf("unexpected env config: %+v", cfg)
	}
	wantProxies := []netip.Prefix{
		netip.MustParsePrefix("127.0.0.1/32"),
		netip.MustParsePrefix("10.0.0.0/8"),
		netip.MustParsePrefix("::1/128"),
	}
	if !reflect.DeepEqual(cfg.TrustedProxies, wantProxies) {
		t.Fatalf("TrustedProxies = %v, want %v", cfg.TrustedProxies, wantProxies)
	}
	wantPasswords := []string{"alpha", "beta", "gamma"}
	if !reflect.DeepEqual(cfg.UploadPasswords, wantPasswords) {
		t.Fatalf("UploadPasswords = %v, want %v", cfg.UploadPasswords, wantPasswords)
	}

	// Flags override env (including overriding with empty string or overriding an invalid env value).
	envWithBad := make(map[string]string, len(env))
	for k, v := range env {
		envWithBad[k] = v
	}
	envWithBad["PIPEBIN_MAX_BUFFER"] = "not-a-size"

	args := []string{
		"-listen", ":9999",
		"-base-url", "",
		"-trusted-proxies", "192.168.1.5",
		"-max-buffer", "4M",
		"-max-active", "4",
		"-max-memory", "32MiB",
		"-max-size", "0",
		"-wait-ttl", "2m",
		"-idle-timeout", "90s",
		"-id-length", "5",
		"-tls-cert", "",
		"-tls-key", "",
	}
	cfg, err = parseConfig(args, mapEnv(envWithBad), &stderr)
	if err != nil {
		t.Fatalf("parseConfig flags override failed: %v", err)
	}
	if cfg.Listen != ":9999" ||
		cfg.BaseURL != "" ||
		cfg.MaxBuffer != 4<<20 ||
		cfg.MaxActive != 4 ||
		cfg.MaxMemory != 32<<20 ||
		cfg.MaxSize != 0 ||
		cfg.WaitTTL != 2*time.Minute ||
		cfg.IdleTimeout != 90*time.Second ||
		cfg.IDLength != 5 ||
		cfg.TLSCert != "" ||
		cfg.TLSKey != "" ||
		cfg.TLSEnabled() {
		t.Fatalf("unexpected flag-overridden config: %+v", cfg)
	}
	if !reflect.DeepEqual(cfg.TrustedProxies, []netip.Prefix{netip.MustParsePrefix("192.168.1.5/32")}) {
		t.Fatalf("TrustedProxies = %v", cfg.TrustedProxies)
	}
	if !reflect.DeepEqual(cfg.UploadPasswords, wantPasswords) {
		t.Fatalf("UploadPasswords should still come from env: %v", cfg.UploadPasswords)
	}
}

func TestParseConfigValidationErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"only tls cert", []string{"-tls-cert", "cert.pem"}, nil},
		{"only tls key", nil, map[string]string{"PIPEBIN_TLS_KEY": "key.pem"}},
		{"bad base url", []string{"-base-url", "ftp://example.com"}, nil},
		{"base url no host", []string{"-base-url", "https://"}, nil},
		{"bad trusted proxy", []string{"-trusted-proxies", "not-an-ip"}, nil},
		{"empty trusted proxy item", []string{"-trusted-proxies", "127.0.0.1,"}, nil},
		{"zero max buffer", []string{"-max-buffer", "0"}, nil},
		{"max buffer below sniff-safe minimum", []string{"-max-buffer", "4095"}, nil},
		{"negative idle timeout", []string{"-idle-timeout", "-1s"}, nil},
		{"bad idle timeout", []string{"-idle-timeout", "never"}, nil},
		{"bad max buffer", []string{"-max-buffer", "12ZB"}, nil},
		{"zero max active", []string{"-max-active", "0"}, nil},
		{"zero max memory", []string{"-max-memory", "0"}, nil},
		{"max buffer above max memory", []string{"-max-memory", "32MiB"}, nil},
		{"negative max size", []string{"-max-size", "-5"}, nil},
		{"bad wait ttl", []string{"-wait-ttl", "forever"}, nil},
		{"nonpositive wait ttl", []string{"-wait-ttl", "0s"}, nil},
		{"zero id length", []string{"-id-length", "0"}, nil},
		{"id length above maximum", []string{"-id-length", "33"}, nil},
		{"empty listen", []string{"-listen", " "}, nil},
		{"positional arg", []string{"extra"}, nil},
		{"unknown flag", []string{"-upload-passwords", "secret"}, nil},
		{"upload passwords without entries", nil, map[string]string{"PIPEBIN_UPLOAD_PASSWORDS": " , "}},
		{"upload password outside the path character set", nil, map[string]string{"PIPEBIN_UPLOAD_PASSWORDS": "ok,not ok"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var stderr bytes.Buffer
			if cfg, err := parseConfig(tc.args, mapEnv(tc.env), &stderr); err == nil {
				t.Fatalf("expected error, got config %+v", cfg)
			}
		})
	}
}

func TestParseConfigHelp(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	_, err := parseConfig([]string{"-h"}, mapEnv(nil), &stderr)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
	if stderr.Len() == 0 {
		t.Fatalf("expected help output on stderr")
	}
}
