package main

import (
	"bytes"
	"errors"
	"flag"
	"maps"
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
		{"0", 0}, {"123", 123}, {"512B", 512}, {"512b", 512},
		{"1K", 1 << 10}, {"1k", 1 << 10}, {"2KiB", 2 << 10},
		{"64M", 64 << 20}, {"64MiB", 64 << 20},
		{"2G", 2 << 30}, {"2GiB", 2 << 30},
		{"1T", 1 << 40}, {"1TiB", 1 << 40},
		{"1KB", 1_000}, {"5MB", 5_000_000}, {"3GB", 3_000_000_000}, {"1TB", 1_000_000_000_000},
		{"  16 MiB ", 16 << 20},
	}
	for _, tc := range cases {
		if got, err := parseSize(tc.in); err != nil || got != tc.want {
			t.Errorf("parseSize(%q) = (%d, %v), want (%d, nil)", tc.in, got, err, tc.want)
		}
	}
	for _, in := range []string{"", "   ", "-1", "-10MiB", "abc", "10XB", "1.5MiB", "999999999TiB"} {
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
		WaitTTL:     10 * time.Minute,
		IdleTimeout: 10 * time.Minute,
		IDLength:    4,
	}
	if !reflect.DeepEqual(cfg, want) || cfg.TLSEnabled() {
		t.Fatalf("got %+v (tls=%v), want %+v", cfg, cfg.TLSEnabled(), want)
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

	var stderr bytes.Buffer
	cfg, err := parseConfig(nil, mapEnv(env), &stderr)
	if err != nil {
		t.Fatalf("parseConfig env failed: %v", err)
	}
	wantEnv := Config{
		Listen:  "127.0.0.1:9000",
		BaseURL: "https://env.example.com",
		TrustedProxies: []netip.Prefix{
			netip.MustParsePrefix("127.0.0.1/32"),
			netip.MustParsePrefix("10.0.0.0/8"),
			netip.MustParsePrefix("::1/128"),
		},
		MaxBuffer:       8 << 20,
		MaxActive:       16,
		MaxMemory:       128_000_000,
		MaxSize:         1 << 30,
		WaitTTL:         30 * time.Second,
		IdleTimeout:     0,
		IDLength:        6,
		TLSCert:         "/env/cert.pem",
		TLSKey:          "/env/key.pem",
		UploadPasswords: []string{"alpha", "beta", "gamma"},
	}
	if !reflect.DeepEqual(cfg, wantEnv) || !cfg.TLSEnabled() {
		t.Fatalf("env config = %+v (tls=%v), want %+v", cfg, cfg.TLSEnabled(), wantEnv)
	}

	// Flags override env, including empty values and invalid env values.
	envWithBad := maps.Clone(env)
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
	wantFlags := Config{
		Listen:          ":9999",
		TrustedProxies:  []netip.Prefix{netip.MustParsePrefix("192.168.1.5/32")},
		MaxBuffer:       4 << 20,
		MaxActive:       4,
		MaxMemory:       32 << 20,
		WaitTTL:         2 * time.Minute,
		IdleTimeout:     90 * time.Second,
		IDLength:        5,
		UploadPasswords: []string{"alpha", "beta", "gamma"},
	}
	if !reflect.DeepEqual(cfg, wantFlags) || cfg.TLSEnabled() {
		t.Fatalf("flag config = %+v (tls=%v), want %+v", cfg, cfg.TLSEnabled(), wantFlags)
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
	var stderr bytes.Buffer
	if _, err := parseConfig([]string{"-h"}, mapEnv(nil), &stderr); !errors.Is(err, flag.ErrHelp) || stderr.Len() == 0 {
		t.Fatalf("parseConfig(-h) = %v with %d bytes of usage, want flag.ErrHelp and usage", err, stderr.Len())
	}
}
