package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"pipebin/internal/server"
)

const (
	maxIDLength = 32
	// minMaxBuffer keeps the per-pipe buffer above the 512-byte content-type
	// sniff window; a smaller buffer would block uploads that never fill it.
	minMaxBuffer = 4 << 10
)

type Config struct {
	Listen          string
	BaseURL         string
	TrustedProxies  []netip.Prefix
	MaxBuffer       int64
	MaxActive       int
	MaxMemory       int64
	MaxSize         int64
	WaitTTL         time.Duration
	IdleTimeout     time.Duration
	IDLength        int
	TLSCert         string
	TLSKey          string
	UploadPasswords []string
}

func (c Config) TLSEnabled() bool {
	return c.TLSCert != "" && c.TLSKey != ""
}

func parseConfig(args []string, lookupEnv func(string) (string, bool), stderr io.Writer) (Config, error) {
	fs := flag.NewFlagSet("pipebin", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		listen, baseURL, trustedRaw, maxBufferRaw, maxActiveRaw, maxMemoryRaw string
		maxSizeRaw, waitTTLRaw, idleTimeoutRaw, idLengthRaw, tlsCert, tlsKey  string
	)
	opts := []struct {
		dst                   *string
		name, env, def, usage string
	}{
		{&listen, "listen", "PIPEBIN_LISTEN", ":8080", "address to listen on"},
		{&baseURL, "base-url", "PIPEBIN_BASE_URL", "", "public base URL for generated links"},
		{&trustedRaw, "trusted-proxies", "PIPEBIN_TRUSTED_PROXIES", "", "comma-separated trusted proxy IPs or CIDRs"},
		{&maxBufferRaw, "max-buffer", "PIPEBIN_MAX_BUFFER", "64MiB", "per-pipe RAM buffer cap"},
		{&maxActiveRaw, "max-active", "PIPEBIN_MAX_ACTIVE", "8", "maximum concurrent pipes"},
		{&maxMemoryRaw, "max-memory", "PIPEBIN_MAX_MEMORY", "512MiB", "maximum total reserved buffer memory"},
		{&maxSizeRaw, "max-size", "PIPEBIN_MAX_SIZE", "0", "maximum upload size, 0 for unlimited"},
		{&waitTTLRaw, "wait-ttl", "PIPEBIN_WAIT_TTL", "10m0s", "time for an upload and a downloader to both start"},
		{&idleTimeoutRaw, "idle-timeout", "PIPEBIN_IDLE_TIMEOUT", "10m0s", "close a transfer when no data moves for this long, 0 to disable"},
		{&idLengthRaw, "id-length", "PIPEBIN_ID_LENGTH", "4", "minimum generated pipe ID length"},
		{&tlsCert, "tls-cert", "PIPEBIN_TLS_CERT", "", "path to TLS certificate PEM file"},
		{&tlsKey, "tls-key", "PIPEBIN_TLS_KEY", "", "path to TLS private key PEM file"},
	}
	for _, o := range opts {
		fs.StringVar(o.dst, o.name, o.def, o.usage+" (env: "+o.env+")")
	}

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })
	for _, o := range opts {
		if !setFlags[o.name] {
			if v, ok := lookupEnv(o.env); ok && v != "" {
				*o.dst = v
			}
		}
	}

	if strings.TrimSpace(listen) == "" {
		return Config{}, errors.New("listen address must not be empty")
	}

	if baseURL != "" {
		u, err := url.Parse(baseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return Config{}, fmt.Errorf("invalid base-url %q: must be an http or https URL with a host", baseURL)
		}
	}

	trustedProxies, err := parseTrustedProxies(trustedRaw)
	if err != nil {
		return Config{}, fmt.Errorf("invalid trusted-proxies: %w", err)
	}

	maxBuffer, err := parseSize(maxBufferRaw)
	if err != nil {
		return Config{}, fmt.Errorf("invalid max-buffer %q: %w", maxBufferRaw, err)
	}
	if maxBuffer < minMaxBuffer {
		return Config{}, fmt.Errorf("max-buffer must be at least %d, got %d", minMaxBuffer, maxBuffer)
	}

	maxActive, err := strconv.Atoi(strings.TrimSpace(maxActiveRaw))
	if err != nil {
		return Config{}, fmt.Errorf("invalid max-active %q: %w", maxActiveRaw, err)
	}
	if maxActive <= 0 {
		return Config{}, fmt.Errorf("max-active must be positive, got %d", maxActive)
	}

	maxMemory, err := parseSize(maxMemoryRaw)
	if err != nil {
		return Config{}, fmt.Errorf("invalid max-memory %q: %w", maxMemoryRaw, err)
	}
	if maxMemory <= 0 {
		return Config{}, fmt.Errorf("max-memory must be positive, got %d", maxMemory)
	}
	if maxBuffer > maxMemory {
		return Config{}, fmt.Errorf("max-buffer (%d) must not exceed max-memory (%d)", maxBuffer, maxMemory)
	}

	maxSize, err := parseSize(maxSizeRaw)
	if err != nil {
		return Config{}, fmt.Errorf("invalid max-size %q: %w", maxSizeRaw, err)
	}

	waitTTL, err := time.ParseDuration(strings.TrimSpace(waitTTLRaw))
	if err != nil {
		return Config{}, fmt.Errorf("invalid wait-ttl %q: %w", waitTTLRaw, err)
	}
	if waitTTL <= 0 {
		return Config{}, fmt.Errorf("wait-ttl must be positive, got %s", waitTTL)
	}

	idleTimeout, err := time.ParseDuration(strings.TrimSpace(idleTimeoutRaw))
	if err != nil {
		return Config{}, fmt.Errorf("invalid idle-timeout %q: %w", idleTimeoutRaw, err)
	}
	if idleTimeout < 0 {
		return Config{}, fmt.Errorf("idle-timeout must not be negative, got %s", idleTimeout)
	}

	idLength, err := strconv.Atoi(strings.TrimSpace(idLengthRaw))
	if err != nil {
		return Config{}, fmt.Errorf("invalid id-length %q: %w", idLengthRaw, err)
	}
	// Links must stay within the 128-byte path segment limit as IDs grow.
	if idLength <= 0 || idLength > maxIDLength {
		return Config{}, fmt.Errorf("id-length must be between 1 and %d, got %d", maxIDLength, idLength)
	}

	if (tlsCert == "") != (tlsKey == "") {
		return Config{}, errors.New("tls-cert and tls-key must both be set or both be empty")
	}

	var uploadPasswords []string
	if pwRaw, ok := lookupEnv("PIPEBIN_UPLOAD_PASSWORDS"); ok && strings.TrimSpace(pwRaw) != "" {
		for part := range strings.SplitSeq(pwRaw, ",") {
			if pw := strings.TrimSpace(part); pw != "" {
				if !server.ValidPathSegment(pw) {
					return Config{}, errors.New("PIPEBIN_UPLOAD_PASSWORDS entries may contain only letters, digits and . _ ~ - (at most 128 bytes)")
				}
				uploadPasswords = append(uploadPasswords, pw)
			}
		}
		if len(uploadPasswords) == 0 {
			return Config{}, errors.New("PIPEBIN_UPLOAD_PASSWORDS is set but lists no passwords")
		}
	}

	return Config{
		Listen:          listen,
		BaseURL:         baseURL,
		TrustedProxies:  trustedProxies,
		MaxBuffer:       maxBuffer,
		MaxActive:       maxActive,
		MaxMemory:       maxMemory,
		MaxSize:         maxSize,
		WaitTTL:         waitTTL,
		IdleTimeout:     idleTimeout,
		IDLength:        idLength,
		TLSCert:         tlsCert,
		TLSKey:          tlsKey,
		UploadPasswords: uploadPasswords,
	}, nil
}

func parseTrustedProxies(raw string) ([]netip.Prefix, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	out := make([]netip.Prefix, 0, len(parts))
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			return nil, fmt.Errorf("empty entry in %q", raw)
		}
		if strings.Contains(token, "/") {
			pfx, err := netip.ParsePrefix(token)
			if err != nil {
				return nil, fmt.Errorf("invalid CIDR %q: %w", token, err)
			}
			out = append(out, pfx.Masked())
			continue
		}
		addr, err := netip.ParseAddr(token)
		if err != nil {
			return nil, fmt.Errorf("invalid IP %q: %w", token, err)
		}
		addr = addr.Unmap()
		out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return out, nil
}

// K/M/G/T and KiB/MiB/GiB/TiB are 1024-based; KB/MB/GB/TB are 1000-based.
var sizeUnits = map[string]int64{
	"": 1, "b": 1,
	"k": 1 << 10, "kib": 1 << 10,
	"m": 1 << 20, "mib": 1 << 20,
	"g": 1 << 30, "gib": 1 << 30,
	"t": 1 << 40, "tib": 1 << 40,
	"kb": 1_000, "mb": 1_000_000, "gb": 1_000_000_000, "tb": 1_000_000_000_000,
}

func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty size")
	}

	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 {
		return 0, fmt.Errorf("missing numeric value in %q", s)
	}

	num, err := strconv.ParseInt(s[:i], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number in %q", s)
	}

	mult, ok := sizeUnits[strings.ToLower(strings.TrimSpace(s[i:]))]
	if !ok {
		return 0, fmt.Errorf("unknown size suffix %q", s[i:])
	}
	if num > math.MaxInt64/mult {
		return 0, fmt.Errorf("size %q overflows int64", s)
	}
	return num * mult, nil
}
