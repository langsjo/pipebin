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
	maxIDLength      = 32
	defaultListen    = ":8080"
	defaultMaxBuffer = 64 << 20
	defaultMaxActive = 8
	defaultMaxMemory = 512 << 20
	defaultMaxSize   = 0
	defaultWaitTTL   = 10 * time.Minute
	defaultIdle      = 10 * time.Minute
	// minMaxBuffer keeps the per-pipe buffer above the 512-byte content-type
	// sniff window; a smaller buffer would block uploads that never fill it.
	minMaxBuffer    = 4 << 10
	defaultIDLength = 4
)

// Config holds the parsed runtime configuration for pipebin.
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

// TLSEnabled reports whether TLS is configured.
func (c Config) TLSEnabled() bool {
	return c.TLSCert != "" && c.TLSKey != ""
}

func parseConfig(args []string, lookupEnv func(string) (string, bool), stderr io.Writer) (Config, error) {
	fs := flag.NewFlagSet("pipebin", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		listenFlag         string
		baseURLFlag        string
		trustedProxiesFlag string
		maxBufferFlag      string
		maxActiveFlag      string
		maxMemoryFlag      string
		maxSizeFlag        string
		waitTTLFlag        string
		idleTimeoutFlag    string
		idLengthFlag       string
		tlsCertFlag        string
		tlsKeyFlag         string
	)

	fs.StringVar(&listenFlag, "listen", defaultListen, "address to listen on (env: PIPEBIN_LISTEN)")
	fs.StringVar(&baseURLFlag, "base-url", "", "public base URL for generated links (env: PIPEBIN_BASE_URL)")
	fs.StringVar(&trustedProxiesFlag, "trusted-proxies", "", "comma-separated trusted proxy IPs or CIDRs (env: PIPEBIN_TRUSTED_PROXIES)")
	fs.StringVar(&maxBufferFlag, "max-buffer", "64MiB", "per-pipe RAM buffer cap (env: PIPEBIN_MAX_BUFFER)")
	fs.StringVar(&maxActiveFlag, "max-active", strconv.Itoa(defaultMaxActive), "maximum concurrent pipes (env: PIPEBIN_MAX_ACTIVE)")
	fs.StringVar(&maxMemoryFlag, "max-memory", "512MiB", "maximum total reserved buffer memory (env: PIPEBIN_MAX_MEMORY)")
	fs.StringVar(&maxSizeFlag, "max-size", "0", "maximum upload size, 0 for unlimited (env: PIPEBIN_MAX_SIZE)")
	fs.StringVar(&waitTTLFlag, "wait-ttl", defaultWaitTTL.String(), "time for an upload and a downloader to both start (env: PIPEBIN_WAIT_TTL)")
	fs.StringVar(&idleTimeoutFlag, "idle-timeout", defaultIdle.String(), "close a transfer when no data moves for this long, 0 to disable (env: PIPEBIN_IDLE_TIMEOUT)")
	fs.StringVar(&idLengthFlag, "id-length", strconv.Itoa(defaultIDLength), "minimum generated pipe ID length (env: PIPEBIN_ID_LENGTH)")
	fs.StringVar(&tlsCertFlag, "tls-cert", "", "path to TLS certificate PEM file (env: PIPEBIN_TLS_CERT)")
	fs.StringVar(&tlsKeyFlag, "tls-key", "", "path to TLS private key PEM file (env: PIPEBIN_TLS_KEY)")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})

	resolve := func(flagName, flagVal, envName, def string) string {
		if setFlags[flagName] {
			return flagVal
		}
		if v, ok := lookupEnv(envName); ok && v != "" {
			return v
		}
		return def
	}

	listen := resolve("listen", listenFlag, "PIPEBIN_LISTEN", defaultListen)
	baseURL := resolve("base-url", baseURLFlag, "PIPEBIN_BASE_URL", "")
	trustedRaw := resolve("trusted-proxies", trustedProxiesFlag, "PIPEBIN_TRUSTED_PROXIES", "")
	maxBufferRaw := resolve("max-buffer", maxBufferFlag, "PIPEBIN_MAX_BUFFER", "64MiB")
	maxActiveRaw := resolve("max-active", maxActiveFlag, "PIPEBIN_MAX_ACTIVE", strconv.Itoa(defaultMaxActive))
	maxMemoryRaw := resolve("max-memory", maxMemoryFlag, "PIPEBIN_MAX_MEMORY", "512MiB")
	maxSizeRaw := resolve("max-size", maxSizeFlag, "PIPEBIN_MAX_SIZE", "0")
	waitTTLRaw := resolve("wait-ttl", waitTTLFlag, "PIPEBIN_WAIT_TTL", defaultWaitTTL.String())
	idleTimeoutRaw := resolve("idle-timeout", idleTimeoutFlag, "PIPEBIN_IDLE_TIMEOUT", defaultIdle.String())
	idLengthRaw := resolve("id-length", idLengthFlag, "PIPEBIN_ID_LENGTH", strconv.Itoa(defaultIDLength))
	tlsCert := resolve("tls-cert", tlsCertFlag, "PIPEBIN_TLS_CERT", "")
	tlsKey := resolve("tls-key", tlsKeyFlag, "PIPEBIN_TLS_KEY", "")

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
	if maxSize < 0 {
		return Config{}, fmt.Errorf("max-size must be non-negative, got %d", maxSize)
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
	if pwRaw, ok := lookupEnv("PIPEBIN_UPLOAD_PASSWORDS"); ok {
		uploadPasswords = parsePasswordList(pwRaw)
		if strings.TrimSpace(pwRaw) != "" && len(uploadPasswords) == 0 {
			return Config{}, errors.New("PIPEBIN_UPLOAD_PASSWORDS is set but lists no passwords")
		}
		for _, pw := range uploadPasswords {
			if !server.ValidPathSegment(pw) {
				return Config{}, errors.New("PIPEBIN_UPLOAD_PASSWORDS entries may contain only letters, digits and . _ ~ - (at most 128 bytes)")
			}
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

func parsePasswordList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	var out []string
	for _, part := range parts {
		pw := strings.TrimSpace(part)
		if pw != "" {
			out = append(out, pw)
		}
	}
	return out
}

// parseSize parses a non-negative byte size.
// Suffixes K/M/G/T and KiB/MiB/GiB/TiB are 1024-based; KB/MB/GB/TB are 1000-based.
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
	if err != nil || num < 0 {
		return 0, fmt.Errorf("invalid number in %q", s)
	}

	suffix := strings.ToLower(strings.TrimSpace(s[i:]))
	var mult int64
	switch suffix {
	case "", "b":
		mult = 1
	case "k", "kib":
		mult = 1 << 10
	case "m", "mib":
		mult = 1 << 20
	case "g", "gib":
		mult = 1 << 30
	case "t", "tib":
		mult = 1 << 40
	case "kb":
		mult = 1_000
	case "mb":
		mult = 1_000_000
	case "gb":
		mult = 1_000_000_000
	case "tb":
		mult = 1_000_000_000_000
	default:
		return 0, fmt.Errorf("unknown size suffix %q", s[i:])
	}

	if num > math.MaxInt64/mult {
		return 0, fmt.Errorf("size %q overflows int64", s)
	}
	return num * mult, nil
}
