package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"pipebin/internal/pipe"
	"pipebin/internal/server"
)

const (
	readHeaderTimeout = 30 * time.Second
	idleTimeout       = 2 * time.Minute
	shutdownTimeout   = 10 * time.Second
)

func main() {
	cfg, err := parseConfig(os.Args[1:], os.LookupEnv, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "pipebin: %v\n", err)
		os.Exit(2)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	if err := run(cfg, logger); err != nil {
		logger.Error("pipebin exited with error", "err", err)
		os.Exit(1)
	}
}

func run(cfg Config, logger *slog.Logger) error {
	store := pipe.NewStore(pipe.Config{
		MaxBuffer:   cfg.MaxBuffer,
		MaxActive:   cfg.MaxActive,
		MaxMemory:   cfg.MaxMemory,
		MaxSize:     cfg.MaxSize,
		WaitTTL:     cfg.WaitTTL,
		IdleTimeout: cfg.IdleTimeout,
		IDLength:    cfg.IDLength,
	})
	defer store.Close()

	handler := server.New(server.Config{
		BaseURL:         cfg.BaseURL,
		TrustedProxies:  cfg.TrustedProxies,
		UploadPasswords: cfg.UploadPasswords,
		TLS:             cfg.TLSEnabled(),
	}, store, logger)

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	if cfg.TLSEnabled() {
		protocols.SetHTTP2(true)
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}

	srv := &http.Server{
		Handler:           handler,
		Protocols:         protocols,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	// An HTTP/2 stream's write deadline only queues a reset. When the peer
	// stops reading, the socket write stalls and the reset is never sent;
	// closing a connection whose writes stall for the idle timeout releases
	// such a download.
	if cfg.IdleTimeout > 0 {
		srv.HTTP2 = &http.HTTP2Config{WriteByteTimeout: cfg.IdleTimeout}
	}

	if cfg.TLSEnabled() {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			return fmt.Errorf("load TLS keypair: %w", err)
		}
		srv.TLSConfig = &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		}
	}

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.Listen, err)
	}

	logger.Info("listening",
		"listen", ln.Addr().String(),
		"tls", cfg.TLSEnabled(),
		"max_buffer", cfg.MaxBuffer,
		"max_active", cfg.MaxActive,
		"max_memory", cfg.MaxMemory,
		"max_size", cfg.MaxSize,
		"wait_ttl", cfg.WaitTTL,
		"idle_timeout", cfg.IdleTimeout,
		"id_length", cfg.IDLength,
	)

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	serveErr := make(chan error, 1)
	go func() {
		var err error
		if cfg.TLSEnabled() {
			err = srv.ServeTLS(ln, "", "")
		} else {
			err = srv.Serve(ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	select {
	case err := <-serveErr:
		return err
	case <-sigCtx.Done():
		logger.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Warn("graceful shutdown timed out; closing active transfers", "err", err)
			store.Close()
			_ = srv.Close()
		} else {
			store.Close()
		}
		return <-serveErr
	}
}
