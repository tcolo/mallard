// ha-coordinator monitors the primary and standby DuckDB Quack nodes,
// drives automatic failover, and exposes a simple HTTP API that the
// Quack gateway and query router poll for routing decisions.
//
// API:
//   GET  /api/topology   → current topology snapshot (JSON)
//   POST /api/failover   → trigger manual promotion of standby
//   GET  /health         → liveness probe
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/duckquack/ha/internal/topology"
)

type config struct {
	listen          string
	primaryAddr     string
	standbyAddr     string
	checkInterval   time.Duration
	failThreshold   int
	autoPromote     bool
	quackHealthPath string
	hookOnPromote   string // optional: URL to POST after a promotion
}

func main() {
	cfg := config{}
	flag.StringVar(&cfg.listen, "listen", ":8080", "HTTP listen address for the coordinator API")
	flag.StringVar(&cfg.primaryAddr, "primary", "localhost:9999", "Primary DuckDB Quack address (host:port)")
	flag.StringVar(&cfg.standbyAddr, "standby", "localhost:9998", "Standby DuckDB Quack address (host:port)")
	flag.DurationVar(&cfg.checkInterval, "interval", 2*time.Second, "Health check interval")
	flag.IntVar(&cfg.failThreshold, "fail-threshold", 3, "Consecutive failures before auto-promoting standby")
	flag.BoolVar(&cfg.autoPromote, "auto-promote", true, "Automatically promote standby when primary exceeds fail-threshold")
	flag.StringVar(&cfg.quackHealthPath, "health-path", "/health", "HTTP path to use for Quack node health checks")
	flag.StringVar(&cfg.hookOnPromote, "promote-hook", "", "URL to POST after a successful promotion (optional)")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	store := topology.New(cfg.primaryAddr, cfg.standbyAddr)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	go runHealthLoop(ctx, cfg, store)

	mux := http.NewServeMux()
	registerRoutes(mux, cfg, store, cancel)

	srv := &http.Server{
		Addr:         cfg.listen,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		slog.Info("ha-coordinator started", "addr", cfg.listen,
			"primary", cfg.primaryAddr, "standby", cfg.standbyAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "err", err)
			cancel()
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down ha-coordinator")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		slog.Error("graceful shutdown error", "err", err)
	}
}

func registerRoutes(mux *http.ServeMux, cfg config, store *topology.Store, cancel context.CancelFunc) {
	// GET /api/topology — current cluster topology
	mux.HandleFunc("GET /api/topology", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(store.Snapshot()); err != nil {
			slog.Error("encode topology", "err", err)
		}
	})

	// POST /api/failover — trigger immediate promotion of standby to primary
	mux.HandleFunc("POST /api/failover", func(w http.ResponseWriter, r *http.Request) {
		snap := store.Snapshot()
		slog.Info("manual failover requested",
			"current_primary", snap.Primary.Addr,
			"standby", snap.Standby.Addr)

		if err := store.Promote(); err != nil {
			slog.Warn("manual failover refused", "err", err)
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}

		updated := store.Snapshot()
		slog.Info("manual failover complete", "new_primary", updated.Primary.Addr)

		if cfg.hookOnPromote != "" {
			go callPromoteHook(cfg.hookOnPromote, updated)
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(updated)
	})

	// GET /health — liveness probe for the coordinator itself
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status":"ok"}`))
	})
}

// runHealthLoop polls both nodes and drives automatic failover.
func runHealthLoop(ctx context.Context, cfg config, store *topology.Store) {
	hc := &http.Client{Timeout: 2 * time.Second}
	ticker := time.NewTicker(cfg.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snap := store.Snapshot()

			// ── primary ──────────────────────────────────────────────────────
			primaryOK := pingNode(hc, snap.Primary.Addr, cfg.quackHealthPath)
			store.RecordPrimaryCheck(primaryOK)

			if !primaryOK {
				fails := store.PrimaryConsecFails()
				slog.Warn("primary health check failed",
					"addr", snap.Primary.Addr,
					"consec_fails", fails,
					"threshold", cfg.failThreshold)

				if cfg.autoPromote && fails >= cfg.failThreshold {
					triggerAutoPromotion(cfg, store)
				}
			}

			// ── standby ──────────────────────────────────────────────────────
			standbyOK := pingNode(hc, snap.Standby.Addr, cfg.quackHealthPath)
			store.RecordStandbyCheck(standbyOK)

			if !standbyOK {
				slog.Warn("standby health check failed", "addr", snap.Standby.Addr)
			}

			updated := store.Snapshot()
			slog.Debug("health check complete",
				"primary", updated.Primary.Addr,
				"primary_ok", updated.Primary.Healthy,
				"standby", updated.Standby.Addr,
				"standby_ok", updated.Standby.Healthy,
				"topology_version", updated.Version,
			)
		}
	}
}

func triggerAutoPromotion(cfg config, store *topology.Store) {
	snap := store.Snapshot()
	slog.Warn("primary exceeded fail threshold — promoting standby",
		"primary", snap.Primary.Addr,
		"standby", snap.Standby.Addr,
		"threshold", cfg.failThreshold,
	)
	if err := store.Promote(); err != nil {
		slog.Error("auto-promotion failed", "err", err)
		return
	}
	updated := store.Snapshot()
	slog.Info("auto-promotion succeeded", "new_primary", updated.Primary.Addr)
	if cfg.hookOnPromote != "" {
		go callPromoteHook(cfg.hookOnPromote, updated)
	}
}

// pingNode sends a GET to the node's health endpoint and returns true on 2xx/3xx.
func pingNode(hc *http.Client, addr, path string) bool {
	url := fmt.Sprintf("http://%s%s", addr, path)
	resp, err := hc.Get(url)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode < 500
}

// callPromoteHook notifies an external system of the topology change.
func callPromoteHook(hookURL string, snap topology.Snapshot) {
	body, _ := json.Marshal(snap)
	hc := &http.Client{Timeout: 5 * time.Second}
	resp, err := hc.Post(hookURL, "application/json",
		nopReadCloser(body))
	if err != nil {
		slog.Error("promote hook failed", "url", hookURL, "err", err)
		return
	}
	resp.Body.Close()
	slog.Info("promote hook called", "url", hookURL, "status", resp.StatusCode)
}

// nopReadCloser wraps a byte slice in an io.ReadCloser.
func nopReadCloser(b []byte) *bytesRC { return &bytesRC{b: b} }

type bytesRC struct {
	b   []byte
	pos int
}

func (r *bytesRC) Read(p []byte) (n int, err error) {
	n = copy(p, r.b[r.pos:])
	r.pos += n
	if r.pos >= len(r.b) {
		return n, fmt.Errorf("EOF")
	}
	return n, nil
}
func (r *bytesRC) Close() error { return nil }
