// quack-gateway is the entry point for all Quack client connections.
// It authenticates requests, classifies the SQL as read or write, queries
// the HA coordinator for the current topology, and proxies to the correct
// DuckDB backend — writes always go to the primary, reads to any healthy node.
//
// The Quack protocol is HTTP-based and transfers DuckDB's native vector blocks.
// The gateway works at the HTTP level: it peeks at the body to classify SQL,
// then forwards the full request (including the unread body) as-is.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/duckquack/ha/internal/sqlparse"
	"github.com/duckquack/ha/internal/topology"
)

// ─── config ──────────────────────────────────────────────────────────────────

type config struct {
	listen         string
	coordinatorURL string
	token          string
	cacheTTL       time.Duration
	maxBodyPeek    int
	readBalance    string // "primary-first" | "round-robin" | "standby-first"
	requestTimeout time.Duration
}

// ─── topology cache ───────────────────────────────────────────────────────────

// topoCache holds a short-lived cached copy of the topology so every request
// does not need a coordinator round-trip.
type topoCache struct {
	mu        sync.RWMutex
	snap      topology.Snapshot
	fetchedAt time.Time
	ttl       time.Duration
	fetch     func() (topology.Snapshot, error)
}

func newTopoCache(ttl time.Duration, fetch func() (topology.Snapshot, error)) *topoCache {
	return &topoCache{ttl: ttl, fetch: fetch}
}

// get returns a cached snapshot, refreshing if the TTL has elapsed.
// On refresh failure it returns the stale snapshot and logs a warning.
func (c *topoCache) get() (topology.Snapshot, error) {
	c.mu.RLock()
	if !c.fetchedAt.IsZero() && time.Since(c.fetchedAt) < c.ttl {
		snap := c.snap
		c.mu.RUnlock()
		return snap, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	// Double-checked: another goroutine may have refreshed while we waited.
	if !c.fetchedAt.IsZero() && time.Since(c.fetchedAt) < c.ttl {
		return c.snap, nil
	}
	snap, err := c.fetch()
	if err != nil {
		if c.fetchedAt.IsZero() {
			return topology.Snapshot{}, fmt.Errorf("initial topology fetch: %w", err)
		}
		slog.Warn("topology refresh failed; serving stale", "err", err,
			"stale_age", time.Since(c.fetchedAt).Round(time.Millisecond))
		return c.snap, nil
	}
	c.snap = snap
	c.fetchedAt = time.Now()
	return snap, nil
}

// ─── gateway ─────────────────────────────────────────────────────────────────

type gateway struct {
	cfg   config
	topo  *topoCache
	hc    *http.Client // used for coordinator calls
}

func newGateway(cfg config) *gateway {
	hc := &http.Client{Timeout: 3 * time.Second}
	g := &gateway{cfg: cfg, hc: hc}
	g.topo = newTopoCache(cfg.cacheTTL, g.fetchTopology)
	return g
}

func (g *gateway) fetchTopology() (topology.Snapshot, error) {
	resp, err := g.hc.Get(g.cfg.coordinatorURL + "/api/topology")
	if err != nil {
		return topology.Snapshot{}, fmt.Errorf("coordinator unreachable: %w", err)
	}
	defer resp.Body.Close()
	var snap topology.Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return topology.Snapshot{}, fmt.Errorf("decode topology: %w", err)
	}
	return snap, nil
}

// ServeHTTP implements http.Handler. It is the hot path for every Quack request.
func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !g.authenticate(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	snap, err := g.topo.get()
	if err != nil {
		slog.Error("no topology available", "err", err)
		http.Error(w, "cluster unavailable", http.StatusServiceUnavailable)
		return
	}

	sql, restore := g.peekSQL(r)
	restore() // body is reconstructed before we proxy

	qt := sqlparse.Classify(sql)
	target, err := g.selectBackend(snap, qt)
	if err != nil {
		slog.Error("no backend available", "query_type", qt.String(), "err", err)
		http.Error(w, "no healthy backend: "+err.Error(), http.StatusServiceUnavailable)
		return
	}

	slog.Info("routing request",
		"method", r.Method,
		"path", r.URL.Path,
		"query_type", qt.String(),
		"target", target,
		"topology_version", snap.Version,
	)

	g.proxyTo(w, r, target)
}

// authenticate validates the Bearer token if one is configured.
func (g *gateway) authenticate(r *http.Request) bool {
	if g.cfg.token == "" {
		return true
	}
	auth := r.Header.Get("Authorization")
	return auth == "Bearer "+g.cfg.token
}

// selectBackend picks the target address based on query type and health.
func (g *gateway) selectBackend(snap topology.Snapshot, qt sqlparse.QueryType) (string, error) {
	if qt.IsWrite() {
		// Writes must always go to the primary.
		if !snap.Primary.Healthy {
			return "", fmt.Errorf("primary %s is unhealthy; rejecting write", snap.Primary.Addr)
		}
		return snap.Primary.Addr, nil
	}

	// Reads: routing strategy determines preference order.
	switch g.cfg.readBalance {
	case "standby-first":
		if snap.Standby.Healthy {
			return snap.Standby.Addr, nil
		}
		if snap.Primary.Healthy {
			return snap.Primary.Addr, nil
		}

	case "round-robin":
		candidates := healthyAddrs(snap)
		if len(candidates) == 0 {
			break
		}
		return candidates[rand.Intn(len(candidates))], nil

	default: // "primary-first"
		if snap.Primary.Healthy {
			return snap.Primary.Addr, nil
		}
		if snap.Standby.Healthy {
			return snap.Standby.Addr, nil
		}
	}

	return "", fmt.Errorf("no healthy nodes (primary=%v standby=%v)",
		snap.Primary.Healthy, snap.Standby.Healthy)
}

func healthyAddrs(snap topology.Snapshot) []string {
	var out []string
	if snap.Primary.Healthy {
		out = append(out, snap.Primary.Addr)
	}
	if snap.Standby.Healthy {
		out = append(out, snap.Standby.Addr)
	}
	return out
}

// peekSQL reads up to maxBodyPeek bytes from the request body to extract the
// SQL string, then reconstructs the body so the full payload can be forwarded.
//
// Quack uses an HTTP request body formatted as JSON {"sql":"..."} for queries.
// If the body is not JSON (e.g., binary bulk load), we fall back to raw text.
func (g *gateway) peekSQL(r *http.Request) (sql string, restore func()) {
	if r.Body == nil {
		return "", func() {}
	}

	buf, _ := io.ReadAll(io.LimitReader(r.Body, int64(g.cfg.maxBodyPeek)))
	r.Body.Close()

	restore = func() {
		r.Body = io.NopCloser(bytes.NewReader(buf))
		r.ContentLength = -1 // unknown after possible truncation
	}

	if len(buf) == 0 {
		return "", restore
	}

	// Try JSON envelope: {"sql":"..."} or {"query":"..."}
	var envelope struct {
		SQL   string `json:"sql"`
		Query string `json:"query"`
	}
	if err := json.Unmarshal(buf, &envelope); err == nil {
		if envelope.SQL != "" {
			return envelope.SQL, restore
		}
		if envelope.Query != "" {
			return envelope.Query, restore
		}
	}

	// Fallback: treat raw body as SQL text
	return strings.TrimSpace(string(buf)), restore
}

// proxyTo creates a single-use reverse proxy and forwards the request to addr.
func (g *gateway) proxyTo(w http.ResponseWriter, r *http.Request, addr string) {
	targetURL := &url.URL{Scheme: "http", Host: addr}
	proxy := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = targetURL.Scheme
			req.URL.Host = targetURL.Host
			req.Host = targetURL.Host
			// Preserve the original X-Forwarded-For chain.
			if prior := req.Header.Get("X-Forwarded-For"); prior != "" {
				req.Header.Set("X-Forwarded-For", prior+", "+r.RemoteAddr)
			} else {
				req.Header.Set("X-Forwarded-For", r.RemoteAddr)
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			// Attach target info so callers can debug routing.
			resp.Header.Set("X-Quack-Backend", addr)
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
			slog.Error("proxy backend error",
				"addr", addr,
				"err", err,
				"path", req.URL.Path)
			http.Error(w, "backend error: "+err.Error(), http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}

// ─── topology passthrough endpoint ───────────────────────────────────────────

// topologyHandler proxies the coordinator's /api/topology for clients that
// want to query routing state without hitting the coordinator directly.
func (g *gateway) topologyHandler(w http.ResponseWriter, r *http.Request) {
	snap, err := g.topo.get()
	if err != nil {
		http.Error(w, "topology unavailable: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snap)
}

// ─── main ─────────────────────────────────────────────────────────────────────

func main() {
	cfg := config{}
	flag.StringVar(&cfg.listen, "listen", ":9990", "Gateway listen address (host:port)")
	flag.StringVar(&cfg.coordinatorURL, "coordinator", "http://localhost:8080",
		"HA coordinator base URL")
	flag.StringVar(&cfg.token, "token", "",
		"Quack auth token; empty disables auth (development only)")
	flag.DurationVar(&cfg.cacheTTL, "cache-ttl", 2*time.Second,
		"How long to cache topology before re-fetching from coordinator")
	flag.IntVar(&cfg.maxBodyPeek, "max-body-peek", 8192,
		"Max bytes to buffer from request body for SQL classification")
	flag.StringVar(&cfg.readBalance, "read-balance", "primary-first",
		"Read routing strategy: primary-first | standby-first | round-robin")
	flag.DurationVar(&cfg.requestTimeout, "request-timeout", 60*time.Second,
		"Timeout applied to proxied requests")
	flag.Parse()

	g := newGateway(cfg)

	mux := http.NewServeMux()
	// Quack traffic: all paths forwarded to the appropriate backend.
	mux.Handle("/", g)
	// Management endpoints (not forwarded).
	mux.HandleFunc("GET /api/topology", g.topologyHandler)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status":"ok"}`))
	})

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	srv := &http.Server{
		Addr:         cfg.listen,
		Handler:      mux,
		ReadTimeout:  cfg.requestTimeout,
		WriteTimeout: cfg.requestTimeout + 5*time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		slog.Info("quack-gateway started",
			"addr", cfg.listen,
			"coordinator", cfg.coordinatorURL,
			"read_balance", cfg.readBalance,
		)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "err", err)
			cancel()
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down quack-gateway")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		slog.Error("graceful shutdown error", "err", err)
	}
}
