// query-router is the OLAP-lane entry point. It sits in front of a fleet of
// read-only DuckDB Quack instances (readers), routes queries using partition
// pruning, and optionally fans out to multiple readers when no pruning is
// possible.
//
// Fan-out strategy:
//   - If the query's WHERE clause contains the partition column and a value
//     that maps to a known shard range  →  route to that shard only.
//   - If the query cannot be pruned but a catalog node is configured  →  the
//     catalog DuckDB rewrites the query as a UNION ALL across all readers via
//     remote.query(); it handles merging natively.
//   - If no catalog node is configured  →  pick a random healthy reader
//     (safe for idempotent reads; incorrect for aggregations across all data).
//
// API:
//   GET /api/shards     → shard registry with health status
//   POST /api/shards    → register a new shard at runtime
//   DELETE /api/shards  → deregister a shard
//   GET /health         → liveness probe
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
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/duckquack/ha/internal/sqlparse"
)

// ─── shard registry ───────────────────────────────────────────────────────────

// Shard represents one DuckDB reader, optionally covering a partition range.
// Range boundaries are compared lexicographically, so ISO-8601 date strings
// (2024-01-01) and zero-padded integers work correctly out of the box.
type Shard struct {
	ID             string `json:"id"`
	Addr           string `json:"addr"`
	PartitionStart string `json:"partition_start,omitempty"` // inclusive, empty = unbounded
	PartitionEnd   string `json:"partition_end,omitempty"`   // inclusive, empty = unbounded
	Healthy        bool   `json:"healthy"`
	Tags           []string `json:"tags,omitempty"` // optional labels (region, zone …)
}

// contains reports whether val falls within the shard's partition range.
func (s Shard) contains(val string) bool {
	if s.PartitionStart == "" && s.PartitionEnd == "" {
		return true // unpartitioned shard matches everything
	}
	if s.PartitionStart != "" && val < s.PartitionStart {
		return false
	}
	if s.PartitionEnd != "" && val > s.PartitionEnd {
		return false
	}
	return true
}

// Registry is a thread-safe collection of shards with health tracking.
type Registry struct {
	mu             sync.RWMutex
	shards         map[string]*Shard // keyed by ID
	partitionCol   string
	healthInterval time.Duration
	hc             *http.Client
	healthPath     string
}

// NewRegistry creates a registry from a slice of initial addresses.
// Each address gets a shard ID equal to its addr (usable as a default).
func NewRegistry(addrs []string, partitionCol string) *Registry {
	r := &Registry{
		shards:         make(map[string]*Shard, len(addrs)),
		partitionCol:   partitionCol,
		healthInterval: 5 * time.Second,
		hc:             &http.Client{Timeout: 2 * time.Second},
		healthPath:     "/health",
	}
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		r.shards[a] = &Shard{ID: a, Addr: a, Healthy: true}
	}
	return r
}

// Register adds or replaces a shard in the registry.
func (r *Registry) Register(s Shard) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.shards[s.ID] = &s
}

// Deregister removes a shard by ID.
func (r *Registry) Deregister(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.shards[id]
	delete(r.shards, id)
	return ok
}

// SetHealthy updates the health flag for the shard at addr.
func (r *Registry) SetHealthy(addr string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.shards {
		if s.Addr == addr {
			s.Healthy = ok
			return
		}
	}
}

// Snapshot returns an ordered copy of all shards.
func (r *Registry) Snapshot() []Shard {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Shard, 0, len(r.shards))
	for _, s := range r.shards {
		out = append(out, *s)
	}
	return out
}

// Route returns the set of shards that should serve this SQL query.
// The returned slice is never nil but may be empty if no healthy shard exists.
func (r *Registry) Route(sql string) []Shard {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var healthy []Shard
	for _, s := range r.shards {
		if s.Healthy {
			healthy = append(healthy, *s)
		}
	}
	if len(healthy) == 0 {
		return nil
	}

	// No partition column configured → single random shard (no fan-out needed)
	if r.partitionCol == "" {
		return []Shard{healthy[rand.Intn(len(healthy))]}
	}

	hints := sqlparse.ExtractPartitionHints(sql, r.partitionCol)
	if len(hints) == 0 {
		// No partition filter in WHERE → must fan out to all healthy shards.
		return healthy
	}

	// Match hints against shard ranges. A shard is included if any hint value
	// falls within its range (OR semantics across hints).
	seen := make(map[string]struct{})
	var matched []Shard
	for _, s := range healthy {
		for _, h := range hints {
			if s.contains(h.Value) {
				if _, dup := seen[s.ID]; !dup {
					matched = append(matched, s)
					seen[s.ID] = struct{}{}
				}
				break
			}
		}
	}
	if len(matched) > 0 {
		return matched
	}
	// Hints present but no range match (e.g., future partition) → fan out all.
	return healthy
}

// ─── router ───────────────────────────────────────────────────────────────────

type routerConfig struct {
	listen      string
	readers     string
	partCol     string
	token       string
	catalogAddr string
	maxPeek     int
}

type router struct {
	cfg routerConfig
	reg *Registry
}

func (rt *router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if rt.cfg.token != "" && r.Header.Get("Authorization") != "Bearer "+rt.cfg.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	sql, restore := rt.peekSQL(r)
	restore()

	qt := sqlparse.Classify(sql)
	if qt.IsWrite() {
		http.Error(w, "query-router is read-only; direct writes to the OLTP gateway",
			http.StatusForbidden)
		return
	}

	targets := rt.reg.Route(sql)
	if len(targets) == 0 {
		http.Error(w, "no healthy reader available", http.StatusServiceUnavailable)
		return
	}

	if len(targets) == 1 {
		slog.Info("single-shard route", "shard", targets[0].ID, "addr", targets[0].Addr)
		rt.proxyTo(w, r, targets[0].Addr)
		return
	}

	// Multi-shard fan-out
	if rt.cfg.catalogAddr != "" {
		slog.Info("fan-out via catalog", "catalog", rt.cfg.catalogAddr, "shards", len(targets))
		rt.fanOutViaCatalog(w, r, sql, targets)
		return
	}

	// No catalog: pick a random shard and warn. Aggregations may be wrong.
	t := targets[rand.Intn(len(targets))]
	slog.Warn("fan-out required but no catalog configured; picking random shard",
		"shard", t.ID, "total_shards", len(targets))
	rt.proxyTo(w, r, t.Addr)
}

// fanOutViaCatalog rewrites the query as a UNION ALL across all target shards
// using DuckDB's remote.query() function and sends it to the catalog node.
// The catalog must have each reader ATTACHed as a named alias matching shard ID.
//
// Example rewrite for sql="SELECT sum(revenue) FROM sales WHERE region='EU'":
//
//	SELECT * FROM (
//	  SELECT * FROM shard0.query('SELECT sum(revenue) FROM sales WHERE region=''EU''')
//	  UNION ALL
//	  SELECT * FROM shard1.query('SELECT sum(revenue) FROM sales WHERE region=''EU''')
//	)
func (rt *router) fanOutViaCatalog(w http.ResponseWriter, r *http.Request, sql string, shards []Shard) {
	parts := make([]string, 0, len(shards))
	for _, s := range shards {
		parts = append(parts, fmt.Sprintf("SELECT * FROM %s.query(%s)",
			pgIdentQuote(s.ID), sqlLitQuote(sql)))
	}
	rewritten := "SELECT * FROM (\n  " + strings.Join(parts, "\n  UNION ALL\n  ") + "\n)"

	body, _ := json.Marshal(map[string]string{"sql": rewritten})
	targetURL := "http://" + rt.cfg.catalogAddr + r.URL.RequestURI()

	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		slog.Error("fan-out request build error", "err", err)
		http.Error(w, "fan-out error", http.StatusInternalServerError)
		return
	}
	req.Header = r.Header.Clone()
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		slog.Error("catalog fan-out error", "catalog", rt.cfg.catalogAddr, "err", err)
		http.Error(w, "catalog error: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Quack-Fan-Out", fmt.Sprintf("%d shards", len(shards)))
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		slog.Error("fan-out response copy error", "err", err)
	}
}

func (rt *router) proxyTo(w http.ResponseWriter, r *http.Request, addr string) {
	targetURL := &url.URL{Scheme: "http", Host: addr}
	proxy := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = targetURL.Scheme
			req.URL.Host = targetURL.Host
			req.Host = targetURL.Host
		},
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Set("X-Quack-Shard", addr)
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
			slog.Error("reader proxy error", "addr", addr, "err", err)
			http.Error(w, "reader error: "+err.Error(), http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}

func (rt *router) peekSQL(r *http.Request) (string, func()) {
	if r.Body == nil {
		return "", func() {}
	}
	buf, _ := io.ReadAll(io.LimitReader(r.Body, int64(rt.cfg.maxPeek)))
	r.Body.Close()
	restore := func() {
		r.Body = io.NopCloser(bytes.NewReader(buf))
		r.ContentLength = -1
	}
	if len(buf) == 0 {
		return "", restore
	}
	var env struct {
		SQL   string `json:"sql"`
		Query string `json:"query"`
	}
	if err := json.Unmarshal(buf, &env); err == nil {
		if env.SQL != "" {
			return env.SQL, restore
		}
		return env.Query, restore
	}
	return strings.TrimSpace(string(buf)), restore
}

// ─── management API ───────────────────────────────────────────────────────────

func (rt *router) registerManagementRoutes(mux *http.ServeMux) {
	// GET /api/shards — list all registered shards with health
	mux.HandleFunc("GET /api/shards", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(rt.reg.Snapshot())
	})

	// POST /api/shards — register a new shard at runtime
	mux.HandleFunc("POST /api/shards", func(w http.ResponseWriter, r *http.Request) {
		var s Shard
		if err := json.NewDecoder(r.Body).Decode(&s); err != nil {
			http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		if s.ID == "" {
			s.ID = s.Addr
		}
		if s.Addr == "" {
			http.Error(w, "addr is required", http.StatusBadRequest)
			return
		}
		s.Healthy = true
		rt.reg.Register(s)
		slog.Info("shard registered", "id", s.ID, "addr", s.Addr)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(s)
	})

	// DELETE /api/shards/{id} — deregister a shard
	mux.HandleFunc("DELETE /api/shards/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !rt.reg.Deregister(id) {
			http.Error(w, "shard not found", http.StatusNotFound)
			return
		}
		slog.Info("shard deregistered", "id", id)
		w.WriteHeader(http.StatusNoContent)
	})

	// GET /health — liveness probe
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		shards := rt.reg.Snapshot()
		healthy := 0
		for _, s := range shards {
			if s.Healthy {
				healthy++
			}
		}
		status := "ok"
		code := http.StatusOK
		if healthy == 0 {
			status = "degraded"
			code = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		fmt.Fprintf(w, `{"status":%q,"healthy_shards":%d,"total_shards":%d}`,
			status, healthy, len(shards))
	})
}

// ─── health check loop ────────────────────────────────────────────────────────

func runHealthChecks(ctx context.Context, reg *Registry) {
	ticker := time.NewTicker(reg.healthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, s := range reg.Snapshot() {
				ok := pingReader(reg.hc, s.Addr, reg.healthPath)
				reg.SetHealthy(s.Addr, ok)
				if !ok {
					slog.Warn("reader unhealthy", "id", s.ID, "addr", s.Addr)
				}
			}
		}
	}
}

func pingReader(hc *http.Client, addr, path string) bool {
	resp, err := hc.Get("http://" + addr + path)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode < 500
}

// ─── SQL quoting helpers ─────────────────────────────────────────────────────

// sqlLitQuote wraps s in single quotes, doubling any internal single quotes.
func sqlLitQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// pgIdentQuote wraps s in double quotes for use as a SQL identifier.
func pgIdentQuote(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// ─── main ─────────────────────────────────────────────────────────────────────

func main() {
	cfg := routerConfig{}
	flag.StringVar(&cfg.listen, "listen", ":9991", "Query router listen address (host:port)")
	flag.StringVar(&cfg.readers, "readers", "localhost:9992,localhost:9993",
		"Comma-separated list of DuckDB reader addresses")
	flag.StringVar(&cfg.partCol, "partition-col", "",
		"Partition column name for shard routing (empty = no partition pruning)")
	flag.StringVar(&cfg.token, "token", "", "Auth token; empty disables auth")
	flag.StringVar(&cfg.catalogAddr, "catalog", "",
		"DuckDB catalog node address for fan-out (host:port); empty = random-shard fallback")
	flag.IntVar(&cfg.maxPeek, "max-peek", 8192, "Max bytes to buffer for SQL peeking")
	flag.Parse()

	addrs := strings.Split(cfg.readers, ",")
	reg := NewRegistry(addrs, cfg.partCol)

	rt := &router{cfg: cfg, reg: reg}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	go runHealthChecks(ctx, reg)

	mux := http.NewServeMux()
	rt.registerManagementRoutes(mux)
	// Quack traffic: all other paths forwarded to reader shards.
	mux.Handle("/", rt)

	srv := &http.Server{
		Addr:         cfg.listen,
		Handler:      mux,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		shards := reg.Snapshot()
		slog.Info("query-router started",
			"addr", cfg.listen,
			"shards", len(shards),
			"partition_col", cfg.partCol,
			"catalog", cfg.catalogAddr,
		)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "err", err)
			cancel()
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down query-router")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		slog.Error("graceful shutdown error", "err", err)
	}
	_ = os.Stderr // suppress unused import warning
}
