// Package api exposes the REST API, the WebSocket endpoint, the embedded
// dashboard and a few simulated "internal" services used by the demo data.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/example/infra-monitor/internal/checker"
	"github.com/example/infra-monitor/internal/models"
	"github.com/example/infra-monitor/internal/storage"
	"github.com/example/infra-monitor/web"
)

type Server struct {
	store  *storage.Store
	engine *checker.Engine
	hub    *Hub
	token  string // optional: protects POST/DELETE when non-empty
}

func NewServer(store *storage.Store, engine *checker.Engine, hub *Hub, adminToken string) *Server {
	return &Server{store: store, engine: engine, hub: hub, token: adminToken}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.index)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /api/monitors", s.listMonitors)
	mux.HandleFunc("POST /api/monitors", s.auth(s.createMonitor))
	mux.HandleFunc("DELETE /api/monitors/{id}", s.auth(s.deleteMonitor))
	mux.HandleFunc("GET /api/monitors/{id}/metrics", s.metrics)
	mux.HandleFunc("POST /api/monitors/{id}/ping", s.auth(s.ping))
	mux.HandleFunc("GET /api/incidents", s.incidents)
	mux.HandleFunc("GET /ws", s.hub.ServeWS)
	mux.HandleFunc("GET /demo/{kind}", s.demo)
	return mux
}

func (s *Server) index(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(web.IndexHTML)
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" {
			got := r.Header.Get("X-API-Key")
			if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
				got = strings.TrimPrefix(h, "Bearer ")
			}
			if subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write json: %v", err)
	}
}

func serverErr(w http.ResponseWriter, err error) {
	log.Printf("api error: %v", err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}

func parseID(r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	return id, err == nil && id > 0
}

// ---------- monitors ----------

func (s *Server) listMonitors(w http.ResponseWriter, r *http.Request) {
	ms, err := s.store.ListMonitors()
	if err != nil {
		serverErr(w, err)
		return
	}
	since := time.Now().Add(-24 * time.Hour)
	views := make([]models.MonitorView, 0, len(ms))
	for _, m := range ms {
		st, _ := s.store.Stats(m.ID, since)
		recent, _ := s.store.RecentLogs(m.ID, 30)
		if recent == nil {
			recent = []models.CheckLog{}
		}
		v := models.MonitorView{Monitor: m, Stats: st, Recent: recent}
		if n := len(recent); n > 0 {
			last := recent[n-1]
			v.Last = &last
		}
		views = append(views, v)
	}
	writeJSON(w, http.StatusOK, views)
}

type createReq struct {
	Name            string `json:"name"`
	URL             string `json:"url"`
	Method          string `json:"method"`
	IntervalSeconds int    `json:"intervalSeconds"`
	TimeoutMs       int    `json:"timeoutMs"`
	ExpectedStatus  int    `json:"expectedStatus"`
}

func (s *Server) createMonitor(w http.ResponseWriter, r *http.Request) {
	var in createReq
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	u, err := url.ParseRequestURI(strings.TrimSpace(in.URL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		http.Error(w, "url must be an absolute http(s) URL", http.StatusBadRequest)
		return
	}
	m := models.Monitor{
		Name: strings.TrimSpace(in.Name), URL: u.String(), Method: strings.ToUpper(strings.TrimSpace(in.Method)),
		IntervalSeconds: in.IntervalSeconds, TimeoutMs: in.TimeoutMs, ExpectedStatus: in.ExpectedStatus, IsActive: true,
	}
	if m.Name == "" {
		m.Name = u.Host
	}
	if len(m.Name) > 100 {
		m.Name = m.Name[:100]
	}
	switch m.Method {
	case "":
		m.Method = http.MethodGet
	case http.MethodGet, http.MethodPost, http.MethodHead:
	default:
		http.Error(w, "method must be GET, POST or HEAD", http.StatusBadRequest)
		return
	}
	if m.IntervalSeconds == 0 {
		m.IntervalSeconds = 10
	}
	if m.IntervalSeconds < 5 || m.IntervalSeconds > 86400 {
		http.Error(w, "intervalSeconds must be between 5 and 86400", http.StatusBadRequest)
		return
	}
	if m.TimeoutMs == 0 {
		m.TimeoutMs = 3000
	}
	if m.TimeoutMs < 100 || m.TimeoutMs > 30000 {
		http.Error(w, "timeoutMs must be between 100 and 30000", http.StatusBadRequest)
		return
	}
	if m.ExpectedStatus == 0 {
		m.ExpectedStatus = 200
	}
	if err := s.store.CreateMonitor(&m); err != nil {
		serverErr(w, err)
		return
	}
	s.engine.Schedule(m)
	s.hub.Broadcast(models.Event{Type: "monitors_changed"})
	writeJSON(w, http.StatusCreated, m)
}

func (s *Server) deleteMonitor(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(r)
	if !ok {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	s.engine.Unschedule(id)
	deleted, err := s.store.DeleteMonitor(id)
	if err != nil {
		serverErr(w, err)
		return
	}
	if !deleted {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	s.hub.Broadcast(models.Event{Type: "monitors_changed"})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) ping(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(r)
	if !ok {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	m, err := s.store.GetMonitor(id)
	if err != nil {
		serverErr(w, err)
		return
	}
	if m == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, s.engine.RunNow(*m))
}

// ---------- metrics ----------

type point struct {
	T          int64  `json:"t"`
	LatencyMs  *int64 `json:"latencyMs"` // null when every sample in the bucket failed
	IsUp       bool   `json:"isUp"`      // false if any sample in the bucket failed
	StatusCode int    `json:"statusCode"`
}

// downsample aggregates logs into at most `max` buckets (mean latency, "any failure" flag).
func downsample(logs []models.CheckLog, max int) []point {
	out := []point{}
	if len(logs) == 0 {
		return out
	}
	size := (len(logs) + max - 1) / max
	for i := 0; i < len(logs); i += size {
		end := min(i+size, len(logs))
		var sum int64
		var n int
		up := true
		last := logs[end-1]
		for _, l := range logs[i:end] {
			if l.IsUp {
				sum += l.ResponseTimeMs
				n++
			} else {
				up = false
			}
		}
		p := point{T: last.CheckedAt.UnixMilli(), IsUp: up, StatusCode: last.StatusCode}
		if n > 0 {
			avg := sum / int64(n)
			p.LatencyMs = &avg
		}
		out = append(out, p)
	}
	return out
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(r)
	if !ok {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	hours := clampInt(r.URL.Query().Get("hours"), 1, 1, 168)
	points := clampInt(r.URL.Query().Get("points"), 300, 10, 2000)
	since := time.Now().Add(-time.Duration(hours) * time.Hour)
	logs, err := s.store.LogsSince(id, since, 50000)
	if err != nil {
		serverErr(w, err)
		return
	}
	st, _ := s.store.Stats(id, since)
	writeJSON(w, http.StatusOK, map[string]any{
		"monitorId": id, "hours": hours, "stats": st, "points": downsample(logs, points),
	})
}

func clampInt(raw string, def, lo, hi int) int {
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return max(lo, min(hi, v))
}

func (s *Server) incidents(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.ListIncidents(clampInt(r.URL.Query().Get("limit"), 50, 1, 500))
	if err != nil {
		serverErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

// ---------- simulated internal services ----------

func (s *Server) demo(w http.ResponseWriter, r *http.Request) {
	sleep := func(d time.Duration) bool {
		select {
		case <-time.After(d):
			return true
		case <-r.Context().Done():
			return false
		}
	}
	switch r.PathValue("kind") {
	case "fast":
		if sleep(time.Duration(15+rand.Intn(60)) * time.Millisecond) {
			_, _ = w.Write([]byte("ok"))
		}
	case "slow":
		d := 250 + rand.Intn(600)
		if (time.Now().Unix()/60)%30 == 0 { // one slow minute every 30 minutes
			d = 1600 + rand.Intn(600)
		}
		if sleep(time.Duration(d) * time.Millisecond) {
			_, _ = w.Write([]byte("ok (slow)"))
		}
	case "flaky":
		if !sleep(time.Duration(20+rand.Intn(80)) * time.Millisecond) {
			return
		}
		if rand.Float64() < 0.10 {
			http.Error(w, "flaky failure", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte("ok"))
	case "down":
		sleep(30 * time.Millisecond)
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	default:
		http.NotFound(w, r)
	}
}
