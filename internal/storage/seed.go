package storage

import (
	"math"
	"math/rand"
	"time"

	"github.com/example/infra-monitor/internal/models"
)

type seedProfile struct {
	m        models.Monitor
	base     float64       // base latency (ms)
	jitter   float64       // random extra latency (ms)
	failRate float64       // random failure probability in history
	outage   time.Duration // continuous outage ending "now" (0 = none)
	ssl      int           // SSL days remaining, -1 for plain HTTP
}

func mon(name, url string, interval, expected int) models.Monitor {
	return models.Monitor{Name: name, URL: url, Method: "GET", IntervalSeconds: interval,
		TimeoutMs: 3000, ExpectedStatus: expected, IsActive: true}
}

// SeedDemo loads sample monitors plus 24h of history on first run.
// baseURL is where this very server listens (used by the /demo/* endpoints).
func (s *Store) SeedDemo(baseURL string) error {
	n, err := s.CountMonitors()
	if err != nil || n > 0 {
		return err
	}
	profiles := []seedProfile{
		{m: mon("GitHub API", "https://api.github.com/rate_limit", 30, 200), base: 150, jitter: 90, failRate: 0.002, ssl: 62},
		{m: mon("Google", "https://www.google.com/generate_204", 30, 204), base: 70, jitter: 50, failRate: 0.001, ssl: 55},
		{m: mon("Cloudflare", "https://www.cloudflare.com/cdn-cgi/trace", 30, 200), base: 60, jitter: 40, failRate: 0.001, ssl: 88},
		{m: mon("Auth Service", baseURL+"/demo/fast", 10, 200), base: 35, jitter: 45, failRate: 0.001, ssl: -1},
		{m: mon("Payment Gateway API", baseURL+"/demo/slow", 10, 200), base: 320, jitter: 450, failRate: 0.003, ssl: -1},
		{m: mon("Search Service", baseURL+"/demo/flaky", 10, 200), base: 60, jitter: 60, failRate: 0.08, ssl: -1},
		{m: mon("Legacy Billing", baseURL+"/demo/down", 10, 200), base: 50, jitter: 40, outage: 40 * time.Minute, ssl: -1},
		{m: mon("Notification Service", baseURL+"/demo/fast", 10, 200), base: 40, jitter: 50, failRate: 0.001, ssl: -1},
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	now := time.Now()
	ids := make([]int64, len(profiles))
	for i := range profiles {
		p := &profiles[i]
		res, err := tx.Exec(`INSERT INTO Monitors(name,url,method,intervalSeconds,timeoutMs,expectedStatus,isActive,createdAt)
			VALUES(?,?,?,?,?,?,1,?)`, p.m.Name, p.m.URL, p.m.Method, p.m.IntervalSeconds, p.m.TimeoutMs, p.m.ExpectedStatus,
			now.Add(-24*time.Hour).UnixMilli())
		if err != nil {
			return err
		}
		if ids[i], err = res.LastInsertId(); err != nil {
			return err
		}

		stmt, err := tx.Prepare(`INSERT INTO CheckLogs(monitorId,statusCode,responseTimeMs,isUp,sslDaysRemaining,errorMessage,checkedAt)
			VALUES(?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		for ts := now.Add(-24 * time.Hour); ts.Before(now); ts = ts.Add(5 * time.Minute) {
			failing := (p.outage > 0 && now.Sub(ts) < p.outage) || rand.Float64() < p.failRate
			if failing {
				code, msg, lat := 503, "expected status 200, got 503", int64(20+rand.Intn(60))
				if rand.Intn(2) == 0 && p.outage == 0 {
					code, msg, lat = 0, "timeout after 3000 ms", 3000
				}
				if _, err := stmt.Exec(ids[i], code, lat, 0, p.ssl, msg, ts.UnixMilli()); err != nil {
					stmt.Close()
					return err
				}
				continue
			}
			hour := float64(ts.Hour()) + float64(ts.Minute())/60
			lat := p.base + rand.Float64()*p.jitter + 0.15*p.base*math.Sin(2*math.Pi*hour/24)
			if rand.Float64() < 0.015 {
				lat *= 2.5 // occasional spike
			}
			if _, err := stmt.Exec(ids[i], p.m.ExpectedStatus, int64(lat), 1, p.ssl, "", ts.UnixMilli()); err != nil {
				stmt.Close()
				return err
			}
		}
		stmt.Close()
	}

	// Sample incident history. The Legacy Billing one is still open (matches the live /demo/down).
	type inc struct {
		idx      int
		kind     string
		sev      string
		msg      string
		ago      time.Duration
		resolved time.Duration // 0 = still open
	}
	incs := []inc{
		{6, models.KindDown, models.SeverityCritical, "Legacy Billing is DOWN: expected status 200, got 503", 38 * time.Minute, 0},
		{5, models.KindDown, models.SeverityCritical, "Search Service is DOWN: expected status 200, got 503", 3 * time.Hour, 175 * time.Minute},
		{4, models.KindSlow, models.SeverityWarning, "Payment Gateway API latency 1850 ms exceeds 24h P95 (910 ms)", 6 * time.Hour, 5*time.Hour + 52*time.Minute},
	}
	for _, in := range incs {
		trig := now.Add(-in.ago).UnixMilli()
		if in.resolved == 0 {
			_, err = tx.Exec(`INSERT INTO IncidentAlerts(monitorId,kind,severity,message,isResolved,triggeredAt) VALUES(?,?,?,?,0,?)`,
				ids[in.idx], in.kind, in.sev, in.msg, trig)
		} else {
			_, err = tx.Exec(`INSERT INTO IncidentAlerts(monitorId,kind,severity,message,isResolved,triggeredAt,resolvedAt) VALUES(?,?,?,?,1,?,?)`,
				ids[in.idx], in.kind, in.sev, in.msg, trig, now.Add(-in.resolved).UnixMilli())
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}
