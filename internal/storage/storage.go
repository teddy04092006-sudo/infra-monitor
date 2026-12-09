// Package storage is the SQLite (pure Go, no CGO) persistence layer.
package storage

import (
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	_ "modernc.org/sqlite"

	"github.com/example/infra-monitor/internal/models"
)

type Store struct{ db *sql.DB }

// Open opens (and migrates) the database. A single connection serialises
// writes, which is the safest model for SQLite; WAL keeps reads cheap.
func Open(path string) (*Store, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS Monitors (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			url TEXT NOT NULL,
			method TEXT NOT NULL DEFAULT 'GET',
			intervalSeconds INTEGER NOT NULL DEFAULT 10,
			timeoutMs INTEGER NOT NULL DEFAULT 3000,
			expectedStatus INTEGER NOT NULL DEFAULT 200,
			isActive INTEGER NOT NULL DEFAULT 1,
			createdAt INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS CheckLogs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			monitorId INTEGER NOT NULL REFERENCES Monitors(id) ON DELETE CASCADE,
			statusCode INTEGER NOT NULL DEFAULT 0,
			responseTimeMs INTEGER NOT NULL DEFAULT 0,
			isUp INTEGER NOT NULL,
			sslDaysRemaining INTEGER NOT NULL DEFAULT -1,
			errorMessage TEXT NOT NULL DEFAULT '',
			checkedAt INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_checklogs_monitor_time ON CheckLogs(monitorId, checkedAt)`,
		`CREATE TABLE IF NOT EXISTS IncidentAlerts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			monitorId INTEGER NOT NULL REFERENCES Monitors(id) ON DELETE CASCADE,
			kind TEXT NOT NULL,
			severity TEXT NOT NULL,
			message TEXT NOT NULL,
			isResolved INTEGER NOT NULL DEFAULT 0,
			triggeredAt INTEGER NOT NULL,
			resolvedAt INTEGER
		)`,
		`CREATE INDEX IF NOT EXISTS idx_incidents_monitor ON IncidentAlerts(monitorId, kind, isResolved)`,
	}
	for _, q := range stmts {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}
	return nil
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

type scanner interface{ Scan(dest ...any) error }

// ---------- Monitors ----------

const monitorCols = `id, name, url, method, intervalSeconds, timeoutMs, expectedStatus, isActive, createdAt`

func scanMonitor(sc scanner) (models.Monitor, error) {
	var m models.Monitor
	var active int
	var created int64
	err := sc.Scan(&m.ID, &m.Name, &m.URL, &m.Method, &m.IntervalSeconds, &m.TimeoutMs, &m.ExpectedStatus, &active, &created)
	m.IsActive = active == 1
	m.CreatedAt = time.UnixMilli(created)
	return m, err
}

func (s *Store) CreateMonitor(m *models.Monitor) error {
	m.CreatedAt = time.Now()
	res, err := s.db.Exec(`INSERT INTO Monitors(name,url,method,intervalSeconds,timeoutMs,expectedStatus,isActive,createdAt)
		VALUES(?,?,?,?,?,?,?,?)`,
		m.Name, m.URL, m.Method, m.IntervalSeconds, m.TimeoutMs, m.ExpectedStatus, b2i(m.IsActive), m.CreatedAt.UnixMilli())
	if err != nil {
		return err
	}
	m.ID, err = res.LastInsertId()
	return err
}

func (s *Store) ListMonitors() ([]models.Monitor, error) {
	rows, err := s.db.Query(`SELECT ` + monitorCols + ` FROM Monitors ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.Monitor{}
	for rows.Next() {
		m, err := scanMonitor(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// GetMonitor returns (nil, nil) when the monitor does not exist.
func (s *Store) GetMonitor(id int64) (*models.Monitor, error) {
	m, err := scanMonitor(s.db.QueryRow(`SELECT `+monitorCols+` FROM Monitors WHERE id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

func (s *Store) DeleteMonitor(id int64) (bool, error) {
	res, err := s.db.Exec(`DELETE FROM Monitors WHERE id=?`, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) CountMonitors() (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM Monitors`).Scan(&n)
	return n, err
}

// ---------- CheckLogs (time series) ----------

const logCols = `id, monitorId, statusCode, responseTimeMs, isUp, sslDaysRemaining, errorMessage, checkedAt`

func scanLog(sc scanner) (models.CheckLog, error) {
	var l models.CheckLog
	var up int
	var at int64
	err := sc.Scan(&l.ID, &l.MonitorID, &l.StatusCode, &l.ResponseTimeMs, &up, &l.SSLDaysRemaining, &l.ErrorMessage, &at)
	l.IsUp = up == 1
	l.CheckedAt = time.UnixMilli(at)
	return l, err
}

func (s *Store) InsertLog(l *models.CheckLog) error {
	res, err := s.db.Exec(`INSERT INTO CheckLogs(monitorId,statusCode,responseTimeMs,isUp,sslDaysRemaining,errorMessage,checkedAt)
		VALUES(?,?,?,?,?,?,?)`,
		l.MonitorID, l.StatusCode, l.ResponseTimeMs, b2i(l.IsUp), l.SSLDaysRemaining, l.ErrorMessage, l.CheckedAt.UnixMilli())
	if err != nil {
		return err
	}
	l.ID, err = res.LastInsertId()
	return err
}

// RecentLogs returns the newest `limit` logs in chronological order.
func (s *Store) RecentLogs(monitorID int64, limit int) ([]models.CheckLog, error) {
	rows, err := s.db.Query(`SELECT `+logCols+` FROM CheckLogs WHERE monitorId=? ORDER BY checkedAt DESC, id DESC LIMIT ?`, monitorID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.CheckLog{}
	for rows.Next() {
		l, err := scanLog(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

func (s *Store) LogsSince(monitorID int64, since time.Time, limit int) ([]models.CheckLog, error) {
	rows, err := s.db.Query(`SELECT `+logCols+` FROM CheckLogs WHERE monitorId=? AND checkedAt>=? ORDER BY checkedAt ASC, id ASC LIMIT ?`,
		monitorID, since.UnixMilli(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.CheckLog{}
	for rows.Next() {
		l, err := scanLog(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// Stats computes uptime %, average and P95 latency (nearest-rank) since `since`.
// Latency percentiles only consider successful checks.
func (s *Store) Stats(monitorID int64, since time.Time) (models.Stats, error) {
	rows, err := s.db.Query(`SELECT isUp, responseTimeMs FROM CheckLogs WHERE monitorId=? AND checkedAt>=?`, monitorID, since.UnixMilli())
	if err != nil {
		return models.Stats{}, err
	}
	defer rows.Close()
	var total, up int
	var lat []float64
	for rows.Next() {
		var u int
		var ms int64
		if err := rows.Scan(&u, &ms); err != nil {
			return models.Stats{}, err
		}
		total++
		if u == 1 {
			up++
			lat = append(lat, float64(ms))
		}
	}
	if err := rows.Err(); err != nil {
		return models.Stats{}, err
	}
	st := models.Stats{TotalChecks: total}
	if total > 0 {
		st.UptimePct = float64(up) * 100 / float64(total)
	}
	if n := len(lat); n > 0 {
		sort.Float64s(lat)
		var sum float64
		for _, v := range lat {
			sum += v
		}
		st.AvgLatencyMs = sum / float64(n)
		idx := int(math.Ceil(0.95*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		st.P95LatencyMs = lat[idx]
	}
	return st, nil
}

// PurgeBefore applies the retention policy.
func (s *Store) PurgeBefore(t time.Time) (int64, error) {
	res, err := s.db.Exec(`DELETE FROM CheckLogs WHERE checkedAt < ?`, t.UnixMilli())
	if err != nil {
		return 0, err
	}
	if _, err := s.db.Exec(`DELETE FROM IncidentAlerts WHERE isResolved=1 AND resolvedAt < ?`, t.UnixMilli()); err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ---------- IncidentAlerts ----------

const incidentSelect = `SELECT a.id, a.monitorId, COALESCE(m.name,''), a.kind, a.severity, a.message, a.isResolved, a.triggeredAt, a.resolvedAt
	FROM IncidentAlerts a LEFT JOIN Monitors m ON m.id = a.monitorId`

func scanIncident(sc scanner) (models.IncidentAlert, error) {
	var i models.IncidentAlert
	var resolved int
	var trig int64
	var rsv sql.NullInt64
	err := sc.Scan(&i.ID, &i.MonitorID, &i.MonitorName, &i.Kind, &i.Severity, &i.Message, &resolved, &trig, &rsv)
	i.IsResolved = resolved == 1
	i.TriggeredAt = time.UnixMilli(trig)
	if rsv.Valid {
		t := time.UnixMilli(rsv.Int64)
		i.ResolvedAt = &t
	}
	return i, err
}

func (s *Store) CreateIncident(i *models.IncidentAlert) error {
	res, err := s.db.Exec(`INSERT INTO IncidentAlerts(monitorId,kind,severity,message,isResolved,triggeredAt) VALUES(?,?,?,?,0,?)`,
		i.MonitorID, i.Kind, i.Severity, i.Message, i.TriggeredAt.UnixMilli())
	if err != nil {
		return err
	}
	i.ID, err = res.LastInsertId()
	return err
}

// OpenIncident returns the unresolved incident of that kind, or (nil, nil).
func (s *Store) OpenIncident(monitorID int64, kind string) (*models.IncidentAlert, error) {
	i, err := scanIncident(s.db.QueryRow(incidentSelect+` WHERE a.monitorId=? AND a.kind=? AND a.isResolved=0 ORDER BY a.id DESC LIMIT 1`, monitorID, kind))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &i, nil
}

func (s *Store) ResolveIncident(id int64, at time.Time) error {
	_, err := s.db.Exec(`UPDATE IncidentAlerts SET isResolved=1, resolvedAt=? WHERE id=?`, at.UnixMilli(), id)
	return err
}

// ListIncidents returns open incidents first, then newest first.
func (s *Store) ListIncidents(limit int) ([]models.IncidentAlert, error) {
	rows, err := s.db.Query(incidentSelect+` ORDER BY a.isResolved ASC, a.triggeredAt DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.IncidentAlert{}
	for rows.Next() {
		i, err := scanIncident(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, rows.Err()
}
