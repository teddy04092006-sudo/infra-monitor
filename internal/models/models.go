// Package models holds the shared domain types.
package models

import "time"

const (
	SeverityWarning  = "WARNING"
	SeverityCritical = "CRITICAL"

	KindDown = "DOWN" // service unreachable / wrong status
	KindSlow = "SLOW" // latency above the 24h P95 baseline
	KindSSL  = "SSL"  // TLS certificate close to expiry
)

type Monitor struct {
	ID              int64     `json:"id"`
	Name            string    `json:"name"`
	URL             string    `json:"url"`
	Method          string    `json:"method"`
	IntervalSeconds int       `json:"intervalSeconds"`
	TimeoutMs       int       `json:"timeoutMs"`
	ExpectedStatus  int       `json:"expectedStatus"`
	IsActive        bool      `json:"isActive"`
	CreatedAt       time.Time `json:"createdAt"`
}

// CheckLog is one time-series sample. SSLDaysRemaining is -1 when not applicable.
type CheckLog struct {
	ID               int64     `json:"id"`
	MonitorID        int64     `json:"monitorId"`
	StatusCode       int       `json:"statusCode"`
	ResponseTimeMs   int64     `json:"responseTimeMs"`
	IsUp             bool      `json:"isUp"`
	SSLDaysRemaining int       `json:"sslDaysRemaining"`
	ErrorMessage     string    `json:"errorMessage"`
	CheckedAt        time.Time `json:"checkedAt"`
}

type IncidentAlert struct {
	ID          int64      `json:"id"`
	MonitorID   int64      `json:"monitorId"`
	MonitorName string     `json:"monitorName"`
	Kind        string     `json:"kind"`
	Severity    string     `json:"severity"`
	Message     string     `json:"message"`
	IsResolved  bool       `json:"isResolved"`
	TriggeredAt time.Time  `json:"triggeredAt"`
	ResolvedAt  *time.Time `json:"resolvedAt"`
}

type Stats struct {
	UptimePct    float64 `json:"uptimePct"`
	AvgLatencyMs float64 `json:"avgLatencyMs"`
	P95LatencyMs float64 `json:"p95LatencyMs"`
	TotalChecks  int     `json:"totalChecks"`
}

// MonitorView is what the dashboard consumes (Monitor fields are flattened in JSON).
type MonitorView struct {
	Monitor
	Stats  Stats      `json:"stats"`
	Last   *CheckLog  `json:"last"`
	Recent []CheckLog `json:"recent"`
}

// Event is pushed to browsers over WebSocket.
type Event struct {
	Type      string         `json:"type"` // check | incident | monitors_changed
	MonitorID int64          `json:"monitorId,omitempty"`
	Check     *CheckLog      `json:"check,omitempty"`
	Stats     *Stats         `json:"stats,omitempty"`
	Incident  *IncidentAlert `json:"incident,omitempty"`
}
