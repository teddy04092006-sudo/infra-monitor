// Package checker performs HTTP health checks and schedules them concurrently.
package checker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/example/infra-monitor/internal/models"
)

// One shared client. Keep-alives are off so every sample includes a fresh
// TCP + TLS handshake, which is what a real user would experience.
var client = &http.Client{
	Transport: &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DisableKeepAlives:   true,
		TLSHandshakeTimeout: 10 * time.Second,
	},
	// Do not follow redirects: a 301/302 is reported as-is so ExpectedStatus can match it.
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// Check runs a single probe. It never returns an error: failures are encoded in the CheckLog.
func Check(ctx context.Context, m models.Monitor) models.CheckLog {
	l := models.CheckLog{MonitorID: m.ID, SSLDaysRemaining: -1, CheckedAt: time.Now()}

	timeout := time.Duration(m.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	method := m.Method
	if method == "" {
		method = http.MethodGet
	}
	req, err := http.NewRequestWithContext(cctx, method, m.URL, nil)
	if err != nil {
		l.ErrorMessage = "invalid request: " + err.Error()
		return l
	}
	req.Header.Set("User-Agent", "infra-monitor/1.0")

	start := time.Now()
	resp, err := client.Do(req)
	l.ResponseTimeMs = time.Since(start).Milliseconds() // time until response headers

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			l.ErrorMessage = fmt.Sprintf("timeout after %d ms", m.TimeoutMs)
		} else {
			l.ErrorMessage = truncate(err.Error(), 200)
		}
		return l
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	l.StatusCode = resp.StatusCode
	if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
		l.SSLDaysRemaining = int(time.Until(resp.TLS.PeerCertificates[0].NotAfter).Hours() / 24)
	}
	expected := m.ExpectedStatus
	if expected == 0 {
		expected = http.StatusOK
	}
	if resp.StatusCode == expected {
		l.IsUp = true
	} else {
		l.ErrorMessage = fmt.Sprintf("expected status %d, got %d", expected, resp.StatusCode)
	}
	return l
}

func truncate(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}
