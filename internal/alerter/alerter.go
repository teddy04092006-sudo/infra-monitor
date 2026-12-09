// Package alerter turns raw check results into incidents (with anti-flapping)
// and pushes notifications to Telegram / Discord / the console.
package alerter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/example/infra-monitor/internal/models"
	"github.com/example/infra-monitor/internal/storage"
)

type Config struct {
	TelegramToken       string
	TelegramChatID      string
	DiscordWebhook      string
	ConsecutiveFailures int // failures in a row before a CRITICAL incident (default 2)
	SlowConsecutive     int // slow samples in a row before a WARNING (default 2)
	SSLWarnDays         int // alert when the certificate expires in fewer days (default 15)
	MinSamples          int // minimum 24h samples before P95 alerts are trusted
}

func ConfigFromEnv() Config {
	return Config{
		TelegramToken:       os.Getenv("TELEGRAM_BOT_TOKEN"),
		TelegramChatID:      os.Getenv("TELEGRAM_CHAT_ID"),
		DiscordWebhook:      os.Getenv("DISCORD_WEBHOOK_URL"),
		ConsecutiveFailures: envInt("ALERT_CONSECUTIVE_FAILURES", 2),
		SlowConsecutive:     envInt("ALERT_SLOW_CONSECUTIVE", 2),
		SSLWarnDays:         envInt("ALERT_SSL_WARN_DAYS", 15),
		MinSamples:          20,
	}
}

func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil && v > 0 {
		return v
	}
	return d
}

type cachedStats struct {
	st models.Stats
	at time.Time
}

type Alerter struct {
	store  *storage.Store
	cfg    Config
	client *http.Client

	mu         sync.Mutex
	failStreak map[int64]int
	slowStreak map[int64]int
	cache      map[int64]cachedStats
}

func New(store *storage.Store, cfg Config) *Alerter {
	return &Alerter{
		store: store, cfg: cfg,
		client:     &http.Client{Timeout: 5 * time.Second},
		failStreak: map[int64]int{}, slowStreak: map[int64]int{}, cache: map[int64]cachedStats{},
	}
}

// Forget drops in-memory state of a deleted monitor.
func (a *Alerter) Forget(id int64) {
	a.mu.Lock()
	delete(a.failStreak, id)
	delete(a.slowStreak, id)
	delete(a.cache, id)
	a.mu.Unlock()
}

// Evaluate inspects one fresh sample and returns the incident events it caused.
func (a *Alerter) Evaluate(m models.Monitor, l models.CheckLog) []models.Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	var evs []models.Event
	add := func(e *models.Event) {
		if e != nil {
			evs = append(evs, *e)
		}
	}

	if !l.IsUp {
		// Anti-flapping: a single failure is ignored, N in a row opens an incident.
		a.failStreak[m.ID]++
		a.slowStreak[m.ID] = 0
		if a.failStreak[m.ID] >= a.cfg.ConsecutiveFailures {
			add(a.open(m, models.KindDown, models.SeverityCritical,
				fmt.Sprintf("%s is DOWN: %s", m.Name, reason(l))))
		}
	} else {
		a.failStreak[m.ID] = 0
		add(a.resolve(m, models.KindDown,
			fmt.Sprintf("%s recovered (HTTP %d, %d ms)", m.Name, l.StatusCode, l.ResponseTimeMs)))
		evs = append(evs, a.checkSlow(m, l)...)
	}

	if l.SSLDaysRemaining >= 0 {
		if l.SSLDaysRemaining < a.cfg.SSLWarnDays {
			add(a.open(m, models.KindSSL, models.SeverityCritical,
				fmt.Sprintf("SSL certificate of %s expires in %d days", m.Name, l.SSLDaysRemaining)))
		} else {
			add(a.resolve(m, models.KindSSL, fmt.Sprintf("SSL certificate of %s is valid for %d days", m.Name, l.SSLDaysRemaining)))
		}
	}
	return evs
}

// checkSlow raises a WARNING when latency is above the rolling 24h P95, clearly
// above the average, and above an absolute floor, for N consecutive samples.
func (a *Alerter) checkSlow(m models.Monitor, l models.CheckLog) []models.Event {
	var evs []models.Event
	st, ok := a.baseline(m.ID)
	if !ok || st.TotalChecks < a.cfg.MinSamples {
		return nil
	}
	ms := float64(l.ResponseTimeMs)
	slow := ms > st.P95LatencyMs && ms > 1.5*st.AvgLatencyMs && ms >= 200
	if slow {
		a.slowStreak[m.ID]++
		if a.slowStreak[m.ID] >= a.cfg.SlowConsecutive {
			if e := a.open(m, models.KindSlow, models.SeverityWarning,
				fmt.Sprintf("%s latency %d ms exceeds 24h P95 (%.0f ms)", m.Name, l.ResponseTimeMs, st.P95LatencyMs)); e != nil {
				evs = append(evs, *e)
			}
		}
		return evs
	}
	a.slowStreak[m.ID] = 0
	if e := a.resolve(m, models.KindSlow, fmt.Sprintf("%s latency back to normal (%d ms)", m.Name, l.ResponseTimeMs)); e != nil {
		evs = append(evs, *e)
	}
	return evs
}

func (a *Alerter) baseline(id int64) (models.Stats, bool) {
	if c, ok := a.cache[id]; ok && time.Since(c.at) < time.Minute {
		return c.st, true
	}
	st, err := a.store.Stats(id, time.Now().Add(-24*time.Hour))
	if err != nil {
		log.Printf("alerter baseline: %v", err)
		return models.Stats{}, false
	}
	a.cache[id] = cachedStats{st, time.Now()}
	return st, true
}

func (a *Alerter) open(m models.Monitor, kind, sev, msg string) *models.Event {
	existing, err := a.store.OpenIncident(m.ID, kind)
	if err != nil {
		log.Printf("alerter open: %v", err)
		return nil
	}
	if existing != nil {
		return nil // already open: do not re-notify
	}
	inc := &models.IncidentAlert{MonitorID: m.ID, MonitorName: m.Name, Kind: kind, Severity: sev, Message: msg, TriggeredAt: time.Now()}
	if err := a.store.CreateIncident(inc); err != nil {
		log.Printf("alerter create: %v", err)
		return nil
	}
	log.Printf("[ALERT][%s] %s", sev, msg)
	icon := "🟡"
	if sev == models.SeverityCritical {
		icon = "🔴"
	}
	go a.notify(fmt.Sprintf("%s [%s] %s", icon, sev, msg))
	return &models.Event{Type: "incident", MonitorID: m.ID, Incident: inc}
}

func (a *Alerter) resolve(m models.Monitor, kind, msg string) *models.Event {
	inc, err := a.store.OpenIncident(m.ID, kind)
	if err != nil || inc == nil {
		return nil
	}
	now := time.Now()
	if err := a.store.ResolveIncident(inc.ID, now); err != nil {
		log.Printf("alerter resolve: %v", err)
		return nil
	}
	inc.IsResolved = true
	inc.ResolvedAt = &now
	log.Printf("[RESOLVED] %s", msg)
	go a.notify("🟢 [RESOLVED] " + msg)
	return &models.Event{Type: "incident", MonitorID: m.ID, Incident: inc}
}

func reason(l models.CheckLog) string {
	if l.ErrorMessage != "" {
		return l.ErrorMessage
	}
	return fmt.Sprintf("HTTP %d", l.StatusCode)
}

// notify is best-effort; the console log and the DB row are the source of truth.
func (a *Alerter) notify(text string) {
	if a.cfg.TelegramToken != "" && a.cfg.TelegramChatID != "" {
		u := "https://api.telegram.org/bot" + a.cfg.TelegramToken + "/sendMessage"
		if err := a.postJSON(u, map[string]string{"chat_id": a.cfg.TelegramChatID, "text": text}); err != nil {
			log.Printf("notify telegram failed: %v", err)
		}
	}
	if a.cfg.DiscordWebhook != "" {
		if err := a.postJSON(a.cfg.DiscordWebhook, map[string]string{"content": text}); err != nil {
			log.Printf("notify discord failed: %v", err)
		}
	}
}

func (a *Alerter) postJSON(target string, payload any) error {
	b, _ := json.Marshal(payload)
	resp, err := a.client.Post(target, "application/json", bytes.NewReader(b))
	if err != nil {
		var ue *url.Error // strip the URL: it contains the bot token
		if errors.As(err, &ue) {
			return ue.Err
		}
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}
