// Package app wires configuration, the Horizon client, the collectors and
// the stores into the CLI commands.
package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/Montelibero/MTLHistory/internal/accounts"
	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/gitrepo"
	"github.com/Montelibero/MTLHistory/internal/horizon"
	"github.com/Montelibero/MTLHistory/internal/logging"
	"github.com/Montelibero/MTLHistory/internal/store"
	"github.com/Montelibero/MTLHistory/internal/trades"
)

// ErrInterrupted is returned when a daemon run was cancelled by a signal.
var ErrInterrupted = errors.New("run interrupted")

// App is the application.
type App struct {
	cfg   *config.Config
	log   *slog.Logger
	force bool
	now   func() time.Time
}

// New creates the application. The redactor (if any) learns the secrets that
// must never appear in logs.
func New(cfg *config.Config, force bool, red *logging.Redactor, log *slog.Logger) *App {
	if red != nil {
		var secrets []string
		if t := os.Getenv(config.EnvGitToken); t != "" {
			secrets = append(secrets, t)
		}
		for _, h := range cfg.Horizons {
			if !h.Private {
				continue
			}
			secrets = append(secrets, h.URL)
			if u, err := url.Parse(h.URL); err == nil && u.Host != "" {
				secrets = append(secrets, u.Host)
			}
		}
		red.Add(secrets...)
	}
	return &App{cfg: cfg, log: log, force: force, now: func() time.Time { return time.Now().UTC() }}
}

// SetClock overrides the clock (tests).
func (a *App) SetClock(now func() time.Time) { a.now = now }

// Force reports whether --force was given.
func (a *App) Force() bool { return a.force }

func (a *App) newClient() *horizon.Client {
	sources := make([]horizon.Source, 0, len(a.cfg.Horizons))
	for _, h := range a.cfg.Horizons {
		s, err := horizon.NewSource(h.URL, h.Name, h.Private)
		if err != nil {
			panic(err) // validated by config
		}
		sources = append(sources, s)
	}
	opts := horizon.Options{
		Timeout:       a.cfg.HTTP.Timeout.D(),
		Attempts:      a.cfg.HTTP.Attempts,
		Backoff:       a.cfg.HTTP.Backoff.D(),
		MaxRetryAfter: a.cfg.HTTP.MaxRetryAfter.D(),
		PageSize:      a.cfg.HTTP.PageSize,
		MaxPages:      a.cfg.HTTP.MaxPages,
	}
	return horizon.NewClient(sources, opts, a.log)
}

func (a *App) gitConfig() gitrepo.Config {
	g := a.cfg.Git
	return gitrepo.Config{
		Repository:  g.Repository,
		Branch:      g.Branch,
		CheckoutDir: g.CheckoutDir,
		UserName:    g.UserName,
		UserEmail:   g.UserEmail,
		DataDir:     a.cfg.DataDir,
		Limits:      a.cfg.Limits,
	}
}

func (a *App) modules(client *horizon.Client) []store.Module {
	var mods []store.Module
	if a.cfg.AccountsEnabled() {
		mods = append(mods, a.accountCollector(client))
	} else {
		a.log.Info("accounts module disabled by configuration")
	}
	if a.cfg.TradesEnabled() {
		mods = append(mods, trades.New(client, a.cfg.Trades.Pairs, a.cfg.Resolution(), a.cfg.Collector, a.log))
	} else {
		a.log.Info("trades module disabled by configuration")
	}
	return mods
}

func (a *App) accountCollector(client *horizon.Client) *accounts.Collector {
	c := accounts.New(client, a.cfg.Accounts.Assets, a.cfg.Collector, a.log)
	c.SetClock(a.now)
	return c
}

// runModule executes one module against a committer.
func (a *App) runModule(ctx context.Context, m store.Module, c store.Committer) error {
	started := a.now()
	a.log.Info("module started", "module", m.Name())
	read, err := c.Reader()
	if err != nil {
		return err
	}
	fresh, why, err := m.Fresh(read, started)
	if err != nil {
		a.log.Error("module failed", "module", m.Name(), "err", err)
		return err
	}
	if fresh && !a.force {
		a.log.Info("module is up to date, skipping", "module", m.Name(), "reason", why)
		return nil
	}
	if fresh && a.force {
		a.log.Info("module is up to date but --force was given, collecting again", "module", m.Name(), "reason", why)
	}
	plan, ferr := m.Fetch(ctx, read, started, store.FetchOptions{Force: a.force})
	if plan == nil {
		if ferr == nil {
			ferr = errors.New("module produced no plan")
		}
		a.log.Error("module failed, previous published state kept", "module", m.Name(), "duration", a.since(started), "err", ferr)
		return ferr
	}
	status, cerr := c.Commit(ctx, plan, a.force)
	if ferr != nil && status == store.StatusPublished {
		a.log.Warn("module published partially: successfully collected data and metadata with error statuses; the run still counts as failed", "module", m.Name())
	}
	a.log.Info("module finished", "module", m.Name(), "status", status, "partial", ferr != nil, "duration", a.since(started))
	if cerr != nil {
		return errors.Join(ferr, cerr)
	}
	if ferr != nil {
		return ferr
	}
	return nil
}

func (a *App) since(t time.Time) time.Duration { return a.now().Sub(t).Round(time.Millisecond) }

// Accounts prepares the account snapshot files in data_dir without git.
func (a *App) Accounts(ctx context.Context) error {
	client := a.newClient()
	st := store.NewLocalStore(a.cfg.DataDir, a.cfg.Limits, a.log)
	return a.runModule(ctx, a.accountCollector(client), st)
}

// Trades prepares the monthly trade files in data_dir without git.
func (a *App) Trades(ctx context.Context) error {
	client := a.newClient()
	st := store.NewLocalStore(a.cfg.DataDir, a.cfg.Limits, a.log)
	return a.runModule(ctx, trades.New(client, a.cfg.Trades.Pairs, a.cfg.Resolution(), a.cfg.Collector, a.log), st)
}

// Run syncs the git checkout, checks freshness of every module against the
// remote branch, collects and publishes what succeeded. It returns an error
// when any module failed, even if the other one was published.
func (a *App) Run(ctx context.Context) error {
	started := a.now()
	a.log.Info("run started", "date", started.Format("2006-01-02"), "force", a.force)
	repo, err := a.openRepo(ctx)
	if err != nil {
		return err
	}
	client := a.newClient()
	var errs []error
	for _, m := range a.modules(client) {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := a.runModule(ctx, m, repo); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", m.Name(), err))
		}
	}
	st := client.Stats()
	a.log.Info("run finished", "duration", a.since(started), "requests", st.Requests, "retries", st.Retries, "pages", st.Pages, "source_switches", st.Switches, "sources_used", st.Used)
	return errors.Join(errs...)
}

// openRepo opens the configured checkout and fetches the remote branch.
func (a *App) openRepo(ctx context.Context) (*gitrepo.Repo, error) {
	repo, err := gitrepo.Open(ctx, a.gitConfig(), os.Getenv(config.EnvGitToken), os.Getenv(config.EnvGitUser), a.log)
	if err != nil {
		return nil, err
	}
	if err := repo.Fetch(ctx); err != nil {
		return nil, fmt.Errorf("git fetch: %w", err)
	}
	return repo, nil
}

// TradesBackfill imports the whole available history of every configured
// pair into the monthly files (same format, merged by timestamp) and
// publishes it as one "trades: backfill" commit. Idempotent: re-running it
// only adds what is missing.
func (a *App) TradesBackfill(ctx context.Context) error {
	if !a.cfg.TradesEnabled() {
		a.log.Info("trades module disabled by configuration, nothing to backfill")
		return nil
	}
	started := a.now()
	a.log.Info("backfill started", "pairs", len(a.cfg.Trades.Pairs))
	var st store.Committer
	if a.cfg.Git.Repository == "" {
		a.log.Warn("git.repository is not configured: writing into data_dir without publishing")
		st = store.NewLocalStore(a.cfg.DataDir, a.cfg.Limits, a.log)
	} else {
		repo, err := a.openRepo(ctx)
		if err != nil {
			return err
		}
		st = repo
	}
	client := a.newClient()
	col := trades.New(client, a.cfg.Trades.Pairs, a.cfg.Resolution(), a.cfg.Collector, a.log)
	err := a.runModule(ctx, trades.NewBackfill(col), st)
	stt := client.Stats()
	a.log.Info("backfill finished", "duration", a.since(started), "requests", stt.Requests, "retries", stt.Retries, "pages", stt.Pages, "source_switches", stt.Switches, "sources_used", stt.Used)
	if err != nil {
		return fmt.Errorf("trades-backfill: %w", err)
	}
	return nil
}

// TradesImport merges an export of aggregation buckets (see
// trades.ParseImport) into the monthly files and publishes it as one commit.
func (a *App) TradesImport(ctx context.Context, path, source string) error {
	if !a.cfg.TradesEnabled() {
		return errors.New("trades module disabled by configuration")
	}
	if source == "" {
		source = "hubble"
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	rows, err := trades.ParseImport(data)
	if err != nil {
		return err
	}
	started := a.now()
	a.log.Info("import started", "file", path, "source", source, "rows", len(rows))
	var st store.Committer
	if a.cfg.Git.Repository == "" {
		a.log.Warn("git.repository is not configured: writing into data_dir without publishing")
		st = store.NewLocalStore(a.cfg.DataDir, a.cfg.Limits, a.log)
	} else {
		repo, err := a.openRepo(ctx)
		if err != nil {
			return err
		}
		st = repo
	}
	client := a.newClient()
	col := trades.New(client, a.cfg.Trades.Pairs, a.cfg.Resolution(), a.cfg.Collector, a.log)
	mod, err := trades.NewImport(col, rows, source, a.log)
	if err != nil {
		return err
	}
	if err := a.runModule(ctx, mod, st); err != nil {
		return fmt.Errorf("trades-import: %w", err)
	}
	a.log.Info("import finished", "duration", a.since(started))
	return nil
}

// Daemon runs Run once per UTC day at the scheduled time and retries failed
// runs with a bounded frequency. It stops on context cancellation (SIGTERM).
func (a *App) Daemon(ctx context.Context, schedule string, retryAfter time.Duration, maxRetries int) error {
	hh, mm, err := ParseSchedule(schedule)
	if err != nil {
		return err
	}
	if retryAfter <= 0 {
		retryAfter = 30 * time.Minute
	}
	a.log.Info("daemon started", "schedule_utc", schedule, "retry_after", retryAfter, "max_retries", maxRetries)
	type dayState struct {
		day       string
		attempts  int
		ok        bool
		nextRetry time.Time
	}
	var st dayState
	for {
		now := a.now()
		if st.day != now.Format("2006-01-02") {
			st = dayState{day: now.Format("2006-01-02")}
		}
		target := time.Date(now.Year(), now.Month(), now.Day(), hh, mm, 0, 0, time.UTC)
		afterSchedule := !now.Before(target)
		inRetryWindow := st.attempts > 0 && !st.ok && st.attempts <= maxRetries
		due := afterSchedule && !st.ok && (st.attempts == 0 || (inRetryWindow && !now.Before(st.nextRetry)))
		if due {
			st.attempts++
			a.log.Info("scheduled run starting", "attempt", st.attempts)
			err := a.Run(ctx)
			switch {
			case err == nil:
				st.ok = true
				a.log.Info("scheduled run succeeded")
			case ctx.Err() != nil:
				a.log.Error("scheduled run interrupted", "err", err)
				return fmt.Errorf("%w: %v", ErrInterrupted, err)
			default:
				a.log.Error("scheduled run failed", "err", err)
				st.nextRetry = a.now().Add(retryAfter)
				if st.attempts > maxRetries {
					a.log.Error("giving up until the next scheduled time", "attempts", st.attempts)
				} else {
					a.log.Warn("will retry", "at", st.nextRetry.Format(time.RFC3339))
				}
			}
			continue
		}
		until := target
		if afterSchedule {
			if inRetryWindow && st.nextRetry.After(now) {
				until = st.nextRetry
			} else {
				until = target.AddDate(0, 0, 1)
			}
		}
		if !until.After(now) {
			until = now.Add(time.Minute)
		}
		a.log.Info("waiting for the next run", "next_run_at_utc", until.Format(time.RFC3339))
		timer := time.NewTimer(until.Sub(now))
		select {
		case <-ctx.Done():
			timer.Stop()
			a.log.Info("daemon stopped")
			return nil
		case <-timer.C:
		}
	}
}

// ParseSchedule parses "HH:MM" (UTC).
func ParseSchedule(s string) (int, int, error) {
	var hh, mm int
	if _, err := fmt.Sscanf(s, "%d:%d", &hh, &mm); err != nil || len(s) != 5 || s[2] != ':' || hh < 0 || hh > 23 || mm < 0 || mm > 59 {
		return 0, 0, fmt.Errorf("invalid schedule %q: expected HH:MM in UTC", s)
	}
	return hh, mm, nil
}

// Smoke checks the configured Horizon sources against the live network
// without writing anything: network passphrase, pagination and format of both
// endpoints, sizes, timing and peak memory.
func (a *App) Smoke(ctx context.Context) error {
	client := a.newClient()
	start := time.Now()
	var peak atomic.Int64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				if int64(ms.HeapAlloc) > peak.Load() {
					peak.Store(int64(ms.HeapAlloc))
				}
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
		st := client.Stats()
		a.log.Info("smoke finished", "duration", time.Since(start).Round(time.Millisecond), "peak_heap_bytes", peak.Load(),
			"requests", st.Requests, "retries", st.Retries, "pages", st.Pages, "source_switches", st.Switches)
	}()

	ok := true
	var verified []int
	for i, s := range client.Sources() {
		t := time.Now()
		if err := client.CheckNetwork(ctx, i); err != nil {
			ok = false
			a.log.Error("source unavailable", "source", s.Label, "err", err)
			continue
		}
		a.log.Info("source verified", "source", s.Label, "latency", time.Since(t).Round(time.Millisecond))
		verified = append(verified, i)
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	now := a.now()
	for _, i := range verified {
		src := client.Sources()[i]
		for _, asset := range a.cfg.Accounts.Assets {
			t := time.Now()
			params := url.Values{"asset": {asset.String()}, "order": {"asc"}, "limit": {strconv.Itoa(client.PageSize())}}
			body, err := client.Get(ctx, i, "/accounts", params)
			if err != nil {
				ok = false
				a.log.Error("accounts request failed", "source", src.Label, "asset", asset.Short(), "err", err)
				continue
			}
			records, err := horizon.ParsePage(body)
			if err != nil {
				ok = false
				a.log.Error("accounts response is not a page", "source", src.Label, "err", err)
				continue
			}
			sample := ""
			if len(records) > 0 {
				var head struct {
					AccountID string `json:"account_id"`
				}
				_ = json.Unmarshal(records[0], &head)
				sample = head.AccountID
			}
			a.log.Info("accounts first page", "source", src.Label, "asset", asset.Short(), "records", len(records),
				"bytes", len(body), "first_account", sample, "latency", time.Since(t).Round(time.Millisecond))
		}
	}
	if a.cfg.TradesEnabled() {
		windows := trades.Windows(now, a.cfg.Resolution())
		w := windows[len(windows)-1]
		for _, i := range verified {
			src := client.Sources()[i]
			for _, p := range a.cfg.Trades.Pairs {
				t := time.Now()
				params := url.Values{}
				p.Base.SetParams("base", params)
				p.Counter.SetParams("counter", params)
				params.Set("resolution", fmt.Sprint(a.cfg.Resolution().Milliseconds()))
				params.Set("start_time", w.StartMS())
				params.Set("end_time", w.EndMS())
				sink := &smokeSink{}
				req := horizon.Request{Path: "/trade_aggregations", Params: params, Pager: horizon.NewStartTimePager(a.cfg.Resolution(), w.End)}
				if err := client.FetchAll(ctx, req, sink); err != nil {
					ok = false
					a.log.Error("trade aggregations failed", "source", src.Label, "pair", p.ID, "month", w.Month, "err", err)
					continue
				}
				a.log.Info("trade aggregations", "source", src.Label, "pair", p.ID, "month", w.Month, "aggregations", sink.count,
					"first", sink.first.UTC().Format(time.RFC3339), "last", sink.last.UTC().Format(time.RFC3339),
					"timestamp_kind", sink.kind, "sample", string(sampleOf(sink.sample)), "latency", time.Since(t).Round(time.Millisecond))
			}
		}
	}
	if !ok {
		return errors.New("smoke: some checks failed")
	}
	return nil
}

type smokeSink struct {
	count       int
	first, last time.Time
	sample      json.RawMessage
	kind        string
}

func (s *smokeSink) Reset() { s.count = 0; s.first, s.last = time.Time{}, time.Time{} }

func (s *smokeSink) Add(records []json.RawMessage) error {
	for i, r := range records {
		ts, err := horizon.Timestamp(r)
		if err != nil {
			return err
		}
		t := time.UnixMilli(ts).UTC()
		if s.count == 0 {
			s.first = t
		}
		s.last = t
		s.count++
		if i == 0 && s.sample == nil {
			s.sample = r
			var rec struct {
				Timestamp json.RawMessage `json:"timestamp"`
			}
			_ = json.Unmarshal(r, &rec)
			s.kind = "number"
			if len(rec.Timestamp) > 0 && rec.Timestamp[0] == '"' {
				s.kind = "string"
			}
		}
	}
	return nil
}

func sampleOf(raw json.RawMessage) []byte {
	if len(raw) > 160 {
		return raw[:160]
	}
	return raw
}
