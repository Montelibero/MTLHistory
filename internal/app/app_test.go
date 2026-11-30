package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Montelibero/MTLHistory/internal/asset"
	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/logging"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

var (
	mtl    = asset.Credit("MTL", testutil.Issuer)
	eurmtl = asset.Credit("EURMTL", testutil.Issuer)
	now    = time.Date(2026, 11, 29, 0, 7, 0, 0, time.UTC)
)

type env struct {
	hz      *testutil.HorizonFake
	bare    string
	root    string
	log     *bytes.Buffer
	cfg     *config.Config
	runs    int
	appLogs []string
}

func newEnv(t *testing.T, f func(*env)) *env {
	t.Helper()
	e := &env{hz: testutil.NewHorizonFake(t), log: &bytes.Buffer{}}
	e.bare = testutil.NewBareRepo(t, map[string]string{"README.md": "seed\n"})
	e.root = t.TempDir()
	checkout := filepath.Join(e.root, "checkout")
	e.cfg = &config.Config{
		Horizons:  []config.Horizon{{URL: e.hz.URL}},
		DataDir:   filepath.Join(checkout, "data"),
		Collector: "test",
		Accounts:  config.AccountsConfig{Assets: []asset.Asset{mtl}},
		Trades:    config.TradesConfig{ResolutionMinutes: intPtr(15), Pairs: []config.Pair{{ID: "MTL-EURMTL", Base: mtl, Counter: eurmtl}}},
		Git:       config.GitConfig{Repository: "file://" + e.bare, Branch: "main", CheckoutDir: checkout},
	}
	if err := e.cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	e.cfg.HTTP.Backoff = config.Duration(time.Millisecond)
	e.cfg.HTTP.MaxRetryAfter = config.Duration(5 * time.Millisecond)
	e.hz.Accounts[mtl.String()] = []string{
		testutil.AccountJSON(testutil.Address("GA", 1), testutil.Trustline("MTL", "0.0000000"), ""),
		testutil.AccountJSON(testutil.Address("GB", 2), testutil.Trustline("MTL", "3.0000000"), ""),
	}
	for _, ts := range []int64{ms("2026-10-05T10:00:00Z"), ms("2026-11-28T23:45:00Z")} {
		e.hz.Aggregations["MTL/EURMTL"] = append(e.hz.Aggregations["MTL/EURMTL"], testutil.Agg{TS: ts, Raw: testutil.AggJSON(ts, 1, "1.5", "")})
	}
	if f != nil {
		f(e)
	}
	return e
}

func intPtr(v int) *int { return &v }

func ms(s string) int64 {
	t, _ := time.Parse(time.RFC3339, s)
	return t.UnixMilli()
}

// newApp creates an application whose clock starts at "at" and advances with
// real time.
func (e *env) newApp(force bool, at time.Time) (*App, *logging.Redactor) {
	red := logging.NewRedactor()
	log := logging.New(slog.LevelDebug, "text", e.log, red)
	a := New(e.cfg, force, red, log)
	start := time.Now()
	a.SetClock(func() time.Time { return at.Add(time.Since(start)) })
	return a, red
}

func (e *env) logText() string { return e.log.String() }

func TestRunPublishesBothModulesAndIsIdempotent(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	a, _ := e.newApp(false, now)
	if err := a.Run(ctx); err != nil {
		t.Fatalf("run: %v\n%s", err, e.logText())
	}
	if l := testutil.BareLog(t, e.bare); strings.Join(l, "|") != "trades: update 2026-11-29|accounts: snapshot 2026-11-29|seed" {
		t.Fatalf("log: %v", l)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/accounts/GA.json"); !strings.Contains(s, testutil.Address("GA", 1)) {
		t.Fatalf("GA.json: %s", s)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/accounts/meta.json"); !strings.Contains(s, `"date":"2026-11-29"`) || !strings.Contains(s, `"accounts_count":2`) {
		t.Fatalf("meta: %s", s)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2026-11.json"); !strings.Contains(s, "2026-11-28") && !strings.Contains(s, fmtInt(ms("2026-11-28T23:45:00Z"))) {
		t.Fatalf("trades: %s", s)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/meta.json"); !strings.Contains(s, `"date":"2026-11-29"`) {
		t.Fatalf("trades meta: %s", s)
	}
	for _, want := range []string{"module started", "module finished", "status=published", "published", "run finished", "horizon source verified"} {
		if !strings.Contains(e.logText(), want) {
			t.Fatalf("log lacks %q:\n%s", want, e.logText())
		}
	}

	// Second run of the day: everything is fresh, nothing is collected or pushed.
	e.log.Reset()
	if err := a.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if l := testutil.BareLog(t, e.bare); len(l) != 3 {
		t.Fatalf("no new commits expected: %v", l)
	}
	if !strings.Contains(e.logText(), "module is up to date, skipping") || strings.Contains(e.logText(), "asset collected") {
		t.Fatalf("log: %s", e.logText())
	}

	// --force collects and publishes again (the source gained an account meanwhile).
	e.hz.Accounts[mtl.String()] = append(e.hz.Accounts[mtl.String()], testutil.AccountJSON(testutil.Address("GC", 3), testutil.Trustline("MTL", "1.0000000"), ""))
	e.log.Reset()
	b, _ := e.newApp(true, now.Add(time.Hour))
	if err := b.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if l := testutil.BareLog(t, e.bare); len(l) != 5 {
		t.Fatalf("force must publish two commits: %v", l)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/accounts/GC.json"); !strings.Contains(s, testutil.Address("GC", 3)) {
		t.Fatalf("forced snapshot must replace the previous one: %s", s)
	}
	// An identical snapshot is never committed twice: data files stay byte-identical
	// (only metadata with new timestamps may change).
	before := map[string]string{}
	for _, f := range []string{"GA", "GB", "GC", "GD"} {
		before[f], _ = testutil.BareShow(t, e.bare, "data/accounts/"+f+".json")
	}
	e.log.Reset()
	c, _ := e.newApp(true, now.Add(2*time.Hour))
	if err := c.Run(ctx); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"GA", "GB", "GC", "GD"} {
		after, _ := testutil.BareShow(t, e.bare, "data/accounts/"+f+".json")
		if after != before[f] {
			t.Fatalf("data file %s.json must not change on an identical snapshot", f)
		}
	}
	if n := len(testutil.BareLog(t, e.bare)); n < 6 || n > 7 {
		t.Fatalf("only metadata commits are expected, got %d commits", n)
	}
	for _, line := range strings.Split(e.logText(), "\n") {
		if strings.Contains(line, "data_module=accounts commit=") && !strings.Contains(line, "files=1") {
			t.Fatalf("identical data files must be dropped from the commit:\n%s", line)
		}
	}
}

func fmtInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestModulesAreIndependent(t *testing.T) {
	// trades fail, accounts are published, the run exits non-zero
	e := newEnv(t, func(e *env) {
		e.hz.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
			if r.URL.Path == "/trade_aggregations" {
				return 500, nil, nil
			}
			return 0, nil, nil
		}
	})
	e.cfg.HTTP.Attempts = 2
	a, _ := e.newApp(false, now)
	err := a.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "trades") || strings.Contains(err.Error(), "accounts") {
		t.Fatalf("err: %v", err)
	}
	// accounts are published; trades publish only the metadata that records the failure
	if l := testutil.BareLog(t, e.bare); strings.Join(l, "|") != "trades: update 2026-11-29|accounts: snapshot 2026-11-29|seed" {
		t.Fatalf("accounts must still be published: %v", l)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/meta.json"); !strings.Contains(s, `"status":"error"`) || strings.Contains(s, `"date":"2026-11-29"`) {
		t.Fatalf("trades meta must record the failure without advancing the date: %s", s)
	}
	if _, ok := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2026-11.json"); ok {
		t.Fatal("no trade data must be published for a failed pair")
	}
	if !strings.Contains(e.logText(), "pair failed") || !strings.Contains(e.logText(), "published partially") || !strings.Contains(e.logText(), "partial=true") {
		t.Fatalf("log: %s", e.logText())
	}

	// accounts fail, trades are published
	e2 := newEnv(t, func(e *env) {
		e.hz.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
			if r.URL.Path == "/accounts" {
				return 500, nil, nil
			}
			return 0, nil, nil
		}
	})
	e2.cfg.HTTP.Attempts = 2
	a2, _ := e2.newApp(false, now)
	err = a2.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "accounts") || strings.Contains(err.Error(), "trades") {
		t.Fatalf("err: %v", err)
	}
	if l := testutil.BareLog(t, e2.bare); strings.Join(l, "|") != "trades: update 2026-11-29|seed" {
		t.Fatalf("trades must still be published: %v", l)
	}
	if _, ok := testutil.BareShow(t, e2.bare, "data/accounts/meta.json"); ok {
		t.Fatal("no account snapshot must be published when accounts fail")
	}
}

func TestHorizonDownKeepsPreviousState(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.newApp(false, now)
	if err := a.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Same day with Horizon down: everything is fresh, nothing is needed.
	e.hz.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		return 503, nil, nil
	}
	e.cfg.HTTP.Attempts = 2
	e.log.Reset()
	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("fresh modules must not need Horizon: %v", err)
	}
	// Next day with Horizon down: the run fails and the archive is untouched.
	e.log.Reset()
	next := a
	_ = next
	b, _ := e.newApp(false, now.Add(24*time.Hour))
	if err := b.Run(context.Background()); err == nil {
		t.Fatal("expected failure")
	}
	// no data file changed; only the trades metadata records the failure
	if s, _ := testutil.BareShow(t, e.bare, "data/accounts/meta.json"); !strings.Contains(s, `"date":"2026-11-29"`) {
		t.Fatalf("previous account snapshot must be kept: %s", s)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2026-10.json"); !strings.Contains(s, fmtInt(ms("2026-10-05T10:00:00Z"))) {
		t.Fatalf("previous trade data must be kept: %s", s)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/meta.json"); !strings.Contains(s, `"status":"error"`) || !strings.Contains(s, `"date":"2026-11-29"`) {
		t.Fatalf("trades meta must record the failure without touching the last success date: %s", s)
	}
	if strings.Contains(e.logText(), "data_module=accounts commit=") {
		t.Fatalf("accounts must not be published when Horizon is down:\n%s", e.logText())
	}
	if !strings.Contains(e.logText(), "module failed, previous published state kept") {
		t.Fatalf("log: %s", e.logText())
	}
}

func TestPartialPairFailureExitsNonZeroButPublishesOthers(t *testing.T) {
	e := newEnv(t, func(e *env) {
		e.cfg.Trades.Pairs = append(e.cfg.Trades.Pairs, config.Pair{ID: "EURMTL-MTL", Base: eurmtl, Counter: mtl})
		e.hz.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
			if r.URL.Path == "/trade_aggregations" && r.URL.Query().Get("base_asset_code") == "EURMTL" {
				return 500, nil, nil
			}
			return 0, nil, nil
		}
	})
	e.cfg.HTTP.Attempts = 2
	a, _ := e.newApp(false, now)
	err := a.Run(context.Background())
	if err == nil {
		t.Fatal("expected non-zero exit for a failed pair")
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/meta.json"); !strings.Contains(s, `"EURMTL-MTL":{"status":"error"`) || !strings.Contains(s, `"MTL-EURMTL":{"status":"ok","date":"2026-11-29"`) || !strings.Contains(s, `"date":""`) {
		t.Fatalf("meta must reflect per-pair status: %s", s)
	}
	if _, ok := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2026-10.json"); !ok {
		t.Fatal("the successful pair must be published")
	}
}

func TestLocalCommandsWriteWithoutGit(t *testing.T) {
	e := newEnv(t, nil)
	data := filepath.Join(t.TempDir(), "data")
	e.cfg.DataDir = data
	e.cfg.Git.Repository = ""
	if err := e.cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	a, _ := e.newApp(false, now)
	if err := a.Accounts(context.Background()); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(data, "accounts", "GB.json"))
	if err != nil || !strings.Contains(string(b), testutil.Address("GB", 2)) {
		t.Fatalf("GB.json: %v %s", err, b)
	}
	if _, err := os.Stat(filepath.Join(data, ".git")); err == nil {
		t.Fatal("local mode must not create a repository")
	}
	// second call is skipped, --force rewrites
	e.log.Reset()
	if err := a.Accounts(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(e.logText(), "skipping") {
		t.Fatalf("log: %s", e.logText())
	}
	b2, _ := e.newApp(true, now)
	if err := b2.Accounts(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := a.Trades(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(data, "trades", "MTL-EURMTL", "15m", "2026-10.json")); err != nil || !strings.Contains(string(b), fmtInt(ms("2026-10-05T10:00:00Z"))) {
		t.Fatalf("trades file: %v %s", err, b)
	}
}

func TestDaemon(t *testing.T) {
	t.Run("schedule parsing", func(t *testing.T) {
		for _, bad := range []string{"", "7", "24:00", "00:60", "ab:cd", "12:00:00", "-1:00"} {
			if _, _, err := ParseSchedule(bad); err == nil {
				t.Fatalf("expected error for %q", bad)
			}
		}
		if hh, mm, err := ParseSchedule("01:00"); err != nil || hh != 1 || mm != 0 {
			t.Fatalf("01:00: %d %d %v", hh, mm, err)
		}
	})

	t.Run("catch-up run when the time has passed", func(t *testing.T) {
		e := newEnv(t, nil)
		a, _ := e.newApp(false, now)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			// stop the daemon once the catch-up run has published both commits
			deadline := time.Now().Add(30 * time.Second)
			for time.Now().Before(deadline) {
				if len(testutil.BareLog(t, e.bare)) >= 3 {
					cancel()
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(50 * time.Millisecond):
				}
			}
			cancel()
		}()
		if err := a.Daemon(ctx, "00:07", time.Minute, 2); err != nil {
			t.Fatalf("daemon: %v\n%s", err, e.logText())
		}
		if l := testutil.BareLog(t, e.bare); len(l) != 3 {
			t.Fatalf("the catch-up run must publish: %v", l)
		}
		if !strings.Contains(e.logText(), "scheduled run succeeded") || !strings.Contains(e.logText(), "daemon stopped") {
			t.Fatalf("log: %s", e.logText())
		}
	})

	t.Run("waits when the time has not come", func(t *testing.T) {
		e := newEnv(t, nil)
		a, _ := e.newApp(false, now)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(300 * time.Millisecond)
			cancel()
		}()
		if err := a.Daemon(ctx, "23:59", time.Minute, 2); err != nil {
			t.Fatal(err)
		}
		if len(e.hz.Cursors) != 0 {
			t.Fatal("no run expected before the schedule")
		}
	})

	t.Run("failed run is retried with a delay, not in a tight loop", func(t *testing.T) {
		e := newEnv(t, func(e *env) {
			e.hz.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
				return 503, nil, nil
			}
		})
		e.cfg.HTTP.Attempts = 1
		a, _ := e.newApp(false, now)
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		start := time.Now()
		// The deadline cuts the last run: an interrupted run is a valid outcome.
		if err := a.Daemon(ctx, "00:07", 400*time.Millisecond, 10); err != nil && !errors.Is(err, ErrInterrupted) {
			t.Fatalf("daemon: %v", err)
		}
		if time.Since(start) < 1400*time.Millisecond {
			t.Fatal("daemon must keep retrying with the configured delay")
		}
		attempts := strings.Count(e.logText(), "scheduled run failed")
		if attempts < 2 || attempts > 4 {
			t.Fatalf("expected a few bounded retries, got %d:\n%s", attempts, e.logText())
		}
		if strings.Count(e.logText(), "will retry") != attempts {
			t.Fatalf("every failure must announce the retry: %s", e.logText())
		}
	})

	t.Run("gives up after max retries", func(t *testing.T) {
		e := newEnv(t, func(e *env) {
			e.hz.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
				return 503, nil, nil
			}
		})
		e.cfg.HTTP.Attempts = 1
		a, _ := e.newApp(false, now)
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		if err := a.Daemon(ctx, "00:07", 100*time.Millisecond, 1); err != nil {
			t.Fatal(err)
		}
		if n := strings.Count(e.logText(), "scheduled run failed"); n != 2 {
			t.Fatalf("max_retries=1 means two attempts, got %d", n)
		}
		if !strings.Contains(e.logText(), "giving up") {
			t.Fatalf("log: %s", e.logText())
		}
	})
}

func TestSecretsNeverReachLogs(t *testing.T) {
	private := "http://10.1.2.3:8000/"
	e := newEnv(t, func(e *env) {
		e.cfg.Horizons = []config.Horizon{{URL: private, Private: true}, {URL: e.hz.URL}}
		e.hz.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
			return 500, nil, nil
		}
	})
	e.cfg.HTTP.Attempts = 1
	e.cfg.HTTP.Timeout = config.Duration(200 * time.Millisecond)
	t.Setenv(config.EnvGitToken, "ghp_supersecretTOKEN123")
	a, _ := e.newApp(false, now)
	err := a.Run(context.Background())
	if err == nil {
		t.Fatal("expected failure")
	}
	logs := e.logText()
	for _, secret := range []string{"ghp_supersecretTOKEN123", "10.1.2.3", "10.1.2.3:8000"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("secret %q leaked into logs:\n%s", secret, logs)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("secret %q leaked into the error: %v", secret, err)
		}
	}
	if !strings.Contains(logs, "private#0") {
		t.Fatalf("private source should be labelled: %s", logs)
	}
	if strings.Contains(logs, "token") && strings.Contains(logs, "ghp_") {
		t.Fatalf("token leaked: %s", logs)
	}
	// only the trades metadata with the error status is committed; no data files
	if l := testutil.BareLog(t, e.bare); strings.Join(l, "|") != "trades: update 2026-11-29|seed" {
		t.Fatalf("log: %v", l)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/meta.json"); !strings.Contains(s, `"status":"error"`) || strings.Contains(s, "ghp_") || strings.Contains(s, "10.1.2.3") {
		t.Fatalf("published meta must record the failure without secrets: %s", s)
	}
	if _, ok := testutil.BareShow(t, e.bare, "data/accounts/meta.json"); ok {
		t.Fatal("no account snapshot must be published")
	}
}

func TestTradesBackfillPublishesHistory(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	a, _ := e.newApp(false, now)
	if err := a.Run(ctx); err != nil {
		t.Fatal(err)
	}
	// The source has older months than the daily window; the backfill must add them.
	for _, ts := range []int64{ms("2025-10-18T05:15:00Z"), ms("2025-12-24T12:30:00Z")} {
		e.hz.Aggregations["MTL/EURMTL"] = append(e.hz.Aggregations["MTL/EURMTL"], testutil.Agg{TS: ts, Raw: testutil.AggJSON(ts, 1, "1.5", "")})
	}
	b, _ := e.newApp(false, now.Add(time.Hour))
	if err := b.TradesBackfill(ctx); err != nil {
		t.Fatalf("backfill: %v\n%s", err, e.logText())
	}
	if l := testutil.BareLog(t, e.bare); len(l) != 4 || l[0] != "trades: backfill 2025-10..2026-11" {
		t.Fatalf("log: %v", l)
	}
	if s, ok := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2025-10.json"); !ok || !strings.Contains(s, fmtInt(ms("2025-10-18T05:15:00Z"))) {
		t.Fatalf("2025-10 must be imported: %q %v", s, ok)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/meta.json"); !strings.Contains(s, `"backfill":{`) || !strings.Contains(s, `"date":"2026-11-29"`) || !strings.Contains(s, `"first_timestamp":"2025-10-18T05:15:00Z"`) {
		t.Fatalf("meta: %s", s)
	}
	// The October file from the daily run is unchanged (same single record).
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2026-10.json"); strings.Count(s, `"timestamp"`) != 1 {
		t.Fatalf("october: %s", s)
	}
	if s, ok := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2025-12.json"); !ok || !strings.Contains(s, fmtInt(ms("2025-12-24T12:30:00Z"))) {
		t.Fatalf("2025-12 must be imported: %q", s)
	}
	// Second backfill: no data file changes, only the metadata.
	c, _ := e.newApp(false, now.Add(2*time.Hour))
	if err := c.TradesBackfill(ctx); err != nil {
		t.Fatal(err)
	}
	if l := testutil.BareLog(t, e.bare); len(l) != 5 || l[0] != "trades: backfill 2025-10..2026-11" {
		t.Fatalf("second backfill must commit metadata only: %v", l)
	}
}

func TestTradesImportPublishes(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	a, _ := e.newApp(false, now)
	if err := a.Run(ctx); err != nil {
		t.Fatal(err)
	}
	// An export with one older month and one bucket overlapping the daily data.
	rows := fmt.Sprintf(`[{"pair":"MTL-EURMTL","bucket":"%d","trade_count":"2","base_volume":"100","counter_volume":"700","open_n":"7","open_d":"1","high_n":"7","high_d":"1","low_n":"7","low_d":"1","close_n":"7","close_d":"1"},{"pair":"MTL-EURMTL","bucket":"%d","trade_count":"9","base_volume":"900","counter_volume":"6300","open_n":"7","open_d":"1","high_n":"7","high_d":"1","low_n":"7","low_d":"1","close_n":"7","close_d":"1"}]`,
		ms("2024-05-10T10:00:00Z"), ms("2026-10-05T10:00:00Z"))
	path := filepath.Join(t.TempDir(), "rows.json")
	if err := os.WriteFile(path, []byte(rows), 0o644); err != nil {
		t.Fatal(err)
	}
	b, _ := e.newApp(false, now.Add(time.Hour))
	if err := b.TradesImport(ctx, path, "test-source"); err != nil {
		t.Fatalf("import: %v\n%s", err, e.logText())
	}
	if l := testutil.BareLog(t, e.bare); len(l) != 4 || l[0] != "trades: import test-source 2024-05..2026-10" {
		t.Fatalf("log: %v", l)
	}
	if s, ok := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2024-05.json"); !ok || !strings.Contains(s, `"trade_count":"2"`) {
		t.Fatalf("2024-05 must be imported: %q %v", s, ok)
	}
	oct, _ := testutil.BareShow(t, e.bare, "data/trades/MTL-EURMTL/15m/2026-10.json")
	if strings.Count(oct, `"timestamp"`) != 1 || !strings.Contains(oct, `"trade_count":"9"`) {
		t.Fatalf("overlapping bucket must replace the Horizon one: %s", oct)
	}
	if s, _ := testutil.BareShow(t, e.bare, "data/trades/meta.json"); !strings.Contains(s, `"imports":{"test-source":{`) || !strings.Contains(s, `"date":"2026-11-29"`) {
		t.Fatalf("meta: %s", s)
	}
	// Re-import is a no-op for data files.
	c, _ := e.newApp(false, now.Add(2*time.Hour))
	if err := c.TradesImport(ctx, path, "test-source"); err != nil {
		t.Fatal(err)
	}
	if n := len(testutil.BareLog(t, e.bare)); n != 5 {
		t.Fatalf("re-import must change metadata only: %d commits", n)
	}
	stat := testutil.Git(t, e.bare, "--git-dir="+e.bare, "show", "--stat", "--format=", "main")
	if strings.Contains(stat, ".json |") && strings.Contains(stat, "15m/") {
		t.Fatalf("no data file may change on re-import: %s", stat)
	}
}
