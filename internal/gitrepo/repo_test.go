package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/store"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

type testPlan struct {
	module  string
	message string
	files   map[string][]byte
	fresh   func(store.Reader) (bool, string, error)
	build   func(store.Reader) (map[string][]byte, error)
	calls   int
}

func (p *testPlan) Module() string  { return p.module }
func (p *testPlan) Message() string { return p.message }
func (p *testPlan) Fresh(r store.Reader) (bool, string, error) {
	if p.fresh != nil {
		return p.fresh(r)
	}
	return false, "", nil
}
func (p *testPlan) Build(r store.Reader) (map[string][]byte, error) {
	p.calls++
	if p.build != nil {
		return p.build(r)
	}
	return p.files, nil
}

func logger(w *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func open(t *testing.T, bare string, files map[string]string, token string, log *bytes.Buffer) (*Repo, string, string) {
	t.Helper()
	root := t.TempDir()
	checkout := filepath.Join(root, "checkout")
	data := filepath.Join(checkout, "data")
	repo, err := Open(context.Background(), Config{
		Repository:  "file://" + bare,
		Branch:      "main",
		CheckoutDir: checkout,
		UserName:    "Test User",
		UserEmail:   "test@example.com",
		DataDir:     data,
		Limits:      config.Limits{WarnBytes: 1 << 20, MaxBytes: 10 << 20},
	}, token, "x-access-token", logger(log))
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Fetch(context.Background()); err != nil {
		t.Fatal(err)
	}
	return repo, checkout, data
}

func TestOpenClonesShallowAndReadsRemote(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"README.md": "seed\n", "data/accounts/GA.json": "old\n"})
	var log bytes.Buffer
	repo, checkout, data := open(t, bare, nil, "", &log)
	if _, err := os.Stat(filepath.Join(checkout, ".git", "shallow")); err != nil {
		t.Fatalf("clone must be shallow: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(checkout, ".git", "config")); err != nil || strings.Contains(string(b), "credential") {
		t.Fatalf("git config must not contain credentials: %v %s", err, b)
	}
	if b, err := os.ReadFile(filepath.Join(data, "accounts", "GA.json")); err != nil || string(b) != "old\n" {
		t.Fatalf("work tree must be checked out: %v %q", err, b)
	}
	read, err := repo.Reader()
	if err != nil {
		t.Fatal(err)
	}
	if b, ok, err := read.ReadFile("accounts/GA.json"); err != nil || !ok || string(b) != "old\n" {
		t.Fatalf("remote read: %v %v %q", err, ok, b)
	}
	if _, ok, err := read.ReadFile("accounts/meta.json"); err != nil || ok {
		t.Fatalf("missing file must be reported as absent: %v %v", err, ok)
	}
	if !strings.Contains(log.String(), "checkout ready") {
		t.Fatalf("log: %s", log.String())
	}
}

func TestPublishAccounts(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"README.md": "seed\n", "data/accounts/GA.json": "old\n", "data/accounts/GB.json": "keep\n"})
	var log bytes.Buffer
	repo, checkout, data := open(t, bare, nil, "", &log)
	plan := &testPlan{
		module:  "accounts",
		message: "accounts: snapshot 2026-11-29",
		files: map[string][]byte{
			"accounts/GA.json":   []byte("[\n{\"a\":1}\n]\n"),
			"accounts/GB.json":   []byte("keep\n"), // identical to the remote: must not be in the commit
			"accounts/meta.json": []byte("{\"date\":\"2026-11-29\"}\n"),
		},
	}
	status, err := repo.Commit(context.Background(), plan, false)
	if err != nil || status != store.StatusPublished {
		t.Fatalf("status=%v err=%v", status, err)
	}
	if l := testutil.BareLog(t, bare); len(l) != 2 || l[0] != "accounts: snapshot 2026-11-29" {
		t.Fatalf("log: %v", l)
	}
	if s, _ := testutil.BareShow(t, bare, "data/accounts/GA.json"); s != "[\n{\"a\":1}\n]\n" {
		t.Fatalf("GA.json: %q", s)
	}
	if s, _ := testutil.BareShow(t, bare, "data/accounts/meta.json"); s != "{\"date\":\"2026-11-29\"}\n" {
		t.Fatalf("meta.json: %q", s)
	}
	if s, _ := testutil.BareShow(t, bare, "README.md"); s != "seed\n" {
		t.Fatalf("README must be untouched: %q", s)
	}
	// only the changed files are part of the commit
	stat := testutil.Git(t, bare, "--git-dir="+bare, "show", "--stat", "--format=", "main")
	if strings.Contains(stat, "GB.json") || strings.Contains(stat, "README") || !strings.Contains(stat, "GA.json") || !strings.Contains(stat, "meta.json") {
		t.Fatalf("commit contents: %s", stat)
	}
	author := testutil.Git(t, bare, "--git-dir="+bare, "log", "-1", "--format=%an <%ae>", "main")
	if author != "Test User <test@example.com>" {
		t.Fatalf("author: %s", author)
	}
	// the work tree of the dedicated checkout is fast-forwarded for convenience
	if b, err := os.ReadFile(filepath.Join(data, "accounts", "GA.json")); err != nil || string(b) != "[\n{\"a\":1}\n]\n" {
		t.Fatalf("work tree not updated: %v %q", err, b)
	}
	if !strings.Contains(log.String(), "published") {
		t.Fatalf("log: %s", log.String())
	}
	_ = checkout
}

func TestNoChangesWhenIdentical(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"data/trades/meta.json": "{\"date\":\"2026-11-29\"}\n"})
	var log bytes.Buffer
	repo, _, _ := open(t, bare, nil, "", &log)
	plan := &testPlan{module: "trades", message: "trades: update 2026-11-29", files: map[string][]byte{"trades/meta.json": []byte("{\"date\":\"2026-11-29\"}\n")}}
	status, err := repo.Commit(context.Background(), plan, false)
	if err != nil || status != store.StatusNoChange {
		t.Fatalf("status=%v err=%v", status, err)
	}
	if l := testutil.BareLog(t, bare); len(l) != 1 {
		t.Fatalf("no commit expected: %v", l)
	}
}

func TestNonFastForwardReappliesOnCurrentState(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"data/trades/MTL-EURMTL/15m/2026-11.json": "[1]\n", "data/accounts/meta.json": "{\"date\":\"2026-11-28\"}\n"})
	var log bytes.Buffer
	repo, _, _ := open(t, bare, nil, "secret-token-123", &log)
	plan := &testPlan{module: "trades", message: "trades: update 2026-11-29"}
	plan.build = func(r store.Reader) (map[string][]byte, error) {
		existing, _, _ := r.ReadFile("trades/MTL-EURMTL/15m/2026-11.json")
		if plan.calls == 1 {
			// A competing collector publishes while we were collecting.
			pushCompeting(t, bare, map[string]string{
				"data/trades/MTL-EURMTL/15m/2026-11.json": "[1,2]\n",
				"data/accounts/meta.json":                 "{\"date\":\"2026-11-29\"}\n",
			})
			// we built on top of the old state
			return map[string][]byte{"trades/MTL-EURMTL/15m/2026-11.json": []byte("[1,5]\n")}, nil
		}
		// Second attempt: merge our record into the current remote data.
		base := bytes.TrimSuffix(bytes.TrimSpace(existing), []byte("]"))
		return map[string][]byte{"trades/MTL-EURMTL/15m/2026-11.json": append(base, []byte(",5]\n")...)}, nil
	}
	status, err := repo.Commit(context.Background(), plan, false)
	if err != nil || status != store.StatusPublished {
		t.Fatalf("status=%v err=%v log=%s", status, err, log.String())
	}
	if plan.calls != 2 {
		t.Fatalf("Build must be called once per attempt: %d", plan.calls)
	}
	if s, _ := testutil.BareShow(t, bare, "data/trades/MTL-EURMTL/15m/2026-11.json"); s != "[1,2,5]\n" {
		t.Fatalf("merged file: %q", s)
	}
	if s, _ := testutil.BareShow(t, bare, "data/accounts/meta.json"); s != "{\"date\":\"2026-11-29\"}\n" {
		t.Fatalf("competing commit must be preserved: %q", s)
	}
	l := testutil.BareLog(t, bare)
	if len(l) != 3 || l[0] != "trades: update 2026-11-29" {
		t.Fatalf("log: %v", l)
	}
	if !strings.Contains(log.String(), "re-applying") {
		t.Fatalf("log: %s", log.String())
	}
	// The token never reaches git configuration, the remote URL or the logs.
	if strings.Contains(log.String(), "secret-token-123") {
		t.Fatalf("token leaked into logs: %s", log.String())
	}
	var cfg bytes.Buffer
	repo2, checkout, _ := open(t, bare, nil, "secret-token-123", &cfg)
	b, _ := os.ReadFile(filepath.Join(checkout, ".git", "config"))
	if strings.Contains(string(b), "secret-token-123") || strings.Contains(cfg.String(), "secret-token-123") {
		t.Fatalf("token leaked into git config: %s %s", b, cfg.String())
	}
	if url := testutil.Git(t, checkout, "remote", "get-url", "origin"); url != "file://"+bare {
		t.Fatalf("remote url: %s", url)
	}
	_ = repo2
}

func pushCompeting(t *testing.T, bare string, files map[string]string) {
	t.Helper()
	dir := t.TempDir()
	testutil.Git(t, dir, "clone", "-q", "--branch", "main", "file://"+bare, dir)
	for path, content := range files {
		full := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		testutil.Git(t, dir, "add", path)
	}
	testutil.Git(t, dir, "commit", "-m", "competing collector")
	testutil.Git(t, dir, "push", "-q", "origin", "main")
}

func TestSkipsWhenAnotherCollectorPublishedFirst(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"data/accounts/meta.json": "{\"date\":\"2026-11-28\"}\n"})
	var log bytes.Buffer
	repo, _, _ := open(t, bare, nil, "", &log)
	plan := &testPlan{module: "accounts", message: "accounts: snapshot 2026-11-29"}
	plan.fresh = func(r store.Reader) (bool, string, error) {
		b, ok, _ := r.ReadFile("accounts/meta.json")
		if ok && strings.Contains(string(b), "2026-11-29") {
			return true, "snapshot for 2026-11-29 already exists", nil
		}
		return false, "", nil
	}
	plan.build = func(r store.Reader) (map[string][]byte, error) {
		pushCompeting(t, bare, map[string]string{"data/accounts/meta.json": "{\"date\":\"2026-11-29\"}\n", "data/accounts/GA.json": "[theirs]\n"})
		return map[string][]byte{"accounts/meta.json": []byte("{\"date\":\"2026-11-29\"}\n"), "accounts/GA.json": []byte("[ours]\n")}, nil
	}
	status, err := repo.Commit(context.Background(), plan, false)
	if err != nil || status != store.StatusSkipped {
		t.Fatalf("status=%v err=%v", status, err)
	}
	if plan.calls != 1 {
		t.Fatalf("Build calls: %d", plan.calls)
	}
	if s, _ := testutil.BareShow(t, bare, "data/accounts/GA.json"); s != "[theirs]\n" {
		t.Fatalf("the other collector's snapshot must not be replaced: %q", s)
	}
	if l := testutil.BareLog(t, bare); len(l) != 2 {
		t.Fatalf("no commit of ours expected: %v", l)
	}
	if !strings.Contains(log.String(), "already published by another collector") {
		t.Fatalf("log: %s", log.String())
	}
}

func TestGiveUpAfterRejectedAttempts(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"data/accounts/meta.json": "{\"date\":\"2026-11-28\"}\n"})
	var log bytes.Buffer
	repo, _, _ := open(t, bare, nil, "", &log)
	plan := &testPlan{module: "accounts", message: "accounts: snapshot 2026-11-29"}
	n := 0
	plan.build = func(r store.Reader) (map[string][]byte, error) {
		n++
		pushCompeting(t, bare, map[string]string{"data/accounts/meta.json": fmt.Sprintf("{\"date\":\"2026-11-28\",\"n\":%d}\n", n)})
		return map[string][]byte{"accounts/meta.json": []byte("{\"date\":\"2026-11-29\"}\n")}, nil
	}
	_, err := repo.Commit(context.Background(), plan, false)
	if err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("err: %v", err)
	}
	if plan.calls != MaxPublishAttempts {
		t.Fatalf("attempts: %d", plan.calls)
	}
	if l := testutil.BareLog(t, bare); len(l) != MaxPublishAttempts+1 {
		t.Fatalf("the rejected commits must not be on the remote: %v", l)
	}
}

func TestLimitsAndErrors(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"README.md": "seed\n"})
	var log bytes.Buffer
	repo, checkout, data := open(t, bare, nil, "", &log)
	repo.cfg.Limits = config.Limits{WarnBytes: 5, MaxBytes: 10}
	plan := &testPlan{module: "accounts", message: "accounts: snapshot 2026-11-29", files: map[string][]byte{"accounts/GA.json": []byte("0123456789ABC")}}
	if _, err := repo.Commit(context.Background(), plan, false); err == nil || !strings.Contains(err.Error(), "exceeds the limit") {
		t.Fatalf("err: %v", err)
	}
	if l := testutil.BareLog(t, bare); len(l) != 1 {
		t.Fatalf("nothing must be pushed: %v", l)
	}
	if !strings.Contains(log.String(), "file is large") {
		t.Fatalf("warn log expected: %s", log.String())
	}

	// A checkout whose origin is another repository is refused.
	if _, err := Open(context.Background(), Config{Repository: "file:///other/repo.git", Branch: "main", CheckoutDir: checkout, DataDir: data}, "", "", logger(&log)); err == nil || !strings.Contains(err.Error(), "has origin") {
		t.Fatalf("mismatched origin: %v", err)
	}
	// data_dir outside of the checkout is refused
	if _, err := Open(context.Background(), Config{Repository: "file://" + bare, Branch: "main", CheckoutDir: checkout, DataDir: t.TempDir()}, "", "", logger(&log)); err == nil || !strings.Contains(err.Error(), "outside") {
		t.Fatalf("data dir outside: %v", err)
	}
	// missing branch
	if _, err := Open(context.Background(), Config{Repository: "file://" + bare, Branch: "nope", CheckoutDir: filepath.Join(t.TempDir(), "x"), DataDir: data}, "", "", logger(&log)); err == nil {
		t.Fatal("expected clone failure for a missing branch")
	}
}

func TestWorkTreeWithLocalChangesIsNotTouched(t *testing.T) {
	bare := testutil.NewBareRepo(t, map[string]string{"data/accounts/GA.json": "old\n"})
	var log bytes.Buffer
	repo, _, data := open(t, bare, nil, "", &log)
	if err := os.WriteFile(filepath.Join(data, "accounts", "GA.json"), []byte("local edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &testPlan{module: "accounts", message: "accounts: snapshot 2026-11-29", files: map[string][]byte{"accounts/GA.json": []byte("new\n")}}
	if _, err := repo.Commit(context.Background(), plan, false); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(data, "accounts", "GA.json"))
	if string(b) != "local edit\n" {
		t.Fatalf("user changes must not be overwritten: %q", b)
	}
	if s, _ := testutil.BareShow(t, bare, "data/accounts/GA.json"); s != "new\n" {
		t.Fatalf("remote: %q", s)
	}
}

func TestIsRejected(t *testing.T) {
	for _, s := range []string{"! [rejected] abc -> main (non-fast-forward)", "error: failed to push some refs (fetch first)", "stale info"} {
		if !isRejected(errors.New(s)) {
			t.Fatalf("must be rejected: %s", s)
		}
	}
	if isRejected(errors.New("fatal: unable to access")) || isRejected(nil) {
		t.Fatal("false positive")
	}
}
