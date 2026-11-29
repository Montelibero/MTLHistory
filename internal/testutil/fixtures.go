// Package testutil provides local fixtures for tests: a fake Horizon server
// and temporary git repositories. Tests never depend on the public network.
package testutil

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const (
	// Issuer is a syntactically valid issuer address for fixtures.
	Issuer = "GACKTN5DAZGWXRWB2WLM6OPBDHAMT6SJNGLJZPQMEZBUR4JUGBX2UK7V"
	// PublicPassphrase is the Stellar public network passphrase.
	PublicPassphrase = "Public Global Stellar Network ; September 2015"
)

// Address builds a syntactically valid account address from a two-letter
// prefix and a number. Numbers map monotonically to the lexicographic order
// of the addresses.
func Address(prefix string, n int) string {
	if len(prefix) != 2 {
		panic("prefix must be 2 characters")
	}
	digits := "234567"
	var b [54]byte
	for i := 53; i >= 0; i-- {
		b[i] = digits[n%6]
		n /= 6
	}
	return prefix + string(b[:])
}

// AccountJSON renders an account record in Horizon-like shape. extra is
// appended as raw JSON members (starting with a comma) to add unknown fields.
func AccountJSON(id, balances, extra string) string {
	return `{"_links":{"self":{"href":"https://h/accounts/` + id + `"},"transactions":{"href":"https://h/accounts/` + id + `/transactions"}},"id":"` + id + `","account_id":"` + id + `","sequence":"123456789012345","subentry_count":1,"last_modified_ledger":53000000,"last_modified_time":"2026-11-01T00:00:00Z","thresholds":{"low_threshold":0,"med_threshold":0,"high_threshold":0},"flags":{"auth_required":false,"auth_revocable":false},"balances":[` + balances + `],"signers":[{"public_key":"` + id + `","weight":1,"key":"` + id + `","type":"ed25519_public_key"}],"data":{},"paging_token":"` + id + `"` + extra + `}`
}

// Trustline renders a balance entry for an asset.
func Trustline(code, balance string) string {
	return `{"balance":"` + balance + `","limit":"922337203685.4775807","asset_type":"credit_alphanum4","asset_code":"` + code + `","asset_issuer":"` + Issuer + `"}`
}

// NativeBalance renders the native balance entry.
func NativeBalance(balance string) string {
	return `{"balance":"` + balance + `","asset_type":"native"}`
}

// AggJSON renders a trade aggregation. timestamp is written as a string like
// Horizon 30.x does; extra adds unknown members (starting with a comma).
func AggJSON(ts int64, count int, baseVol, extra string) string {
	return `{"timestamp":"` + strconv.FormatInt(ts, 10) + `","trade_count":"` + strconv.Itoa(count) + `","base_volume":"` + baseVol + `","counter_volume":"1.0000000","avg":"0.5000000","high":"0.5000000","high_r":{"n":"1","d":"2"},"low":"0.5000000","low_r":{"n":"1","d":"2"},"open":"0.5000000","open_r":{"n":"1","d":"2"},"close":"0.5000000","close_r":{"n":"1","d":"2"}` + extra + `}`
}

// Agg is one aggregation of a pair.
type Agg struct {
	TS  int64
	Raw string
}

// HorizonFake is a minimal in-process Horizon.
type HorizonFake struct {
	URL        string
	Passphrase string
	Ledger     int
	// Accounts maps "CODE:ISSUER" to account records; they are served sorted by account_id.
	Accounts map[string][]string
	// Aggregations maps "BASE/COUNTER" (short names) to aggregations served sorted by timestamp.
	Aggregations map[string][]Agg
	// BareArray serves /trade_aggregations as a bare JSON array (older Horizon).
	BareArray bool
	// IgnoreCursor makes /accounts return the first page regardless of cursor (broken server).
	IgnoreCursor bool
	// IgnoreStartTime makes /trade_aggregations ignore start_time (broken server).
	IgnoreStartTime bool
	// Hook is called before serving every request. A non-zero status aborts the
	// request with that status and headers; the second return value makes the
	// handler sleep before answering.
	Hook func(req *http.Request, n int) (int, map[string]string, func())

	srv     *httptest.Server
	mu      sync.Mutex
	Serial  int
	Cursors []string
	Starts  []string
}

// NewHorizonFake starts a server that is closed when the test ends.
func NewHorizonFake(t *testing.T) *HorizonFake {
	t.Helper()
	h := &HorizonFake{
		Passphrase:   PublicPassphrase,
		Ledger:       65740470,
		Accounts:     map[string][]string{},
		Aggregations: map[string][]Agg{},
	}
	h.srv = httptest.NewServer(http.HandlerFunc(h.serve))
	t.Cleanup(h.srv.Close)
	h.URL = h.srv.URL
	return h
}

// Host returns the host:port of the fake.
func (h *HorizonFake) Host() string { return strings.TrimPrefix(h.URL, "http://") }

// Requests returns the number of requests received so far.
func (h *HorizonFake) Requests() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.Serial
}

func (h *HorizonFake) serve(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	h.Serial++
	n := h.Serial
	h.mu.Unlock()
	if h.Hook != nil {
		if status, hdr, after := h.Hook(r, n); status != 0 {
			for k, v := range hdr {
				w.Header().Set(k, v)
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"error":"injected"}`))
			return
		} else if after != nil {
			after()
		}
	}
	w.Header().Set("Content-Type", "application/hal+json; charset=utf-8")
	switch r.URL.Path {
	case "/":
		fmt.Fprintf(w, `{"_links":{},"horizon_version":"30.0.1-test","core_version":"stellar-core 30.0.0","history_latest_ledger":%d,"network_passphrase":%q}`, h.Ledger, h.Passphrase)
	case "/accounts":
		h.serveAccounts(w, r)
	case "/trade_aggregations":
		h.serveAggregations(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *HorizonFake) serveAccounts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	asset := q.Get("asset")
	limit, _ := strconv.Atoi(q.Get("limit"))
	cursor := q.Get("cursor")
	h.mu.Lock()
	h.Cursors = append(h.Cursors, asset+"|"+cursor)
	h.mu.Unlock()
	recs := h.Accounts[asset]
	sorted := append([]string(nil), recs...)
	sort.Slice(sorted, func(i, j int) bool { return idOf(sorted[i]) < idOf(sorted[j]) })
	start := 0
	if cursor != "" && !h.IgnoreCursor {
		for start < len(sorted) && idOf(sorted[start]) <= cursor {
			start++
		}
	}
	end := len(sorted)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	page := sorted[start:end]
	h.writePage(w, r, page, "asset="+asset+"&cursor="+cursor)
}

func (h *HorizonFake) serveAggregations(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	key := q.Get("base_asset_code") + "/" + q.Get("counter_asset_code")
	if q.Get("base_asset_type") == "native" {
		key = "XLM/" + q.Get("counter_asset_code")
	}
	start, _ := strconv.ParseInt(q.Get("start_time"), 10, 64)
	end, _ := strconv.ParseInt(q.Get("end_time"), 10, 64)
	if end == 0 {
		end = 1 << 62
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	h.mu.Lock()
	h.Starts = append(h.Starts, fmt.Sprintf("%s|%d", key, start))
	h.mu.Unlock()
	if h.IgnoreStartTime && len(h.Starts) > 1 {
		start = 0
	}
	sorted := append([]Agg(nil), h.Aggregations[key]...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].TS < sorted[j].TS })
	var page []string
	for _, a := range sorted {
		if a.TS >= start && a.TS < end {
			page = append(page, a.Raw)
		}
	}
	if limit > 0 && len(page) > limit {
		page = page[:limit]
	}
	if h.BareArray {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[" + strings.Join(page, ",") + "]"))
		return
	}
	h.writePage(w, r, page, "pair="+key)
}

func (h *HorizonFake) writePage(w http.ResponseWriter, r *http.Request, page []string, self string) {
	next := "https://h" + r.URL.Path + "?" + self + "&limit=200&order=asc"
	fmt.Fprintf(w, `{"_links":{"self":{"href":"https://h%s?%s"},"next":{"href":"%s"}},"_embedded":{"records":[%s]}}`, r.URL.Path, self, next, strings.Join(page, ","))
}

func idOf(raw string) string {
	const key = `"account_id":"`
	i := strings.Index(raw, key)
	if i < 0 {
		return ""
	}
	rest := raw[i+len(key):]
	return rest[:strings.Index(rest, `"`)]
}

// Git runs a git command in dir and returns trimmed stdout.
func Git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	full := append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "init.defaultBranch=main"}, args...)
	cmd := exec.Command("git", full...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// NewBareRepo creates a bare repository with one commit on main containing
// the given files, and returns its path (usable as a repository URL).
func NewBareRepo(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	bare := filepath.Join(root, "remote.git")
	work := filepath.Join(root, "seed")
	Git(t, root, "init", "--bare", "-b", "main", bare)
	Git(t, root, "init", "-b", "main", work)
	for path, content := range files {
		full := filepath.Join(work, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		Git(t, work, "add", path)
	}
	Git(t, work, "commit", "-m", "seed")
	Git(t, work, "push", "-q", bare, "main")
	os.RemoveAll(work)
	return bare
}

// BareShow returns the content of a path at the tip of main in a bare repo.
func BareShow(t *testing.T, bare, path string) (string, bool) {
	t.Helper()
	cmd := exec.Command("git", "--git-dir="+bare, "show", "main:"+path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", false
	}
	return string(out), true
}

// BareLog returns the one-line log of main in a bare repo (newest first).
func BareLog(t *testing.T, bare string) []string {
	t.Helper()
	out := Git(t, bare, "--git-dir="+bare, "log", "--format=%s", "main")
	if out == "" {
		return nil
	}
	return strings.Split(out, "\n")
}
