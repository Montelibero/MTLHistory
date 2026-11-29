package horizon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Montelibero/MTLHistory/internal/asset"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

type collectSink struct {
	records []json.RawMessage
	resets  int
}

func (s *collectSink) Reset() { s.records = nil; s.resets++ }
func (s *collectSink) Add(recs []json.RawMessage) error {
	s.records = append(s.records, recs...)
	return nil
}

func ids(s *collectSink) []string {
	var out []string
	for _, r := range s.records {
		var h struct {
			ID string `json:"account_id"`
		}
		_ = json.Unmarshal(r, &h)
		out = append(out, h.ID)
	}
	return out
}

func fastOptions(pageSize int) Options {
	o := DefaultOptions()
	o.PageSize = pageSize
	o.Backoff = 5 * time.Millisecond
	o.MaxRetryAfter = 50 * time.Millisecond
	o.Timeout = 2 * time.Second
	return o
}

func logger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func client(t *testing.T, opts Options, fakes ...*testutil.HorizonFake) *Client {
	t.Helper()
	srcs := make([]Source, 0, len(fakes))
	for _, f := range fakes {
		src, err := NewSource(f.URL, "", false)
		if err != nil {
			t.Fatal(err)
		}
		srcs = append(srcs, src)
	}
	return NewClient(srcs, opts, logger())
}

func accountsRequest(a asset.Asset) Request {
	return Request{Path: "/accounts", Params: url.Values{"asset": {a.String()}}, Pager: &CursorPager{}}
}

var mtl = asset.Credit("MTL", testutil.Issuer)

func TestPaginationWithCursor(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Accounts[mtl.String()] = []string{
		testutil.AccountJSON(testutil.Address("GA", 1), "[]", ""),
		testutil.AccountJSON(testutil.Address("GA", 3), "[]", ""),
		testutil.AccountJSON(testutil.Address("GB", 2), "[]", ""),
		testutil.AccountJSON(testutil.Address("GC", 9), "[]", ""),
		testutil.AccountJSON(testutil.Address("GD", 5), "[]", ""),
	}
	c := client(t, fastOptions(2), f)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	want := []string{testutil.Address("GA", 1), testutil.Address("GA", 3), testutil.Address("GB", 2), testutil.Address("GC", 9), testutil.Address("GD", 5)}
	if got := ids(s); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("records: %v", got)
	}
	// three pages: "", cursor after 2nd, cursor after 4th; the last page is short so no 4th request
	if len(f.Cursors) != 3 || f.Cursors[0] != mtl.String()+"|" || !strings.HasSuffix(f.Cursors[1], "|"+testutil.Address("GA", 3)) || !strings.HasSuffix(f.Cursors[2], "|"+testutil.Address("GC", 9)) {
		t.Fatalf("cursors: %v", f.Cursors)
	}
	st := c.Stats()
	if st.Pages != 3 || st.Requests != 4 || st.Retries != 0 || st.Switches != 0 || len(st.Used) != 1 {
		t.Fatalf("stats: %+v", st)
	}
	if c.Stats().Used[0] != strings.TrimPrefix(f.URL, "http://") {
		t.Fatalf("label: %v", st.Used)
	}
}

func TestExactMultipleOfPageSizeRequestsOneMorePage(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Accounts[mtl.String()] = []string{
		testutil.AccountJSON(testutil.Address("GA", 1), "[]", ""),
		testutil.AccountJSON(testutil.Address("GA", 2), "[]", ""),
	}
	c := client(t, fastOptions(2), f)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if len(s.records) != 2 || len(f.Cursors) != 2 {
		t.Fatalf("records %d cursors %v", len(s.records), f.Cursors)
	}
}

func TestRetryOn429HonoursRetryAfter(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 1), "[]", "")}
	f.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" && n == 2 { // n==1 is the root document
			return http.StatusTooManyRequests, map[string]string{"Retry-After": "1"}, nil
		}
		return 0, nil, nil
	}
	o := fastOptions(2)
	o.Attempts = 2
	o.MaxRetryAfter = 3 * time.Second
	c := client(t, o, f)
	s := &collectSink{}
	start := time.Now()
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < time.Second {
		t.Fatalf("Retry-After was not honoured: waited %v", d)
	}
	if st := c.Stats(); st.Retries != 1 || len(s.records) != 1 {
		t.Fatalf("stats %+v records %d", st, len(s.records))
	}
}

func TestRetryOn5xxThenSuccessAndExhaustion(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 1), "[]", "")}
	fail := 2
	f.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" && n-1 <= fail {
			return http.StatusInternalServerError, nil, nil
		}
		return 0, nil, nil
	}
	o := fastOptions(2)
	o.Attempts = 3
	c := client(t, o, f)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if st := c.Stats(); st.Retries != 2 {
		t.Fatalf("stats %+v", st)
	}

	// exhaustion: every attempt fails -> error naming the path, no records
	f2 := testutil.NewHorizonFake(t)
	f2.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 1), "[]", "")}
	f2.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" {
			return http.StatusServiceUnavailable, nil, nil
		}
		return 0, nil, nil
	}
	o2 := fastOptions(2)
	o2.Attempts = 3
	c2 := client(t, o2, f2)
	s2 := &collectSink{}
	err := c2.FetchAll(context.Background(), accountsRequest(mtl), s2)
	if err == nil || !strings.Contains(err.Error(), "all 1 horizon sources failed for /accounts") || !strings.Contains(err.Error(), "503") {
		t.Fatalf("err: %v", err)
	}
	if st := c2.Stats(); st.Retries != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestNonRetryableStatusIsNotRetried(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" {
			return http.StatusBadRequest, nil, nil
		}
		return 0, nil, nil
	}
	c := client(t, fastOptions(2), f)
	err := c.FetchAll(context.Background(), accountsRequest(mtl), &collectSink{})
	if err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("err: %v", err)
	}
	if st := c.Stats(); st.Retries != 0 || st.Requests != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestTimeoutSwitchesSourceAndRestartsItem(t *testing.T) {
	slow := testutil.NewHorizonFake(t)
	slow.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 1), "[]", `,"from":"slow"`)}
	slow.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" {
			return 0, nil, func() { time.Sleep(300 * time.Millisecond) }
		}
		return 0, nil, nil
	}
	good := testutil.NewHorizonFake(t)
	good.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 2), "[]", `,"from":"good"`)}
	o := fastOptions(2)
	o.Timeout = 50 * time.Millisecond
	o.Attempts = 2
	c := client(t, o, slow, good)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if len(s.records) != 1 || !strings.Contains(string(s.records[0]), `"from":"good"`) {
		t.Fatalf("records: %s", s.records)
	}
	if st := c.Stats(); st.Switches != 1 || st.Retries != 1 {
		t.Fatalf("stats %+v", st)
	}
	// the second item starts from the source that last succeeded (good) and does not touch the slow one
	s2 := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s2); err != nil {
		t.Fatal(err)
	}
	if st := c.Stats(); st.Switches != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestPartialPagesAreNotMixedWhenSwitching(t *testing.T) {
	flaky := testutil.NewHorizonFake(t)
	flaky.Accounts[mtl.String()] = []string{
		testutil.AccountJSON(testutil.Address("GA", 1), "[]", `,"from":"flaky"`),
		testutil.AccountJSON(testutil.Address("GA", 2), "[]", `,"from":"flaky"`),
		testutil.AccountJSON(testutil.Address("GA", 3), "[]", `,"from":"flaky"`),
	}
	var accountsHits int
	flaky.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" {
			accountsHits++
			if accountsHits >= 2 {
				return http.StatusBadGateway, nil, nil
			}
		}
		return 0, nil, nil
	}
	good := testutil.NewHorizonFake(t)
	good.Accounts[mtl.String()] = []string{
		testutil.AccountJSON(testutil.Address("GA", 1), "[]", `,"from":"good"`),
		testutil.AccountJSON(testutil.Address("GA", 2), "[]", `,"from":"good"`),
		testutil.AccountJSON(testutil.Address("GA", 3), "[]", `,"from":"good"`),
	}
	c := client(t, fastOptions(2), flaky, good)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if len(s.records) != 3 || strings.Contains(string(s.records[0]), "flaky") || s.resets != 2 {
		t.Fatalf("records mixed: %s resets=%d", s.records, s.resets)
	}
	for _, r := range s.records {
		if !strings.Contains(string(r), `"from":"good"`) {
			t.Fatalf("record from the wrong source: %s", r)
		}
	}
}

func TestRepeatingCursorIsDetected(t *testing.T) {
	broken := testutil.NewHorizonFake(t)
	broken.IgnoreCursor = true
	for i := 1; i <= 3; i++ {
		broken.Accounts[mtl.String()] = append(broken.Accounts[mtl.String()], testutil.AccountJSON(testutil.Address("GA", i), "[]", `,"from":"broken"`))
	}
	good := testutil.NewHorizonFake(t)
	good.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GB", 7), "[]", `,"from":"good"`)}
	c := client(t, fastOptions(2), broken, good)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if len(s.records) != 1 || !strings.Contains(string(s.records[0]), `"from":"good"`) {
		t.Fatalf("records: %s", s.records)
	}
	if len(broken.Cursors) != 2 {
		t.Fatalf("broken server should have been abandoned after the repeated cursor: %v", broken.Cursors)
	}
	// alone it must fail
	c1 := client(t, fastOptions(2), broken)
	err := c1.FetchAll(context.Background(), accountsRequest(mtl), &collectSink{})
	if err == nil || !strings.Contains(err.Error(), "repeating cursor") {
		t.Fatalf("err: %v", err)
	}
}

func TestMaxPagesGuard(t *testing.T) {
	// A server whose cursor always advances but never terminates must be cut off.
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"network_passphrase":%q}`, PublicNetworkPassphrase)
			return
		}
		n++
		w.Header().Set("Content-Type", "application/hal+json")
		var recs []string
		for i := 0; i < 2; i++ {
			recs = append(recs, fmt.Sprintf(`{"account_id":%q,"paging_token":%q}`, testutil.Address("GA", n*10+i), testutil.Address("GA", n*10+i)))
		}
		fmt.Fprintf(w, `{"_embedded":{"records":[%s]}}`, strings.Join(recs, ","))
	}))
	defer srv.Close()
	src, _ := NewSource(srv.URL, "", false)
	o := fastOptions(2)
	o.MaxPages = 3
	c := NewClient([]Source{src}, o, logger())
	err := c.FetchAll(context.Background(), accountsRequest(mtl), &collectSink{})
	if err == nil || !strings.Contains(err.Error(), "more than 3 pages") {
		t.Fatalf("err: %v", err)
	}
	if n != 3 {
		t.Fatalf("requests: %d", n)
	}
}

func TestNetworkPassphraseIsVerified(t *testing.T) {
	testnet := testutil.NewHorizonFake(t)
	testnet.Passphrase = "Test SDF Network ; September 2015"
	testnet.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 1), "[]", "")}
	good := testutil.NewHorizonFake(t)
	good.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 2), "[]", "")}
	c := client(t, fastOptions(2), testnet, good)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if ids(s)[0] != testutil.Address("GA", 2) || len(testnet.Cursors) != 0 {
		t.Fatalf("testnet source must not be used for data: %v %v", ids(s), testnet.Cursors)
	}
	if st := c.Stats(); st.Switches != 1 {
		t.Fatalf("stats %+v", st)
	}
	if err := c.CheckNetwork(context.Background(), 0); err == nil || !strings.Contains(err.Error(), "not on the public Stellar network") {
		t.Fatalf("err: %v", err)
	}
	// all sources wrong -> error, no requests beyond root documents
	c2 := client(t, fastOptions(2), testnet)
	err := c2.FetchAll(context.Background(), accountsRequest(mtl), &collectSink{})
	if err == nil || !strings.Contains(err.Error(), "public Stellar network") {
		t.Fatalf("err: %v", err)
	}
	if len(testnet.Cursors) != 0 {
		t.Fatalf("accounts must not be fetched: %v", testnet.Cursors)
	}
}

func TestCrossHostRedirectRefused(t *testing.T) {
	redirector := testutil.NewHorizonFake(t)
	target := testutil.NewHorizonFake(t)
	target.Accounts[mtl.String()] = []string{testutil.AccountJSON(testutil.Address("GA", 1), "[]", "")}
	redirector.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" {
			// the client must not follow this to another host
			return http.StatusFound, map[string]string{"Location": target.URL + r.URL.Path + "?" + r.URL.RawQuery}, nil
		}
		return 0, nil, nil
	}
	c := client(t, fastOptions(2), redirector, target)
	s := &collectSink{}
	if err := c.FetchAll(context.Background(), accountsRequest(mtl), s); err != nil {
		t.Fatal(err)
	}
	if st := c.Stats(); st.Switches != 1 || len(s.records) != 1 {
		t.Fatalf("stats %+v records %d", st, len(s.records))
	}
	// the redirect was refused: the target saw the request exactly once (direct), not via the redirect
	if got := len(target.Cursors); got != 1 { // network check root is not counted in Cursors; 1 direct page + ... check below
		_ = got
	}
	if len(target.Cursors) != 1 {
		t.Fatalf("target account requests: %v", target.Cursors)
	}
}

func TestStartTimePager(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	var aggs []testutil.Agg
	base := int64(1761955200000) // 2025-11-01T00:00:00Z, a multiple of 900000
	for i := 0; i < 5; i++ {
		ts := base + int64(i)*900000
		aggs = append(aggs, testutil.Agg{TS: ts, Raw: testutil.AggJSON(ts, i+1, fmt.Sprintf("%d.5", i), "")})
	}
	f.Aggregations["MTL/EURMTL"] = aggs
	pair := asset.Credit("MTL", testutil.Issuer)
	counter := asset.Credit("EURMTL", testutil.Issuer)
	params := url.Values{}
	pair.SetParams("base", params)
	counter.SetParams("counter", params)
	params.Set("resolution", "900000")
	start := time.UnixMilli(base).UTC()
	end := start.Add(24 * time.Hour)
	params.Set("start_time", fmt.Sprint(base))
	params.Set("end_time", fmt.Sprint(end.UnixMilli()))
	c := client(t, fastOptions(2), f)
	s := &collectSink{}
	req := Request{Path: "/trade_aggregations", Params: params, Pager: NewStartTimePager(15*time.Minute, end)}
	if err := c.FetchAll(context.Background(), req, s); err != nil {
		t.Fatal(err)
	}
	if len(s.records) != 5 || len(f.Starts) != 3 {
		t.Fatalf("records %d starts %v", len(s.records), f.Starts)
	}
	wantStarts := []int64{base, base + 2*900000, base + 4*900000}
	for i, w := range wantStarts {
		if got := f.Starts[i]; got != fmt.Sprintf("MTL/EURMTL|%d", w) {
			t.Fatalf("starts: %v", f.Starts)
		}
	}
	ts, _ := Timestamp(s.records[0])
	if ts != base {
		t.Fatalf("first timestamp %d", ts)
	}

	// bare array responses (older Horizon) are accepted too
	f.BareArray = true
	s2 := &collectSink{}
	if err := c.FetchAll(context.Background(), Request{Path: "/trade_aggregations", Params: params, Pager: NewStartTimePager(15*time.Minute, end)}, s2); err != nil {
		t.Fatal(err)
	}
	if len(s2.records) != 5 {
		t.Fatalf("bare array records %d", len(s2.records))
	}
}

func TestStartTimePagerNoProgress(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	var aggs []testutil.Agg
	base := int64(1761955200000)
	for i := 0; i < 5; i++ {
		ts := base + int64(i)*900000
		aggs = append(aggs, testutil.Agg{TS: ts, Raw: testutil.AggJSON(ts, 1, "1", "")})
	}
	f.Aggregations["MTL/EURMTL"] = aggs
	f.IgnoreStartTime = true
	params := url.Values{"base_asset_type": {"credit_alphanum4"}, "base_asset_code": {"MTL"}, "base_asset_issuer": {testutil.Issuer},
		"counter_asset_type": {"credit_alphanum12"}, "counter_asset_code": {"EURMTL"}, "counter_asset_issuer": {testutil.Issuer},
		"resolution": {"900000"}, "start_time": {fmt.Sprint(base)}, "end_time": {fmt.Sprint(base + 86400000)}}
	end := time.UnixMilli(base + 86400000).UTC()
	c := client(t, fastOptions(2), f)
	err := c.FetchAll(context.Background(), Request{Path: "/trade_aggregations", Params: params, Pager: NewStartTimePager(15*time.Minute, end)}, &collectSink{})
	if err == nil || !strings.Contains(err.Error(), "no progress") {
		t.Fatalf("err: %v", err)
	}
}

func TestTimestamp(t *testing.T) {
	if ts, err := Timestamp(json.RawMessage(`{"timestamp":"1760767200000"}`)); err != nil || ts != 1760767200000 {
		t.Fatalf("string: %d %v", ts, err)
	}
	if ts, err := Timestamp(json.RawMessage(`{"timestamp":1760767200000}`)); err != nil || ts != 1760767200000 {
		t.Fatalf("number: %d %v", ts, err)
	}
	if _, err := Timestamp(json.RawMessage(`{"timestamp":"abc"}`)); err == nil {
		t.Fatal("expected error")
	}
	if _, err := Timestamp(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error for missing timestamp")
	}
}

func TestParsePage(t *testing.T) {
	recs, err := ParsePage([]byte(`{"_links":{},"_embedded":{"records":[{"a":1},{"b":2}]}}`))
	if err != nil || len(recs) != 2 || string(recs[1]) != `{"b":2}` {
		t.Fatalf("embedded: %v %v", recs, err)
	}
	recs, err = ParsePage([]byte(`[{"a":1}]`))
	if err != nil || len(recs) != 1 {
		t.Fatalf("array: %v %v", recs, err)
	}
	recs, err = ParsePage([]byte(`{"_embedded":{"records":[]}}`))
	if err != nil || len(recs) != 0 || recs == nil {
		t.Fatalf("empty embedded: %v %v", recs, err)
	}
	for _, bad := range []string{``, `<html>`, `{"_links":{}}`, `{"_embedded":{}}`, `{"_embedded":{"records":5}}`, `[1,`} {
		if _, err := ParsePage([]byte(bad)); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	if d := ParseRetryAfter("7", now); d != 7*time.Second {
		t.Fatalf("seconds: %v", d)
	}
	if d := ParseRetryAfter(now.Add(30*time.Second).Format(http.TimeFormat), now); d != 30*time.Second {
		t.Fatalf("date: %v", d)
	}
	if d := ParseRetryAfter("garbage", now); d != 0 {
		t.Fatalf("garbage: %v", d)
	}
	if d := ParseRetryAfter("", now); d != 0 {
		t.Fatalf("empty: %v", d)
	}
}

func TestPrivateSourceLabelAndErrors(t *testing.T) {
	s, err := NewSource("http://10.0.0.5:8000/", "", true)
	if err != nil || s.Label != "private" || !s.Private {
		t.Fatalf("private: %+v %v", s, err)
	}
	s, err = NewSource("https://h.example/x/", "custom", false)
	if err != nil || s.Label != "custom" || s.URL.Path != "/x" {
		t.Fatalf("named: %+v %v", s, err)
	}
	c := NewClient([]Source{{URL: s.URL, Label: "private", Private: true}}, fastOptions(2), logger())
	if c.Sources()[0].Label != "private#0" {
		t.Fatalf("label: %q", c.Sources()[0].Label)
	}
	// Error messages never contain the URL.
	e := &Error{Op: "GET /accounts", Status: 429}
	if e.Error() != "GET /accounts: HTTP 429" {
		t.Fatalf("error text: %s", e.Error())
	}
	var he *Error
	if !errors.As(error(e), &he) {
		t.Fatal("errors.As")
	}
}

func TestContextCancellationAbortsImmediately(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/accounts" {
			return http.StatusInternalServerError, nil, nil
		}
		return 0, nil, nil
	}
	o := fastOptions(2)
	o.Backoff = time.Hour
	c := client(t, o, f)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	start := time.Now()
	err := c.FetchAll(ctx, accountsRequest(mtl), &collectSink{})
	if err == nil || time.Since(start) > 5*time.Second {
		t.Fatalf("err: %v after %v", err, time.Since(start))
	}
}
