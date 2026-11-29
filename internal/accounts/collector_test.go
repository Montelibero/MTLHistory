package accounts

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Montelibero/MTLHistory/internal/asset"
	"github.com/Montelibero/MTLHistory/internal/horizon"
	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

var (
	mtl     = asset.Credit("MTL", testutil.Issuer)
	mtlrect = asset.Credit("MTLRECT", testutil.Issuer)
	now     = time.Date(2026, 11, 29, 0, 7, 0, 0, time.UTC)
)

func testClient(t *testing.T, f *testutil.HorizonFake, pageSize int) *horizon.Client {
	o := horizon.DefaultOptions()
	o.PageSize = pageSize
	o.Backoff = time.Millisecond
	src, _ := horizon.NewSource(f.URL, "", false)
	return horizon.NewClient([]horizon.Source{src}, o, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func addr(p string, n int) string { return testutil.Address(p, n) }

func TestCollectDedupSortPartitions(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Accounts[mtl.String()] = []string{
		testutil.AccountJSON(addr("GC", 3), testutil.NativeBalance("1.0000000")+","+testutil.Trustline("MTL", "0.0000000"), `,"future_field":{"nested":[1,2,{"x":null}],"big":123456789012345678901234567890},"last_modified_ledger":53000000`),
		testutil.AccountJSON(addr("GA", 1), testutil.Trustline("MTL", "5.0000000"), ""),
		testutil.AccountJSON(addr("GB", 2), testutil.Trustline("MTL", "0.0000000"), ""),
	}
	f.Accounts[mtlrect.String()] = []string{
		testutil.AccountJSON(addr("GD", 4), testutil.Trustline("MTLRECT", "2.0000000"), ""),
		testutil.AccountJSON(addr("GA", 1), testutil.Trustline("MTLRECT", "7.0000000")+","+testutil.Trustline("MTL", "5.0000000"), ""), // later object wins as a whole
	}
	c := New(testClient(t, f, 2), []asset.Asset{mtl, mtlrect}, "test", slog.New(slog.NewTextHandler(io.Discard, nil)))
	plan, err := c.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	files, err := plan.Build(store.MemoryReader{})
	if err != nil {
		t.Fatal(err)
	}
	wantFiles := map[string]bool{"accounts/GA.json": true, "accounts/GB.json": true, "accounts/GC.json": true, "accounts/GD.json": true, "accounts/meta.json": true}
	if len(files) != len(wantFiles) {
		t.Fatalf("files: %v", keys(files))
	}
	for p := range wantFiles {
		if _, ok := files[p]; !ok {
			t.Fatalf("missing %s", p)
		}
	}
	ga := string(files["accounts/GA.json"])
	if !strings.Contains(ga, `"asset_code":"MTLRECT","asset_issuer":"`+testutil.Issuer+`","asset_type":"credit_alphanum4","balance":"7.0000000"`) || !strings.Contains(ga, addr("GA", 1)) {
		t.Fatalf("GA.json must hold the last object of GA1:\n%s", ga)
	}
	if strings.Count(ga, `"account_id"`) != 1 || !strings.HasPrefix(ga, "[\n{") || !strings.HasSuffix(ga, "}\n]\n") {
		t.Fatalf("GA.json format: %q", ga)
	}
	gc := string(files["accounts/GC.json"])
	for _, want := range []string{`"future_field":{"big":123456789012345678901234567890,"nested":[1,2,{"x":null}]}`, `"balance":"0.0000000"`, `"_links":{"self":{"href":"https://h/accounts/` + addr("GC", 3) + `"}`, `"last_modified_ledger":53000000`} {
		if !strings.Contains(gc, want) {
			t.Fatalf("GC.json lacks %s:\n%s", want, gc)
		}
	}
	if got := string(files["accounts/GB.json"]); !strings.Contains(got, addr("GB", 2)) {
		t.Fatalf("GB.json: %s", got)
	}
	// Deterministic: building again yields identical bytes.
	files2, _ := plan.Build(store.MemoryReader{})
	for p, b := range files {
		if string(files2[p]) != string(b) {
			t.Fatalf("non-deterministic output for %s", p)
		}
	}
	var meta Meta
	if err := json.Unmarshal(files["accounts/meta.json"], &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Date != "2026-11-29" && meta.Date != time.Now().UTC().Format("2006-01-02") {
		t.Fatalf("meta date %s", meta.Date)
	}
	if meta.AccountsCount != 4 || meta.Duplicates != 1 || meta.HorizonRequest != 5 /* root + MTL: 2 pages + MTLRECT: 2 records fill a page, so 2 pages */ || meta.Sections["GA"].Count != 1 || meta.Sections["GD"].Count != 1 || meta.Sections["GB"].Bytes != len(files["accounts/GB.json"]) || meta.Collector != "test" || len(meta.Assets) != 2 {
		t.Fatalf("meta: %+v", meta)
	}
	if plan.Message() != "accounts: snapshot "+meta.Date || plan.Module() != "accounts" {
		t.Fatalf("message: %s", plan.Message())
	}
	// meta date is the UTC date of the collection start, independent of "now"
	if meta.Date != time.Now().UTC().Format("2006-01-02") {
		t.Fatalf("date must follow the real clock: %s", meta.Date)
	}
}

func TestEmptySectionsAndEmptySnapshot(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	c := New(testClient(t, f, 200), []asset.Asset{mtl}, "test", slog.New(slog.NewTextHandler(io.Discard, nil)))
	plan, err := c.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	files, _ := plan.Build(store.MemoryReader{})
	for _, p := range Prefixes {
		if string(files["accounts/"+p+".json"]) != "[]\n" {
			t.Fatalf("%s: %q", p, files["accounts/"+p+".json"])
		}
	}
}

func TestKeyOrderOfSourceDoesNotMatter(t *testing.T) {
	id := addr("GA", 1)
	// Same account, members in another order, HTML-escapable characters in a link.
	one := `{"_links":{"self":{"href":"https://h/accounts/` + id + `?a=1&b=2"}},"account_id":"` + id + `","sequence":"123456789012345","balances":[{"balance":"1.0000000","limit":"922337203685.4775807","asset_type":"credit_alphanum4","asset_code":"MTL","asset_issuer":"` + testutil.Issuer + `"}],"paging_token":"` + id + `"}`
	two := `{ "paging_token":"` + id + `", "balances":[{"asset_issuer":"` + testutil.Issuer + `","asset_type":"credit_alphanum4","limit":"922337203685.4775807","balance":"1.0000000","asset_code":"MTL"}], "account_id":"` + id + `", "sequence":"123456789012345", "_links":{"self":{"href":"https://h/accounts/` + id + `?a=1&b=2"}} }`
	a := testutil.NewHorizonFake(t)
	a.Accounts[mtl.String()] = []string{one}
	b := testutil.NewHorizonFake(t)
	b.Accounts[mtl.String()] = []string{two}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pa, err := New(testClient(t, a, 200), []asset.Asset{mtl}, "test", log).Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pb, err := New(testClient(t, b, 200), []asset.Asset{mtl}, "test", log).Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fa, _ := pa.Build(store.MemoryReader{})
	fb, _ := pb.Build(store.MemoryReader{})
	if string(fa["accounts/GA.json"]) != string(fb["accounts/GA.json"]) {
		t.Fatalf("outputs differ:\n%s\n%s", fa["accounts/GA.json"], fb["accounts/GA.json"])
	}
	if !strings.Contains(string(fa["accounts/GA.json"]), "a=1&b=2") || strings.Contains(string(fa["accounts/GA.json"]), `\u0026`) {
		t.Fatalf("HTML escaping must be disabled: %s", fa["accounts/GA.json"])
	}
}

func TestInvalidRecordsFailTheSnapshot(t *testing.T) {
	cases := map[string]string{
		"muxed":    testutil.AccountJSON(strings.Replace(addr("GA", 1), "GA", "MA", 1), "[]", ""),
		"short":    testutil.AccountJSON("GAABC", "[]", ""),
		"bad char": testutil.AccountJSON("GA"+strings.Repeat("1", 54), "[]", ""),
		"other":    testutil.AccountJSON(addr("GE", 1), "[]", ""), // valid charset but outside the four sections
	}
	for name, rec := range cases {
		t.Run(name, func(t *testing.T) {
			f := testutil.NewHorizonFake(t)
			f.Accounts[mtl.String()] = []string{testutil.AccountJSON(addr("GA", 1), "[]", ""), rec}
			c := New(testClient(t, f, 1), []asset.Asset{mtl}, "test", slog.New(slog.NewTextHandler(io.Discard, nil)))
			plan, err := c.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
			if err == nil || plan != nil {
				t.Fatalf("expected failure, got plan=%v err=%v", plan, err)
			}
		})
	}
}

func TestFresh(t *testing.T) {
	c := New(testClient(t, testutil.NewHorizonFake(t), 200), []asset.Asset{mtl}, "test", slog.New(slog.NewTextHandler(io.Discard, nil)))
	today := now.Format("2006-01-02")
	cases := map[string]store.Reader{
		"none":    store.MemoryReader{},
		"today":   store.MemoryReader{MetaFile: []byte(`{"date":"` + today + `"}`)},
		"old":     store.MemoryReader{MetaFile: []byte(`{"date":"2026-11-28"}`)},
		"corrupt": store.MemoryReader{MetaFile: []byte(`{broken`)},
	}
	for name, r := range cases {
		fresh, _, err := c.Fresh(r, now)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if (name == "today") != fresh {
			t.Fatalf("%s: fresh=%v", name, fresh)
		}
	}
}

func TestRequestParameters(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Accounts[mtl.String()] = []string{testutil.AccountJSON(addr("GA", 1), "[]", "")}
	c := New(testClient(t, f, 200), []asset.Asset{mtl}, "test", slog.New(slog.NewTextHandler(io.Discard, nil)))
	if _, err := c.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{}); err != nil {
		t.Fatal(err)
	}
	if len(f.Cursors) != 1 || f.Cursors[0] != mtl.String()+"|" {
		t.Fatalf("asset filter not sent: %v", f.Cursors)
	}
	q := url.Values{"asset": {mtl.String()}}
	if q.Encode() != "asset=MTL%3A"+testutil.Issuer {
		t.Fatalf("encoding: %s", q.Encode())
	}
}

func TestParseArrayFileRoundTrip(t *testing.T) {
	file := []byte("[\n{\"b\":1,\"a\":2}\n]\n")
	recs, err := jsoncanon.ParseArray(file)
	if err != nil || len(recs) != 1 || string(recs[0]) != `{"b":1,"a":2}` {
		t.Fatalf("round trip: %v %v", recs, err)
	}
}

func keys(m map[string][]byte) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}
