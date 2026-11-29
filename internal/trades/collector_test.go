package trades

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Montelibero/MTLHistory/internal/asset"
	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/horizon"
	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

var (
	mtl     = asset.Credit("MTL", testutil.Issuer)
	eurmtl  = asset.Credit("EURMTL", testutil.Issuer)
	pair    = config.Pair{ID: "MTL-EURMTL", Base: mtl, Counter: eurmtl}
	pairRev = config.Pair{ID: "EURMTL-MTL", Base: eurmtl, Counter: mtl}
	// 2026-11-29T00:07:00Z: previous month 2026-10, current month up to 00:00.
	now = time.Date(2026, 11, 29, 0, 7, 0, 0, time.UTC)
	res = 15 * time.Minute
)

func ms(s string) int64 {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t.UnixMilli()
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestWindows(t *testing.T) {
	cases := []struct {
		now  time.Time
		want []string
	}{
		{now, []string{"2026-10-01T00:00:00Z/2026-11-01T00:00:00Z/2026-10", "2026-11-01T00:00:00Z/2026-11-29T00:00:00Z/2026-11"}},
		{time.Date(2026, 11, 1, 0, 5, 0, 0, time.UTC), []string{"2026-10-01T00:00:00Z/2026-11-01T00:00:00Z/2026-10"}},
		{time.Date(2026, 11, 1, 0, 15, 0, 0, time.UTC), []string{"2026-10-01T00:00:00Z/2026-11-01T00:00:00Z/2026-10", "2026-11-01T00:00:00Z/2026-11-01T00:15:00Z/2026-11"}},
		{time.Date(2026, 11, 1, 0, 20, 0, 0, time.UTC), []string{"2026-10-01T00:00:00Z/2026-11-01T00:00:00Z/2026-10", "2026-11-01T00:00:00Z/2026-11-01T00:15:00Z/2026-11"}},
		{time.Date(2026, 1, 1, 0, 7, 0, 0, time.UTC), []string{"2025-12-01T00:00:00Z/2026-01-01T00:00:00Z/2025-12"}},
		{time.Date(2026, 3, 1, 0, 30, 0, 0, time.UTC), []string{"2026-02-01T00:00:00Z/2026-03-01T00:00:00Z/2026-02", "2026-03-01T00:00:00Z/2026-03-01T00:30:00Z/2026-03"}},
		{time.Date(2026, 12, 31, 23, 59, 0, 0, time.UTC), []string{"2026-11-01T00:00:00Z/2026-12-01T00:00:00Z/2026-11", "2026-12-01T00:00:00Z/2026-12-31T23:45:00Z/2026-12"}},
		{time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC), []string{"2026-10-01T00:00:00Z/2026-11-01T00:00:00Z/2026-10", "2026-11-01T00:00:00Z/2026-11-29T12:00:00Z/2026-11"}},
	}
	for i, tc := range cases {
		ws := Windows(tc.now, res)
		var got []string
		for _, w := range ws {
			got = append(got, w.Start.Format(time.RFC3339)+"/"+w.End.Format(time.RFC3339)+"/"+w.Month)
		}
		if strings.Join(got, " ") != strings.Join(tc.want, " ") {
			t.Fatalf("case %d: got %v want %v", i, got, tc.want)
		}
		for _, w := range ws {
			if w.Start.UnixMilli()%900000 != 0 || w.End.UnixMilli()%900000 != 0 || !w.End.After(w.Start) {
				t.Fatalf("window %v is not aligned", w)
			}
			if w.StartMS() != fmtInt(w.Start.UnixMilli()) || w.EndMS() != fmtInt(w.End.UnixMilli()) {
				t.Fatalf("ms helpers: %s %s", w.StartMS(), w.EndMS())
			}
		}
	}
}

func fmtInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestMerge(t *testing.T) {
	w := Window{Month: "2026-11", Start: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	t1, t2, t3, t4 := ms("2026-11-10T00:00:00Z"), ms("2026-11-10T00:15:00Z"), ms("2026-11-10T00:30:00Z"), ms("2026-11-10T00:45:00Z")
	existing := jsoncanon.ArrayFile([][]byte{
		[]byte(testutil.AggJSON(t1, 1, "1", "")),
		[]byte(testutil.AggJSON(t2, 2, "2", "")),
		[]byte(testutil.AggJSON(t3, 3, "3", "")),
	})
	// new record for t2 replaces the old one; t4 is appended; t1 and t3 are kept
	fetched := map[int64][]byte{t2: []byte(testutil.AggJSON(t2, 9, "9", `,"new_field":true`)), t4: []byte(testutil.AggJSON(t4, 4, "4", ""))}
	out, info, err := Merge(existing, true, fetched, w)
	if err != nil {
		t.Fatal(err)
	}
	recs, _ := jsoncanon.ParseArray(out)
	if len(recs) != 4 || !strings.Contains(string(recs[1]), `"trade_count":"9"`) || !strings.Contains(string(recs[1]), `"new_field":true`) || !strings.Contains(string(recs[3]), `"trade_count":"4"`) {
		t.Fatalf("merged: %s", out)
	}
	if !info.Changed || info.Fetched != 2 || info.InRange != 3 || info.Existing != 3 || info.Total != 4 || !info.DepthWarning {
		t.Fatalf("info: %+v", info)
	}
	// identical content: no change
	same := map[int64][]byte{}
	for i, ts := range []int64{t1, t2, t3, t4} {
		same[ts] = recs[i]
	}
	out2, info2, err := Merge(out, true, same, w)
	if err != nil {
		t.Fatal(err)
	}
	if info2.Changed || string(out2) != string(out) || info2.DepthWarning || info2.InRange != 4 {
		t.Fatalf("identical: %+v", info2)
	}
	// pretty-printed existing file is canonicalised once and preserves records
	pretty := "[\n  " + strings.Join([]string{testutil.AggJSON(t1, 1, "1", ""), testutil.AggJSON(t2, 2, "2", "")}, ",\n  ") + "\n]\n"
	out3, info3, err := Merge([]byte(pretty), true, map[int64][]byte{}, w)
	if err != nil {
		t.Fatal(err)
	}
	// nothing fetched while the archive holds two records: that is a depth warning
	if !info3.Changed || info3.Total != 2 || !info3.DepthWarning || len(out3) >= len(pretty) {
		t.Fatalf("pretty: %+v %s", info3, out3)
	}
	if out3[0] != '[' || out3[1] != '\n' || !strings.HasSuffix(string(out3), "]\n") {
		t.Fatalf("canonical layout expected: %q", out3)
	}
	// no existing file and no data: nothing to write
	out4, info4, err := Merge(nil, false, map[int64][]byte{}, w)
	if err != nil || info4.Changed || out4 != nil {
		t.Fatalf("empty new: %+v %v", info4, err)
	}
	// no existing file with data
	_, info5, err := Merge(nil, false, fetched, w)
	if err != nil || !info5.Changed || info5.InRange != 0 || info5.DepthWarning {
		t.Fatalf("new with data: %+v %v", info5, err)
	}
	// corrupt archive is an error, never rewritten
	for _, bad := range []string{`{`, `[{"no_ts":1}]`, `[{"timestamp":"x"}]`} {
		if _, _, err := Merge([]byte(bad), true, fetched, w); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
}

func testClient(t *testing.T, f *testutil.HorizonFake) *horizon.Client {
	o := horizon.DefaultOptions()
	o.PageSize = 2
	o.Backoff = time.Millisecond
	src, _ := horizon.NewSource(f.URL, "", false)
	return horizon.NewClient([]horizon.Source{src}, o, quiet())
}

func aggFixture() []testutil.Agg {
	var out []testutil.Agg
	// previous month: two records; current month: three records plus one at the
	// window end (must be dropped) and one before the window (must be dropped).
	for _, ts := range []int64{ms("2026-10-05T10:00:00Z"), ms("2026-10-31T23:45:00Z"), ms("2026-11-01T00:00:00Z"), ms("2026-11-15T12:30:00Z"), ms("2026-11-28T23:45:00Z"), ms("2026-11-29T00:00:00Z"), ms("2026-09-30T23:45:00Z")} {
		out = append(out, testutil.Agg{TS: ts, Raw: testutil.AggJSON(ts, int(ts%97), "1.5", `,"unknown":{"deep":[1,2,3]}`)})
	}
	// unsorted on purpose: the server may return any order
	return []testutil.Agg{out[3], out[0], out[5], out[2], out[6], out[1], out[4]}
}

func TestFetchAndBuild(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Aggregations["MTL/EURMTL"] = aggFixture()
	c := New(testClient(t, f), []config.Pair{pair}, res, "test", quiet())
	plan, err := c.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	files, err := plan.Build(store.MemoryReader{})
	if err != nil {
		t.Fatal(err)
	}
	// the record at the window end and the one before the previous window are excluded
	if len(files) != 3 { // 2026-10, 2026-11, meta
		t.Fatalf("files: %v", keys(files))
	}
	oct := string(files["trades/MTL-EURMTL/15m/2026-10.json"])
	nov := string(files["trades/MTL-EURMTL/15m/2026-11.json"])
	if strings.Count(oct, `"timestamp"`) != 2 || strings.Count(nov, `"timestamp"`) != 3 || strings.Contains(nov, `"1796083200000"`) /* 2026-11-29T00:00:00Z = window end */ {
		t.Fatalf("oct=%s nov=%s", oct, nov)
	}
	if !strings.Contains(nov, `"unknown":{"deep":[1,2,3]}`) || !strings.Contains(nov, `"high_r":{"d":"2","n":"1"}`) {
		t.Fatalf("fields must survive: %s", nov)
	}
	// sorted numerically by timestamp
	recs, _ := jsoncanon.ParseArray([]byte(nov))
	var prev int64
	for _, r := range recs {
		ts, err := horizon.Timestamp(r)
		if err != nil {
			t.Fatal(err)
		}
		if ts <= prev {
			t.Fatalf("not sorted: %s", nov)
		}
		prev = ts
	}
	var meta Meta
	if err := json.Unmarshal(files["trades/meta.json"], &meta); err != nil {
		t.Fatal(err)
	}
	st := meta.Pairs["MTL-EURMTL"]
	if meta.Date != "2026-11-29" || st.Status != StatusOK || st.Date != "2026-11-29" || st.Error != "" || st.DepthWarning ||
		st.Months["2026-10"].Fetched != 2 || st.Months["2026-10"].Total != 2 || !st.Months["2026-10"].Changed ||
		st.Months["2026-11"].Total != 3 || meta.ResolutionMinutes != 15 || meta.Window == nil || meta.Window.To != "2026-11-29T00:00:00Z" || meta.Window.From != "2026-10-01T00:00:00Z" {
		t.Fatalf("meta: %s", files["trades/meta.json"])
	}
	if plan.Message() != "trades: update 2026-11-29" || plan.Module() != "trades" {
		t.Fatalf("message: %s", plan.Message())
	}
	// The request carried the right parameters: resolution, times and order.
	if len(f.Starts) != 3 { // Oct: one full page reaches the end of the range; Nov: two pages
		t.Fatalf("requests: %v", f.Starts)
	}
	if f.Starts[0] != "MTL/EURMTL|1790812800000" {
		t.Fatalf("first start_time must be 2026-10-01T00:00:00Z: %v", f.Starts)
	}
}

func TestNumericTimestampSortNotLexicographic(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	small := int64(9999999999999) // 2286-11-20, 13 digits
	large := small + 900000       // 14 digits: lexicographically "smaller"
	if !(fmtInt(large) < fmtInt(small)) {
		t.Fatal("fixture assumption: lexicographic order must differ from numeric order")
	}
	// The server lists the larger timestamp first; the file must be sorted numerically.
	f.Aggregations["MTL/EURMTL"] = []testutil.Agg{
		{TS: large, Raw: testutil.AggJSON(large, 2, "2", "")},
		{TS: small, Raw: testutil.AggJSON(small, 1, "1", "")},
	}
	c := New(testClient(t, f), []config.Pair{pair}, res, "test", quiet())
	future := time.Date(2286, 12, 1, 0, 7, 0, 0, time.UTC) // previous month = 2286-11
	plan, err := c.Fetch(context.Background(), store.MemoryReader{}, future, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	files, err := plan.Build(store.MemoryReader{})
	if err != nil {
		t.Fatal(err)
	}
	nov := string(files["trades/MTL-EURMTL/15m/2286-11.json"])
	recs, _ := jsoncanon.ParseArray([]byte(nov))
	if len(recs) != 2 || !strings.Contains(string(recs[0]), fmtInt(small)) || !strings.Contains(string(recs[1]), fmtInt(large)) {
		t.Fatalf("order must be numeric: %s", nov)
	}
}

func TestBuildMergesWithExistingAndKeepsOldRecords(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	// The source only knows one record of the previous month (short history).
	f.Aggregations["MTL/EURMTL"] = []testutil.Agg{
		{TS: ms("2026-10-31T23:45:00Z"), Raw: testutil.AggJSON(ms("2026-10-31T23:45:00Z"), 7, "7", "")},
		{TS: ms("2026-11-28T23:45:00Z"), Raw: testutil.AggJSON(ms("2026-11-28T23:45:00Z"), 8, "8", "")},
	}
	c := New(testClient(t, f), []config.Pair{pair}, res, "test", quiet())
	old := testutil.AggJSON(ms("2026-10-01T00:00:00Z"), 1, "1", "")
	novOld := testutil.AggJSON(ms("2026-11-28T23:45:00Z"), 3, "3", "")
	read := store.MemoryReader{
		"trades/MTL-EURMTL/15m/2026-10.json": []byte("[\n  " + old + ",\n  " + testutil.AggJSON(ms("2026-10-31T23:45:00Z"), 6, "6", "") + "\n]\n"),
		"trades/MTL-EURMTL/15m/2026-11.json": []byte(jsoncanon.ArrayFile([][]byte{[]byte(novOld)})),
		"trades/MTL-EURMTL/15m/2026-09.json": []byte("[\n" + old + "\n]\n"),
		MetaFile:                             []byte(`{"resolution_minutes":15,"date":"2026-11-28","updated_at":"2026-11-28T00:07:00Z","collector":"x","pairs":{"MTL-EURMTL":{"status":"ok","date":"2026-11-28"},"OTHER":{"status":"ok","date":"2026-11-28"}}}`),
	}
	plan, err := c.Fetch(context.Background(), read, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	files, err := plan.Build(read)
	if err != nil {
		t.Fatal(err)
	}
	oct := files["trades/MTL-EURMTL/15m/2026-10.json"]
	if strings.Count(string(oct), `"timestamp"`) != 2 || !strings.Contains(string(oct), `"trade_count":"1"`) || !strings.Contains(string(oct), `"trade_count":"7"`) {
		t.Fatalf("October must keep the old record and take the new one: %s", oct)
	}
	nov := files["trades/MTL-EURMTL/15m/2026-11.json"]
	if strings.Count(string(nov), `"timestamp"`) != 1 || !strings.Contains(string(nov), `"trade_count":"8"`) {
		t.Fatalf("November must replace the old record: %s", nov)
	}
	if _, ok := files["trades/MTL-EURMTL/15m/2026-09.json"]; ok {
		t.Fatal("months outside the window must not be touched")
	}
	var meta Meta
	if err := json.Unmarshal(files["trades/meta.json"], &meta); err != nil {
		t.Fatal(err)
	}
	st := meta.Pairs["MTL-EURMTL"]
	if !st.DepthWarning || !st.Months["2026-10"].DepthWarning || st.Months["2026-10"].Fetched != 1 || st.Months["2026-10"].Total != 2 || meta.Date != "2026-11-29" {
		t.Fatalf("meta: %s", files["trades/meta.json"])
	}
	if meta.Pairs["OTHER"].Date != "2026-11-28" {
		t.Fatalf("pairs of other runs must be preserved: %s", files["trades/meta.json"])
	}
	if meta.Pairs["MTL-EURMTL"].Base != mtl.String() {
		t.Fatalf("pair assets in meta: %+v", meta.Pairs["MTL-EURMTL"])
	}

	// Running again with identical data yields only a meta change (no data files).
	plan2, err := c.Fetch(context.Background(), store.MemoryReader(files), now, store.FetchOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	files2, err := plan2.Build(store.MemoryReader(files))
	if err != nil {
		t.Fatal(err)
	}
	if len(files2) != 1 || files2[MetaFile] == nil {
		t.Fatalf("identical data must not be rewritten: %v", keys(files2))
	}
}

func TestPairFailureKeepsOverallDateAndPublishesOthers(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Aggregations["MTL/EURMTL"] = aggFixture()
	f.Aggregations["EURMTL/MTL"] = aggFixture()
	f.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/trade_aggregations" && r.URL.Query().Get("base_asset_code") == "EURMTL" {
			return http.StatusServiceUnavailable, nil, nil
		}
		return 0, nil, nil
	}
	o := horizon.DefaultOptions()
	o.Attempts = 2
	o.Backoff = time.Millisecond
	src, _ := horizon.NewSource(f.URL, "", false)
	client := horizon.NewClient([]horizon.Source{src}, o, quiet())
	c := New(client, []config.Pair{pair, pairRev}, res, "test", quiet())
	read := store.MemoryReader{MetaFile: []byte(`{"date":"2026-11-20","pairs":{"EURMTL-MTL":{"status":"ok","date":"2026-11-20","base":"x","counter":"y"}}}`)}
	plan, err := c.Fetch(context.Background(), read, now, store.FetchOptions{})
	if err == nil {
		t.Fatal("one pair failed: Fetch must return an error")
	}
	if plan == nil {
		t.Fatal("plan with the successful pair must still be returned")
	}
	files, err := plan.Build(read)
	if err != nil {
		t.Fatal(err)
	}
	var meta Meta
	if err := json.Unmarshal(files[MetaFile], &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Date != "2026-11-20" {
		t.Fatalf("overall date must not advance when a pair fails: %s", files[MetaFile])
	}
	if meta.Pairs["MTL-EURMTL"].Status != StatusOK || meta.Pairs["MTL-EURMTL"].Date != "2026-11-29" || meta.Pairs["EURMTL-MTL"].Status != StatusError || !strings.Contains(meta.Pairs["EURMTL-MTL"].Error, "503") || meta.Pairs["EURMTL-MTL"].Date != "2026-11-20" {
		t.Fatalf("pair statuses: %s", files[MetaFile])
	}
	for p := range files {
		if strings.HasPrefix(p, "trades/EURMTL-MTL/") {
			t.Fatalf("failed pair must not be published: %s", p)
		}
	}
	// Freshness is per pair: the failed pair is stale, so the module is not fresh.
	fresh, why, err := c.Fresh(store.MemoryReader(files), now)
	if err != nil || fresh || !strings.Contains(why, "1 of 2") {
		t.Fatalf("fresh=%v why=%q err=%v", fresh, why, err)
	}
	// Without --force only the stale pair is fetched again.
	f.Hook = nil
	plan2, err := c.Fetch(context.Background(), store.MemoryReader(files), now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan2.(*Plan).skipped) != 1 || len(plan2.(*Plan).results) != 1 || plan2.(*Plan).results[0].Pair.ID != "EURMTL-MTL" {
		t.Fatalf("only the stale pair must be fetched: %+v", plan2.(*Plan).results)
	}
	files2, _ := plan2.Build(store.MemoryReader(files))
	var meta2 Meta
	_ = json.Unmarshal(files2[MetaFile], &meta2)
	if meta2.Date != "2026-11-29" || meta2.Pairs["EURMTL-MTL"].Status != StatusOK || meta2.Pairs["MTL-EURMTL"].Months == nil {
		t.Fatalf("after both pairs succeed the overall date advances: %s", files2[MetaFile])
	}
}

func TestFresh(t *testing.T) {
	c := New(testClient(t, testutil.NewHorizonFake(t)), []config.Pair{pair, pairRev}, res, "test", quiet())
	todayMeta := `{"date":"2026-11-29","pairs":{"MTL-EURMTL":{"status":"ok","date":"2026-11-29"},"EURMTL-MTL":{"status":"ok","date":"2026-11-29"}}}`
	oneStale := `{"date":"2026-11-28","pairs":{"MTL-EURMTL":{"status":"ok","date":"2026-11-29"},"EURMTL-MTL":{"status":"ok","date":"2026-11-28"}}}`
	errorToday := `{"pairs":{"MTL-EURMTL":{"status":"ok","date":"2026-11-29"},"EURMTL-MTL":{"status":"error","date":"2026-11-29"}}}`
	for name, tc := range map[string]struct {
		raw   string
		fresh bool
	}{
		"none":       {"", false},
		"today":      {todayMeta, true},
		"one stale":  {oneStale, false},
		"error pair": {errorToday, false},
		"corrupt":    {`{`, false},
	} {
		var r store.Reader = store.MemoryReader{}
		if tc.raw != "" {
			r = store.MemoryReader{MetaFile: []byte(tc.raw)}
		}
		fresh, _, err := c.Fresh(r, now)
		if err != nil || fresh != tc.fresh {
			t.Fatalf("%s: fresh=%v err=%v", name, fresh, err)
		}
	}
}

func TestEmptyRangeAndNoTrades(t *testing.T) {
	// First day of the month before the first interval closes: only the
	// previous month is requested; a pair without trades produces no file.
	f := testutil.NewHorizonFake(t)
	c := New(testClient(t, f), []config.Pair{pair}, res, "test", quiet())
	first := time.Date(2026, 11, 1, 0, 5, 0, 0, time.UTC)
	plan, err := c.Fetch(context.Background(), store.MemoryReader{}, first, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Starts) != 1 || f.Starts[0] != "MTL/EURMTL|1790812800000" {
		t.Fatalf("only the previous month must be requested: %v", f.Starts)
	}
	files, err := plan.Build(store.MemoryReader{})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[MetaFile] == nil {
		t.Fatalf("no trades: no data files, meta only: %v", keys(files))
	}
	var meta Meta
	_ = json.Unmarshal(files[MetaFile], &meta)
	if meta.Pairs["MTL-EURMTL"].Months["2026-10"].Fetched != 0 || meta.Pairs["MTL-EURMTL"].DepthWarning {
		t.Fatalf("meta: %s", files[MetaFile])
	}
	if _, ok := meta.Pairs["MTL-EURMTL"].Months["2026-11"]; ok {
		t.Fatal("the empty current month must not be reported")
	}
}

func keys(m map[string][]byte) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}
