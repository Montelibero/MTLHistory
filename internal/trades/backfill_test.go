package trades

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/horizon"
	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

func TestBackfillWindows(t *testing.T) {
	first := ms("2025-10-18T05:15:00Z")
	ws := BackfillWindows(first, now, res)
	if len(ws) != 14 || ws[0].Month != "2025-10" || ws[0].Start != time.Date(2025, 10, 1, 0, 0, 0, 0, time.UTC) ||
		ws[13].Month != "2026-11" || ws[13].End != time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC) || ws[12].Month != "2026-10" || ws[12].End != time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("windows: %+v", ws)
	}
	for i, w := range ws {
		if !w.End.After(w.Start) || w.Start.UnixMilli()%900000 != 0 || w.End.UnixMilli()%900000 != 0 {
			t.Fatalf("window %d malformed: %+v", i, w)
		}
		if i > 0 && w.Start != ws[i-1].End {
			t.Fatalf("windows must be contiguous: %+v", ws)
		}
	}
	// first trade in the current month: a single window ending at the last closed interval
	ws = BackfillWindows(ms("2026-11-29T00:00:00Z"), now, res)
	if len(ws) != 1 || ws[0].Start != time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC) || ws[0].End != time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("single window: %+v", ws)
	}
	// a first trade inside the current unfinished interval is not covered yet
	ws = BackfillWindows(ms("2026-11-29T00:07:00Z"), now, res)
	if len(ws) != 1 || ws[0].End != time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("unclosed interval must be excluded: %+v", ws)
	}
}

func TestFirstTimestampTakesMinimumAcrossSources(t *testing.T) {
	shallow := testutil.NewHorizonFake(t)
	shallow.Aggregations["MTL/EURMTL"] = []testutil.Agg{{TS: ms("2025-12-01T00:00:00Z"), Raw: testutil.AggJSON(ms("2025-12-01T00:00:00Z"), 1, "1", "")}}
	deep := testutil.NewHorizonFake(t)
	deep.Aggregations["MTL/EURMTL"] = []testutil.Agg{
		{TS: ms("2025-10-18T05:15:00Z"), Raw: testutil.AggJSON(ms("2025-10-18T05:15:00Z"), 1, "1", "")},
		{TS: ms("2026-11-28T23:45:00Z"), Raw: testutil.AggJSON(ms("2026-11-28T23:45:00Z"), 2, "2", "")},
	}
	testnet := testutil.NewHorizonFake(t)
	testnet.Passphrase = "Test SDF Network ; September 2015"
	testnet.Aggregations["MTL/EURMTL"] = []testutil.Agg{{TS: ms("2020-01-01T00:00:00Z"), Raw: testutil.AggJSON(ms("2020-01-01T00:00:00Z"), 1, "1", "")}}
	o := horizon.DefaultOptions()
	o.Backoff = time.Millisecond
	srcs := []horizon.Source{}
	for _, f := range []*testutil.HorizonFake{shallow, testnet, deep} {
		src, _ := horizon.NewSource(f.URL, "", false)
		srcs = append(srcs, src)
	}
	c := New(horizon.NewClient(srcs, o, quiet()), []config.Pair{pair}, res, "test", quiet())
	first, label, err := c.firstTimestamp(context.Background(), pair, now)
	if err != nil || first != ms("2025-10-18T05:15:00Z") || label != deep.Host() {
		t.Fatalf("first=%d label=%q err=%v", first, label, err)
	}
	if len(testnet.Starts) != 0 {
		t.Fatalf("testnet source must not be queried for data: %v", testnet.Starts)
	}
	// all sources failing -> error
	dead := testutil.NewHorizonFake(t)
	dead.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/trade_aggregations" {
			return 500, nil, nil
		}
		return 0, nil, nil
	}
	src, _ := horizon.NewSource(dead.URL, "", false)
	o.Attempts = 1
	c2 := New(horizon.NewClient([]horizon.Source{src}, o, quiet()), []config.Pair{pair}, res, "test", quiet())
	if _, _, err := c2.firstTimestamp(context.Background(), pair, now); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("err: %v", err)
	}
	// empty history is not an error of the source but reported as such
	empty := testutil.NewHorizonFake(t)
	src, _ = horizon.NewSource(empty.URL, "", false)
	c3 := New(horizon.NewClient([]horizon.Source{src}, o, quiet()), []config.Pair{pair}, res, "test", quiet())
	if _, _, err := c3.firstTimestamp(context.Background(), pair, now); err == nil || !strings.Contains(err.Error(), "no source has any aggregation") {
		t.Fatalf("err: %v", err)
	}
}

func backfillFixture() []testutil.Agg {
	var out []testutil.Agg
	for _, ts := range []int64{ms("2025-10-18T05:15:00Z"), ms("2025-10-18T06:00:00Z"), ms("2025-12-24T12:30:00Z"), ms("2026-10-05T10:00:00Z"), ms("2026-10-31T23:45:00Z"), ms("2026-11-28T23:45:00Z")} {
		out = append(out, testutil.Agg{TS: ts, Raw: testutil.AggJSON(ts, int(ts%97), "1.5", `,"unknown":true`)})
	}
	return out
}

func TestBackfillFetchAndBuild(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Aggregations["MTL/EURMTL"] = backfillFixture()
	c := New(testClient(t, f), []config.Pair{pair}, res, "test", quiet())
	b := NewBackfill(c)
	plan, err := b.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	bp := plan.(*BackfillPlan).pairs[pair.ID]
	if len(bp.windows) != 14 || len(bp.months) != 14 {
		t.Fatalf("months: %d windows: %d", len(bp.months), len(bp.windows))
	}
	// months without trades are not reported as collected data but are present
	if len(bp.months["2026-05"].records) != 0 || len(bp.months["2025-10"].records) != 2 || len(bp.months["2026-11"].records) != 1 {
		t.Fatalf("month contents: %+v", bp.months)
	}

	// Existing files are canonical (written by the daily run).
	canon := func(raw string) []byte {
		b, err := jsoncanon.Compact([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	oldOct := testutil.AggJSON(ms("2026-10-31T23:45:00Z"), int(ms("2026-10-31T23:45:00Z")%97), "1.5", `,"unknown":true`)
	extra := testutil.AggJSON(ms("2026-10-20T10:00:00Z"), 5, "5", "")
	read := store.MemoryReader{
		MonthPath(pair.ID, "2026-10"): jsoncanon.ArrayFile([][]byte{canon(extra), canon(oldOct)}),
		MonthPath(pair.ID, "2026-11"): jsoncanon.ArrayFile([][]byte{canon(testutil.AggJSON(ms("2026-11-28T23:45:00Z"), int(ms("2026-11-28T23:45:00Z")%97), "1.5", `,"unknown":true`))}),
		MonthPath(pair.ID, "2026-09"): jsoncanon.ArrayFile([][]byte{canon(extra)}), // a month the source no longer has: must stay as is
		MetaFile:                      []byte(`{"resolution_minutes":15,"date":"2026-11-29","updated_at":"2026-11-29T00:08:00Z","window":{"from":"x","to":"y"},"collector":"daily","pairs":{"MTL-EURMTL":{"status":"ok","date":"2026-11-29"}}}`),
	}
	files, err := plan.Build(read)
	if err != nil {
		t.Fatal(err)
	}
	// 2025-10 (new), 2025-12 (new), 2026-10 (merged: extra record kept), meta; 2026-11 identical → absent
	want := map[string]bool{MonthPath(pair.ID, "2025-10"): true, MonthPath(pair.ID, "2025-12"): true, MonthPath(pair.ID, "2026-10"): true, MetaFile: true}
	if len(files) != len(want) {
		t.Fatalf("files: %v", keys(files))
	}
	for p := range want {
		if _, ok := files[p]; !ok {
			t.Fatalf("missing %s", p)
		}
	}
	oct := string(files[MonthPath(pair.ID, "2026-10")])
	if strings.Count(oct, `"timestamp"`) != 3 || !strings.Contains(oct, `"trade_count":"5"`) || strings.Index(oct, "2026-10-20") < 0 && !strings.Contains(oct, fmtInt(ms("2026-10-20T10:00:00Z"))) {
		t.Fatalf("October must keep the old record and add the fetched ones: %s", oct)
	}
	if strings.Index(oct, fmtInt(ms("2026-10-05T10:00:00Z"))) > strings.Index(oct, fmtInt(ms("2026-10-20T10:00:00Z"))) || strings.Index(oct, fmtInt(ms("2026-10-20T10:00:00Z"))) > strings.Index(oct, fmtInt(ms("2026-10-31T23:45:00Z"))) {
		t.Fatalf("October must be sorted by timestamp: %s", oct)
	}
	var meta Meta
	if err := json.Unmarshal(files[MetaFile], &meta); err != nil {
		t.Fatal(err)
	}
	// daily fields are untouched
	if meta.Date != "2026-11-29" || meta.UpdatedAt != "2026-11-29T00:08:00Z" || meta.Collector != "daily" || meta.Pairs[pair.ID].Date != "2026-11-29" || meta.Window == nil {
		t.Fatalf("daily fields must be preserved: %s", files[MetaFile])
	}
	bi := meta.Backfill
	if bi == nil || bi.From != "2025-10" || bi.To != "2026-11" || bi.Collector != "test" || bi.Pairs[pair.ID].Status != StatusOK || bi.Pairs[pair.ID].FirstTimestamp != "2025-10-18T05:15:00Z" || bi.Pairs[pair.ID].Source != f.Host() {
		t.Fatalf("backfill section: %+v", bi)
	}
	if m := bi.Pairs[pair.ID].Months; m["2025-10"].Fetched != 2 || !m["2025-10"].Changed || m["2026-10"].Fetched != 2 || m["2026-10"].Total != 3 || m["2026-11"].Changed || m["2026-05"].Fetched != 0 {
		t.Fatalf("backfill months: %+v", m)
	}
	if plan.Message() != "trades: backfill 2025-10..2026-11" || plan.Module() != "trades" {
		t.Fatalf("message: %s", plan.Message())
	}
	// State after the backfill = original state overlaid with the written files.
	after := store.MemoryReader{}
	for k, v := range read {
		after[k] = v
	}
	for k, v := range files {
		after[k] = v
	}
	if string(after[MonthPath(pair.ID, "2026-09")]) != string(read[MonthPath(pair.ID, "2026-09")]) {
		t.Fatal("existing records of a month the source no longer returns must stay untouched")
	}
	// Idempotent: applying the same plan on the result rewrites no data file,
	// only the metadata records that nothing changed.
	files2, err := plan.Build(after)
	if err != nil {
		t.Fatal(err)
	}
	if len(files2) != 1 || files2[MetaFile] == nil {
		t.Fatalf("second backfill must not touch data files: %v", keys(files2))
	}
	var m2 Meta
	_ = json.Unmarshal(files2[MetaFile], &m2)
	for mo, st := range m2.Backfill.Pairs[pair.ID].Months {
		if st.Changed {
			t.Fatalf("second backfill changed %s", mo)
		}
	}
	// The daily run preserves the backfill section.
	daily, err := c.Fetch(context.Background(), after, now.Add(24*time.Hour), store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	dfiles, err := daily.Build(after)
	if err != nil {
		t.Fatal(err)
	}
	var dmeta Meta
	if err := json.Unmarshal(dfiles[MetaFile], &dmeta); err != nil || dmeta.Backfill == nil || dmeta.Backfill.From != "2025-10" {
		t.Fatalf("daily build must keep backfill: %s", dfiles[MetaFile])
	}
}

func TestBackfillPartialFailure(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	f.Aggregations["MTL/EURMTL"] = backfillFixture()
	f.Aggregations["EURMTL/MTL"] = backfillFixture()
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
	c := New(horizon.NewClient([]horizon.Source{src}, o, quiet()), []config.Pair{pair, pairRev}, res, "test", quiet())
	b := NewBackfill(c)
	plan, err := b.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err == nil || plan == nil {
		t.Fatalf("one pair failed: plan=%v err=%v", plan, err)
	}
	if fresh, _, _ := b.Fresh(store.MemoryReader{}, now); fresh {
		t.Fatal("backfill is never fresh")
	}
	files, err := plan.Build(store.MemoryReader{})
	if err != nil {
		t.Fatal(err)
	}
	for p := range files {
		if strings.HasPrefix(p, "trades/EURMTL-MTL/") {
			t.Fatalf("failed pair must not be published: %s", p)
		}
	}
	var meta Meta
	_ = json.Unmarshal(files[MetaFile], &meta)
	if meta.Backfill.Pairs["EURMTL-MTL"].Status != StatusError || !strings.Contains(meta.Backfill.Pairs["EURMTL-MTL"].Error, "503") || meta.Backfill.Pairs["MTL-EURMTL"].Status != StatusOK {
		t.Fatalf("statuses: %s", files[MetaFile])
	}
	if plan.Message() != "trades: backfill 2025-10..2026-11" {
		t.Fatalf("message: %s", plan.Message())
	}
}

// A shallow source (short history) must never be used for months it does not
// reach, and a failing deep source must produce an explicit error for the
// month instead of silently "no trades".
func TestBackfillNeverUsesShallowSourceForOldMonths(t *testing.T) {
	deep := testutil.NewHorizonFake(t)
	deep.Aggregations["MTL/EURMTL"] = backfillFixture()
	deep.Aggregations["MTL/EURMTL"] = append(deep.Aggregations["MTL/EURMTL"],
		testutil.Agg{TS: ms("2026-08-15T10:00:00Z"), Raw: testutil.AggJSON(ms("2026-08-15T10:00:00Z"), 3, "3", "")},
		testutil.Agg{TS: ms("2026-09-15T10:00:00Z"), Raw: testutil.AggJSON(ms("2026-09-15T10:00:00Z"), 4, "4", "")})
	shallow := testutil.NewHorizonFake(t)
	// LOBSTR-like: history only from 2026-10-28
	shallow.Aggregations["MTL/EURMTL"] = []testutil.Agg{
		{TS: ms("2026-10-28T00:00:00Z"), Raw: testutil.AggJSON(ms("2026-10-28T00:00:00Z"), 9, "9", "")},
		{TS: ms("2026-11-28T23:45:00Z"), Raw: testutil.AggJSON(ms("2026-11-28T23:45:00Z"), 8, "8", "")},
	}
	// The deep source is rate limited for August only.
	deep.Hook = func(r *http.Request, n int) (int, map[string]string, func()) {
		if r.URL.Path == "/trade_aggregations" && strings.Contains(r.URL.Query().Get("start_time"), "") {
			if st, _ := strconv.ParseInt(r.URL.Query().Get("start_time"), 10, 64); st == ms("2026-08-01T00:00:00Z") {
				return http.StatusTooManyRequests, nil, nil
			}
		}
		return 0, nil, nil
	}
	o := horizon.DefaultOptions()
	o.Attempts = 2
	o.Backoff = time.Millisecond
	srcs := []horizon.Source{}
	for _, f := range []*testutil.HorizonFake{deep, shallow} {
		src, _ := horizon.NewSource(f.URL, "", false)
		srcs = append(srcs, src)
	}
	c := New(horizon.NewClient(srcs, o, quiet()), []config.Pair{pair}, res, "test", quiet())
	plan, err := NewBackfill(c).Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err == nil {
		t.Fatal("August must fail explicitly")
	}
	if !strings.Contains(err.Error(), "429") {
		t.Fatalf("err: %v", err)
	}
	bp := plan.(*BackfillPlan).pairs[pair.ID]
	if _, ok := bp.months["2026-08"]; ok {
		t.Fatal("August must not be recorded as collected")
	}
	if _, ok := bp.months["2026-09"]; !ok || len(bp.months["2026-09"].records) != 1 {
		t.Fatalf("September must be collected from the deep source despite the August failure: %+v", bp.months)
	}
	// The shallow source must never have been asked for months before its history.
	for _, s := range shallow.Starts {
		mo, _ := strconv.ParseInt(strings.Split(s, "|")[1], 10, 64)
		if mo != 0 && mo < ms("2026-10-01T00:00:00Z") {
			t.Fatalf("shallow source queried for an old month: %v", shallow.Starts)
		}
	}
	files, err := plan.Build(store.MemoryReader{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := files[MonthPath(pair.ID, "2026-09")]; !ok {
		t.Fatalf("successful months must be published: %v", keys(files))
	}
	if _, ok := files[MonthPath(pair.ID, "2026-08")]; ok {
		t.Fatal("a failed month must not produce a file")
	}
	var meta Meta
	_ = json.Unmarshal(files[MetaFile], &meta)
	pi := meta.Backfill.Pairs[pair.ID]
	if pi.Status != StatusError || !strings.Contains(pi.Error, "2026-08") || !strings.Contains(pi.Months["2026-08"].Error, "429") || pi.Months["2026-09"].Fetched != 1 {
		t.Fatalf("backfill pair info: %+v", pi)
	}
}
