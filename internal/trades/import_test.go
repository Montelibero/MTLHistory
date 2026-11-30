package trades

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

// A record exactly as Horizon 30 returned it (validated against a live
// response); the import renderer must reproduce it byte for byte.
const horizonRecord = `{"timestamp":"1760767200000","trade_count":"1","base_volume":"3.2331871","counter_volume":"20.6368023","avg":"6.3828048","high":"6.3828048","high_r":{"n":"206368023","d":"32331871"},"low":"6.3828048","low_r":{"n":"206368023","d":"32331871"},"open":"6.3828048","open_r":{"n":"206368023","d":"32331871"},"close":"6.3828048","close_r":{"n":"206368023","d":"32331871"}}`

func TestRenderImportMatchesHorizon(t *testing.T) {
	row := ImportRow{Pair: pair.ID, Timestamp: 1760767200000, TradeCount: 1, BaseVolume: 32331871, CounterVolume: 206368023,
		OpenN: 206368023, OpenD: 32331871, HighN: 206368023, HighD: 32331871, LowN: 206368023, LowD: 32331871, CloseN: 206368023, CloseD: 32331871}
	got, err := RenderImport(row, res)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := jsoncanon.Compact([]byte(horizonRecord))
	if string(got) != string(want) {
		t.Fatalf("rendered:\n%s\nhorizon:\n%s", got, want)
	}
}

func TestRenderImportFormatting(t *testing.T) {
	if AmountString(20000000) != "2.0000000" || AmountString(92160) != "0.0092160" || AmountString(-5000000) != "-0.5000000" || AmountString(-1) != "-0.0000001" {
		t.Fatalf("amount formatting: %q %q %q %q", AmountString(20000000), AmountString(92160), AmountString(-5000000), AmountString(-1))
	}
	if s, _ := PriceString(1, 3); s != "0.3333333" {
		t.Fatalf("1/3 → %s", s)
	}
	if s, _ := PriceString(2, 3); s != "0.6666667" {
		t.Fatalf("2/3 → %s", s)
	}
	if s, _ := PriceString(1, 2000000); s != "0.0000005" {
		t.Fatalf("1/2000000 → %s", s)
	}
	if _, err := PriceString(1, 0); err == nil {
		t.Fatal("zero denominator must fail")
	}
	row := ImportRow{Pair: pair.ID, Timestamp: 1760767200000 + 1, TradeCount: 1, BaseVolume: 1, CounterVolume: 1}
	if _, err := RenderImport(row, res); err == nil || !strings.Contains(err.Error(), "aligned") {
		t.Fatalf("unaligned timestamp: %v", err)
	}
	row = ImportRow{Pair: pair.ID, Timestamp: 1760767200000, TradeCount: 1, BaseVolume: 0, CounterVolume: 1}
	if _, err := RenderImport(row, res); err == nil || !strings.Contains(err.Error(), "zero base volume") {
		t.Fatalf("zero base volume: %v", err)
	}
	// avg follows Horizon: float64 division formatted with 7 decimals
	row = ImportRow{Pair: pair.ID, Timestamp: 1760767200000, TradeCount: 3, BaseVolume: 30000000, CounterVolume: 20000000, OpenN: 2, OpenD: 3, HighN: 2, HighD: 3, LowN: 2, LowD: 3, CloseN: 2, CloseD: 3}
	got, _ := RenderImport(row, res)
	var m map[string]any
	_ = json.Unmarshal(got, &m)
	if m["avg"] != "0.6666667" || m["base_volume"] != "3.0000000" {
		t.Fatalf("avg/volume: %s", got)
	}
}

func TestParseImport(t *testing.T) {
	data := `[{"pair":"MTL-EURMTL","bucket":"1760767200000","trade_count":"1","base_volume":"32331871","counter_volume":"206368023","open_n":"206368023","open_d":"32331871","high_n":"206368023","high_d":"32331871","low_n":"206368023","low_d":"32331871","close_n":"206368023","close_d":"32331871"}]`
	rows, err := ParseImport([]byte(data))
	if err != nil || len(rows) != 1 || rows[0].Timestamp != 1760767200000 || rows[0].Pair != "MTL-EURMTL" || rows[0].HighD != 32331871 {
		t.Fatalf("parse: %v %+v", err, rows)
	}
	for _, bad := range []string{`[{"pair":"X","bucket":"abc"}]`, `[{"pair":"","bucket":"1"}]`, `{}`, `[{"pair":"MTL-EURMTL"}]`} {
		if _, err := ParseImport([]byte(bad)); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
	c := New(testClient(t, testutil.NewHorizonFake(t)), []config.Pair{pair}, res, "test", quiet())
	if _, err := NewImport(c, rows, "hubble", quiet()); err != nil {
		t.Fatal(err)
	}
	dup := append(rows, rows[0])
	if _, err := NewImport(c, dup, "hubble", quiet()); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate bucket: %v", err)
	}
	other := append([]ImportRow(nil), rows[0])
	other[0].Pair = "NOPE"
	if _, err := NewImport(c, other, "hubble", quiet()); err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("unknown pair: %v", err)
	}
}

func TestImportBuildMergesAndRecordsMeta(t *testing.T) {
	f := testutil.NewHorizonFake(t)
	c := New(testClient(t, f), []config.Pair{pair}, res, "test", quiet())
	r1 := ImportRow{Pair: pair.ID, Timestamp: ms("2024-05-10T10:00:00Z"), TradeCount: 2, BaseVolume: 100, CounterVolume: 700, OpenN: 7, OpenD: 1, HighN: 7, HighD: 1, LowN: 7, LowD: 1, CloseN: 7, CloseD: 1}
	r2 := ImportRow{Pair: pair.ID, Timestamp: ms("2026-10-05T10:00:00Z"), TradeCount: 5, BaseVolume: 999, CounterVolume: 5000, OpenN: 5, OpenD: 1, HighN: 5, HighD: 1, LowN: 5, LowD: 1, CloseN: 5, CloseD: 1}
	imp, err := NewImport(c, []ImportRow{r1, r2}, "hubble", quiet())
	if err != nil {
		t.Fatal(err)
	}
	if fresh, _, _ := imp.Fresh(store.MemoryReader{}, now); fresh {
		t.Fatal("import is never fresh")
	}
	plan, err := imp.Fetch(context.Background(), store.MemoryReader{}, now, store.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Message() != "trades: import hubble 2024-05..2026-10" {
		t.Fatalf("message: %s", plan.Message())
	}
	// Existing October 2026 file from Horizon keeps its record and gains the imported one.
	existing := testutil.AggJSON(ms("2026-10-05T10:00:00Z"), 1, "1", "")
	extra := testutil.AggJSON(ms("2026-10-20T10:00:00Z"), 3, "3", "")
	read := store.MemoryReader{
		MonthPath(pair.ID, "2026-10"): jsoncanon.ArrayFile([][]byte{canon(t, existing), canon(t, extra)}),
		MetaFile:                      []byte(`{"resolution_minutes":15,"date":"2026-11-29","pairs":{"MTL-EURMTL":{"status":"ok","date":"2026-11-29"}},"backfill":{"from":"2025-10","to":"2026-11","updated_at":"x","collector":"github-actions","pairs":{}}}`),
	}
	files, err := plan.Build(read)
	if err != nil {
		t.Fatal(err)
	}
	if string(files[MonthPath(pair.ID, "2024-05")]) != string(jsoncanon.ArrayFile([][]byte{mustRender(t, r1)})) {
		t.Fatalf("2024-05 must be created: %s", files[MonthPath(pair.ID, "2024-05")])
	}
	oct := string(files[MonthPath(pair.ID, "2026-10")])
	if strings.Count(oct, `"timestamp"`) != 2 || !strings.Contains(oct, `"trade_count":"5"`) || !strings.Contains(oct, `"trade_count":"3"`) {
		t.Fatalf("October: imported record replaces the Horizon one, others kept: %s", oct)
	}
	var meta Meta
	if err := json.Unmarshal(files[MetaFile], &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Date != "2026-11-29" || meta.Backfill == nil || meta.Backfill.From != "2025-10" || meta.Imports == nil || meta.Imports["hubble"] == nil {
		t.Fatalf("meta: %s", files[MetaFile])
	}
	pi := meta.Imports["hubble"].Pairs[pair.ID]
	if pi.Status != StatusOK || pi.Source != "hubble" || pi.FirstTimestamp != "2024-05-10T10:00:00Z" || !pi.Months["2024-05"].Changed || !pi.Months["2026-10"].Changed || pi.Months["2026-10"].Total != 2 {
		t.Fatalf("import info: %+v", pi)
	}
	// Idempotent: nothing changes when applied on the result.
	after := store.MemoryReader{}
	for k, v := range read {
		after[k] = v
	}
	for k, v := range files {
		after[k] = v
	}
	files2, err := plan.Build(after)
	if err != nil {
		t.Fatal(err)
	}
	for p := range files2 {
		if p != MetaFile {
			t.Fatalf("second import must not touch data files: %v", keys(files2))
		}
	}
}

func canon(t *testing.T, raw string) []byte {
	t.Helper()
	b, err := jsoncanon.Compact([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustRender(t *testing.T, r ImportRow) []byte {
	t.Helper()
	b, err := RenderImport(r, res)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var _ = os.Getenv
var _ = filepath.Separator
var _ = time.Second
