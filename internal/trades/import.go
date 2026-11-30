package trades

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
)

// ImportRow is one aggregation bucket produced outside Horizon. Currently the
// only producer is a BigQuery query over the public Hubble dataset
// (crypto-stellar.crypto_stellar.history_trades) that reproduces Horizon's
// aggregation exactly (validated bucket-by-bucket against Horizon).
type ImportRow struct {
	Pair           string
	Timestamp      int64 // milliseconds, aligned to the resolution
	TradeCount     int64
	BaseVolume     int64 // stroops
	CounterVolume  int64 // stroops
	OpenN, OpenD   int64
	HighN, HighD   int64
	LowN, LowD     int64
	CloseN, CloseD int64
}

type importRowRaw struct {
	Pair          string `json:"pair"`
	Bucket        string `json:"bucket"`
	TradeCount    string `json:"trade_count"`
	BaseVolume    string `json:"base_volume"`
	CounterVolume string `json:"counter_volume"`
	OpenN         string `json:"open_n"`
	OpenD         string `json:"open_d"`
	HighN         string `json:"high_n"`
	HighD         string `json:"high_d"`
	LowN          string `json:"low_n"`
	LowD          string `json:"low_d"`
	CloseN        string `json:"close_n"`
	CloseD        string `json:"close_d"`
}

// ParseImport reads the JSON array produced by `bq query --format=json`.
func ParseImport(data []byte) ([]ImportRow, error) {
	var raw []importRowRaw
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("import file: %w", err)
	}
	out := make([]ImportRow, 0, len(raw))
	for i, r := range raw {
		row := ImportRow{Pair: r.Pair}
		ints := []*int64{&row.Timestamp, &row.TradeCount, &row.BaseVolume, &row.CounterVolume, &row.OpenN, &row.OpenD, &row.HighN, &row.HighD, &row.LowN, &row.LowD, &row.CloseN, &row.CloseD}
		strs := []string{r.Bucket, r.TradeCount, r.BaseVolume, r.CounterVolume, r.OpenN, r.OpenD, r.HighN, r.HighD, r.LowN, r.LowD, r.CloseN, r.CloseD}
		for k, s := range strs {
			v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("import file: row %d: field %d (%q): %w", i, k, s, err)
			}
			*ints[k] = v
		}
		if row.Pair == "" {
			return nil, fmt.Errorf("import file: row %d: empty pair", i)
		}
		out = append(out, row)
	}
	return out, nil
}

// AmountString formats an amount in stroops the way Horizon does (7 decimals).
func AmountString(stroops int64) string {
	sign := ""
	if stroops < 0 {
		sign, stroops = "-", -stroops
	}
	return fmt.Sprintf("%s%d.%07d", sign, stroops/10_000_000, stroops%10_000_000)
}

// PriceString formats a rational price like Horizon (big.Rat.FloatString(7)).
func PriceString(n, d int64) (string, error) {
	if d == 0 {
		return "", errors.New("price with zero denominator")
	}
	return new(big.Rat).SetFrac64(n, d).FloatString(7), nil
}

// RenderImport converts a row into the Horizon trade aggregation record.
func RenderImport(row ImportRow, resolution time.Duration) ([]byte, error) {
	if row.Timestamp <= 0 || row.Timestamp%resolution.Milliseconds() != 0 {
		return nil, fmt.Errorf("pair %s: timestamp %d is not aligned to the resolution", row.Pair, row.Timestamp)
	}
	if row.BaseVolume == 0 {
		return nil, fmt.Errorf("pair %s: bucket %d has zero base volume", row.Pair, row.Timestamp)
	}
	type price struct {
		N string `json:"n"`
		D string `json:"d"`
	}
	mk := func(n, d int64) (price, string, error) {
		s, err := PriceString(n, d)
		if err != nil {
			return price{}, "", fmt.Errorf("pair %s: bucket %d: %w", row.Pair, row.Timestamp, err)
		}
		return price{N: strconv.FormatInt(n, 10), D: strconv.FormatInt(d, 10)}, s, nil
	}
	highR, high, err := mk(row.HighN, row.HighD)
	if err != nil {
		return nil, err
	}
	lowR, low, err := mk(row.LowN, row.LowD)
	if err != nil {
		return nil, err
	}
	openR, open, err := mk(row.OpenN, row.OpenD)
	if err != nil {
		return nil, err
	}
	closeR, close, err := mk(row.CloseN, row.CloseD)
	if err != nil {
		return nil, err
	}
	rec := struct {
		Timestamp     string `json:"timestamp"`
		TradeCount    string `json:"trade_count"`
		BaseVolume    string `json:"base_volume"`
		CounterVolume string `json:"counter_volume"`
		Average       string `json:"avg"`
		HighR         price  `json:"high_r"`
		High          string `json:"high"`
		LowR          price  `json:"low_r"`
		Low           string `json:"low"`
		OpenR         price  `json:"open_r"`
		Open          string `json:"open"`
		CloseR        price  `json:"close_r"`
		Close         string `json:"close"`
	}{
		Timestamp:     strconv.FormatInt(row.Timestamp, 10),
		TradeCount:    strconv.FormatInt(row.TradeCount, 10),
		BaseVolume:    AmountString(row.BaseVolume),
		CounterVolume: AmountString(row.CounterVolume),
		Average:       strconv.FormatFloat(float64(row.CounterVolume)/float64(row.BaseVolume), 'f', 7, 64),
		HighR:         highR, High: high,
		LowR: lowR, Low: low,
		OpenR: openR, Open: open,
		CloseR: closeR, Close: close,
	}
	// canonical form: keys sorted like the Horizon records in the archive
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	return jsoncanon.Compact(raw)
}

// Import merges externally produced aggregations into the monthly files.
type Import struct {
	c        *Collector
	rows     []ImportRow
	source   string
	log      *slog.Logger
	fetched  map[string]map[string]map[int64][]byte // pair → month → ts → record
	windowOf map[string]map[string]Window
}

// NewImport prepares an import of rows from the named source (for example
// "hubble"). Rows referencing unconfigured pairs are rejected.
func NewImport(c *Collector, rows []ImportRow, source string, log *slog.Logger) (*Import, error) {
	known := map[string]bool{}
	for _, p := range c.pairs {
		known[p.ID] = true
	}
	imp := &Import{c: c, rows: rows, source: source, log: log.With("module", "trades-import"), fetched: map[string]map[string]map[int64][]byte{}, windowOf: map[string]map[string]Window{}}
	seen := map[string]map[int64]bool{}
	for _, row := range rows {
		if !known[row.Pair] {
			return nil, fmt.Errorf("row for pair %q which is not configured", row.Pair)
		}
		rec, err := RenderImport(row, c.resolution)
		if err != nil {
			return nil, err
		}
		month := time.UnixMilli(row.Timestamp).UTC().Format("2006-01")
		if imp.fetched[row.Pair] == nil {
			imp.fetched[row.Pair] = map[string]map[int64][]byte{}
			imp.windowOf[row.Pair] = map[string]Window{}
			seen[row.Pair] = map[int64]bool{}
		}
		if seen[row.Pair][row.Timestamp] {
			return nil, fmt.Errorf("pair %s: duplicate bucket %d in the import file", row.Pair, row.Timestamp)
		}
		seen[row.Pair][row.Timestamp] = true
		if imp.fetched[row.Pair][month] == nil {
			first := time.UnixMilli(row.Timestamp).UTC()
			start := time.Date(first.Year(), first.Month(), 1, 0, 0, 0, 0, time.UTC)
			imp.windowOf[row.Pair][month] = Window{Month: month, Start: start, End: start.AddDate(0, 1, 0)}
			imp.fetched[row.Pair][month] = map[int64][]byte{}
		}
		imp.fetched[row.Pair][month][row.Timestamp] = rec
	}
	return imp, nil
}

// Name implements store.Module.
func (im *Import) Name() string { return "trades-import" }

// Fresh implements store.Module: an import is always explicit.
func (im *Import) Fresh(store.Reader, time.Time) (bool, string, error) {
	return false, "import is always explicit", nil
}

// Fetch implements store.Module: the data is already in memory.
func (im *Import) Fetch(context.Context, store.Reader, time.Time, store.FetchOptions) (store.Plan, error) {
	plan := &ImportPlan{c: im.c, source: im.source, log: im.log, fetched: im.fetched, windowOf: im.windowOf}
	for _, p := range im.c.pairs {
		m := im.fetched[p.ID]
		if len(m) == 0 {
			continue
		}
		months := make([]string, 0, len(m))
		for mo := range m {
			months = append(months, mo)
		}
		sort.Strings(months)
		n := 0
		for _, mo := range months {
			n += len(m[mo])
		}
		im.log.Info("import rows loaded", "pair", p.ID, "months", len(months), "range", months[0]+".."+months[len(months)-1], "buckets", n)
	}
	return plan, nil
}

// ImportPlan is a prepared import.
type ImportPlan struct {
	c        *Collector
	source   string
	log      *slog.Logger
	fetched  map[string]map[string]map[int64][]byte
	windowOf map[string]map[string]Window
}

// Module implements store.Plan.
func (p *ImportPlan) Module() string { return Dir }

func (p *ImportPlan) rangeMonths() (string, string) {
	from, to := "", ""
	for _, m := range p.fetched {
		for mo := range m {
			if from == "" || mo < from {
				from = mo
			}
			if mo > to {
				to = mo
			}
		}
	}
	return from, to
}

// Message implements store.Plan.
func (p *ImportPlan) Message() string {
	from, to := p.rangeMonths()
	return "trades: import " + p.source + " " + from + ".." + to
}

// Fresh implements store.Plan: never fresh.
func (p *ImportPlan) Fresh(store.Reader) (bool, string, error) { return false, "", nil }

// Build implements store.Plan: merges every imported bucket into the monthly
// file of the current state (new replaces old by timestamp, nothing is
// removed) and records the outcome in meta.imports[source].
func (p *ImportPlan) Build(read store.Reader) (map[string][]byte, error) {
	files := map[string][]byte{}
	meta, ok, err := ReadMeta(read)
	if err != nil {
		p.log.Warn("existing meta is unreadable, it will be replaced", "err", err)
		meta, ok = Meta{}, false
	}
	if !ok || meta.Pairs == nil {
		meta.Pairs = map[string]PairStatus{}
	}
	from, to := p.rangeMonths()
	info := &BackfillInfo{UpdatedAt: time.Now().UTC().Format(time.RFC3339), From: from, To: to, Collector: p.c.collector, Pairs: map[string]BackfillPairInfo{}}
	if meta.Imports == nil {
		meta.Imports = map[string]*BackfillInfo{}
	}
	for _, pr := range p.c.pairs {
		months := p.fetched[pr.ID]
		if len(months) == 0 {
			if prev := meta.Imports[p.source]; prev != nil {
				if pi, ok := prev.Pairs[pr.ID]; ok {
					info.Pairs[pr.ID] = pi // keep the previous outcome of this pair
				}
			}
			continue
		}
		pi := BackfillPairInfo{Status: StatusOK, Source: p.source, Months: map[string]MonthStatus{}}
		list := make([]string, 0, len(months))
		for mo := range months {
			list = append(list, mo)
		}
		sort.Strings(list)
		if len(list) > 0 {
			first := time.UnixMilli(minTS(months[list[0]])).UTC()
			pi.FirstTimestamp = first.Format(time.RFC3339)
		}
		for _, mo := range list {
			path := MonthPath(pr.ID, mo)
			existing, have, err := read.ReadFile(path)
			if err != nil {
				return nil, err
			}
			w := p.windowOf[pr.ID][mo]
			merged, mi, err := Merge(existing, have, months[mo], w)
			if err != nil {
				pi.Status, pi.Error, pi.Months = StatusError, fmt.Sprintf("month %s: %v", mo, err), nil
				break
			}
			pi.Months[mo] = MonthStatus{Fetched: mi.Fetched, Total: mi.Total, Changed: mi.Changed, DepthWarning: mi.DepthWarning}
			if mi.Changed {
				files[path] = merged
			}
		}
		info.Pairs[pr.ID] = pi
	}
	meta.Imports[p.source] = info
	metaBytes, err := jsoncanon.EncodeLine(meta)
	if err != nil {
		return nil, err
	}
	files[MetaFile] = metaBytes
	return files, nil
}

func minTS(m map[int64][]byte) int64 {
	min := int64(0)
	for ts := range m {
		if min == 0 || ts < min {
			min = ts
		}
	}
	return min
}

var _ store.Module = (*Import)(nil)
var _ store.Plan = (*ImportPlan)(nil)
