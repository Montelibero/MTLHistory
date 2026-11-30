// Package trades maintains the monthly 15-minute trade aggregation files and
// their monitoring metadata.
package trades

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"sort"
	"strconv"
	"time"

	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/horizon"
	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
)

const (
	Dir           = "trades"
	MetaFile      = Dir + "/meta.json"
	ResolutionDir = "15m"

	StatusOK    = "ok"
	StatusError = "error"
)

// UTCDate formats a time as YYYY-MM-DD.
func UTCDate(t time.Time) string { return t.UTC().Format("2006-01-02") }

// MonthPath returns the data-relative path of a monthly file.
func MonthPath(pairID, month string) string {
	return Dir + "/" + pairID + "/" + ResolutionDir + "/" + month + ".json"
}

// Window is a half-open [Start,End) UTC range of one calendar month.
type Window struct {
	Month string
	Start time.Time
	End   time.Time
}

// Windows returns the ranges every run updates: the whole previous month and
// the current month up to the start of the current unfinished interval.
func Windows(now time.Time, resolution time.Duration) []Window {
	now = now.UTC()
	cur := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	prev := cur.AddDate(0, -1, 0)
	end := now.Truncate(resolution)
	ws := []Window{{Month: prev.Format("2006-01"), Start: prev, End: cur}}
	if end.After(cur) {
		ws = append(ws, Window{Month: cur.Format("2006-01"), Start: cur, End: end})
	}
	return ws
}

// StartMS returns the inclusive start in milliseconds.
func (w Window) StartMS() string { return strconv.FormatInt(w.Start.UnixMilli(), 10) }

// EndMS returns the exclusive end in milliseconds.
func (w Window) EndMS() string { return strconv.FormatInt(w.End.UnixMilli(), 10) }

// Meta is data/trades/meta.json.
type Meta struct {
	ResolutionMinutes int                   `json:"resolution_minutes"`
	Date              string                `json:"date"` // UTC date of the last run where every configured pair succeeded
	UpdatedAt         string                `json:"updated_at"`
	Window            *MetaWindow           `json:"window,omitempty"`
	Collector         string                `json:"collector"`
	Pairs             map[string]PairStatus `json:"pairs"`
	// Backfill describes the last historical backfill (see Backfill); it is
	// preserved by the daily runs.
	Backfill *BackfillInfo `json:"backfill,omitempty"`
	// Imports describes historical imports from external sources (for example
	// "hubble"); preserved by the daily runs.
	Imports map[string]*BackfillInfo `json:"imports,omitempty"`
}

// BackfillInfo is the backfill section of the metadata.
type BackfillInfo struct {
	UpdatedAt string                      `json:"updated_at"`
	From      string                      `json:"from"` // first month covered, YYYY-MM
	To        string                      `json:"to"`   // last month covered, YYYY-MM
	Collector string                      `json:"collector"`
	Pairs     map[string]BackfillPairInfo `json:"pairs"`
}

// BackfillPairInfo is the backfill outcome of one pair.
type BackfillPairInfo struct {
	Status         string                 `json:"status"`
	FirstTimestamp string                 `json:"first_timestamp,omitempty"` // earliest aggregation seen on any source
	Source         string                 `json:"source,omitempty"`          // label of the source that reported it
	Months         map[string]MonthStatus `json:"months,omitempty"`
	Error          string                 `json:"error,omitempty"`
}

// MetaWindow is the coverage of the last run.
type MetaWindow struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// PairStatus is the per-pair state.
type PairStatus struct {
	Status       string                 `json:"status"`
	Date         string                 `json:"date,omitempty"` // UTC date of the last successful update
	UpdatedAt    string                 `json:"updated_at,omitempty"`
	Base         string                 `json:"base,omitempty"`
	Counter      string                 `json:"counter,omitempty"`
	Error        string                 `json:"error,omitempty"`
	DepthWarning bool                   `json:"depth_warning,omitempty"`
	Months       map[string]MonthStatus `json:"months,omitempty"`
}

// MonthStatus is the per-month outcome of the last run.
type MonthStatus struct {
	Fetched      int    `json:"fetched"`
	Total        int    `json:"total"`
	Changed      bool   `json:"changed"`
	DepthWarning bool   `json:"depth_warning,omitempty"`
	Error        string `json:"error,omitempty"`
}

// ReadMeta reads trades/meta.json from a state. An unreadable file yields an
// error with ok=true.
func ReadMeta(read store.Reader) (Meta, bool, error) {
	raw, ok, err := read.ReadFile(MetaFile)
	if err != nil || !ok {
		return Meta{}, ok, err
	}
	var m Meta
	if err := json.Unmarshal(raw, &m); err != nil {
		return Meta{}, true, fmt.Errorf("%s: %w", MetaFile, err)
	}
	return m, true, nil
}

// Collector implements the trades module.
type Collector struct {
	client     *horizon.Client
	pairs      []config.Pair
	resolution time.Duration
	collector  string
	log        *slog.Logger
}

// New creates a collector.
func New(client *horizon.Client, pairs []config.Pair, resolution time.Duration, collector string, log *slog.Logger) *Collector {
	return &Collector{client: client, pairs: pairs, resolution: resolution, collector: collector, log: log.With("module", "trades")}
}

// Name implements store.Module.
func (c *Collector) Name() string { return Dir }

// FreshPairs reports which pairs already have today's successful result.
func (c *Collector) FreshPairs(read store.Reader, now time.Time) (fresh map[string]bool, why string, err error) {
	fresh = map[string]bool{}
	m, ok, err := ReadMeta(read)
	if err != nil {
		c.log.Warn("existing meta is unreadable, treating as not fresh", "err", err)
		return fresh, "", nil
	}
	today := UTCDate(now)
	stale := 0
	for _, p := range c.pairs {
		st, ok := m.Pairs[p.ID]
		if ok && st.Status == StatusOK && st.Date == today {
			fresh[p.ID] = true
			continue
		}
		stale++
	}
	if !ok {
		return fresh, "no trades metadata yet", nil
	}
	if stale == 0 {
		return fresh, "all pairs already updated for " + today, nil
	}
	return fresh, fmt.Sprintf("%d of %d pairs are not updated for %s", stale, len(c.pairs), today), nil
}

// Fresh implements store.Module.
func (c *Collector) Fresh(read store.Reader, now time.Time) (bool, string, error) {
	fresh, why, err := c.FreshPairs(read, now)
	if err != nil {
		return false, "", err
	}
	return len(fresh) == len(c.pairs), why, nil
}

// Fetch implements store.Module.
func (c *Collector) Fetch(ctx context.Context, read store.Reader, now time.Time, opts store.FetchOptions) (store.Plan, error) {
	fresh, _, err := c.FreshPairs(read, now)
	if err != nil {
		return nil, err
	}
	windows := Windows(now, c.resolution)
	plan := &Plan{c: c, now: now, windows: windows}
	var errs []error
	for _, p := range c.pairs {
		if fresh[p.ID] && !opts.Force {
			c.log.Info("pair already updated today, skipping", "pair", p.ID)
			plan.skipped = append(plan.skipped, p)
			continue
		}
		started := time.Now().UTC()
		r := c.fetchPair(ctx, p, windows)
		r.StartedAt, r.CompletedAt = started, time.Now().UTC()
		if r.Err != nil {
			c.log.Error("pair failed", "pair", p.ID, "err", r.Err)
			errs = append(errs, r.Err)
		} else {
			c.log.Info("pair collected", "pair", p.ID, "duration", r.CompletedAt.Sub(r.StartedAt).Round(time.Millisecond))
		}
		plan.results = append(plan.results, r)
	}
	plan.Stats = c.client.Stats()
	return plan, errors.Join(errs...)
}

type monthSink struct {
	window    Window
	resMS     int64
	records   map[int64][]byte
	dropped   int
	unaligned int
	log       *slog.Logger
}

func (s *monthSink) Reset() {
	s.records = map[int64][]byte{}
	s.dropped = 0
	s.unaligned = 0
}

func (s *monthSink) Add(records []json.RawMessage) error {
	start, end := s.window.Start.UnixMilli(), s.window.End.UnixMilli()
	for _, raw := range records {
		ts, err := horizon.Timestamp(raw)
		if err != nil {
			return fmt.Errorf("invalid trade aggregation: %w", err)
		}
		if ts < start || ts >= end {
			s.dropped++
			continue
		}
		if ts%s.resMS != 0 {
			s.unaligned++
		}
		canonical, err := jsoncanon.Compact(raw)
		if err != nil {
			return fmt.Errorf("trade aggregation %d: %w", ts, err)
		}
		s.records[ts] = canonical
	}
	return nil
}

func (c *Collector) fetchPair(ctx context.Context, p config.Pair, windows []Window) PairResult {
	r := PairResult{Pair: p, Months: map[string]*monthSink{}}
	for _, w := range windows {
		sink, err := c.fetchWindow(ctx, p, w)
		if err != nil {
			r.Err = fmt.Errorf("pair %s month %s: %w", p.ID, w.Month, err)
			return r
		}
		c.logWindowResult(p, w, sink)
		r.Months[w.Month] = sink
	}
	return r
}

// pairParams builds the trade_aggregations query for a pair and window.
func (c *Collector) pairParams(p config.Pair, w Window) url.Values {
	params := url.Values{}
	p.Base.SetParams("base", params)
	p.Counter.SetParams("counter", params)
	params.Set("resolution", strconv.FormatInt(c.resolution.Milliseconds(), 10))
	params.Set("start_time", w.StartMS())
	params.Set("end_time", w.EndMS())
	return params
}

func (c *Collector) logWindowResult(p config.Pair, w Window, sink *monthSink) {
	if sink.dropped > 0 || sink.unaligned > 0 {
		c.log.Warn("trade aggregations outside the requested window or unaligned were ignored",
			"pair", p.ID, "month", w.Month, "dropped", sink.dropped, "unaligned", sink.unaligned)
	}
	c.log.Info("month collected", "pair", p.ID, "month", w.Month, "aggregations", len(sink.records), "range", w.Start.Format(time.RFC3339)+".."+w.End.Format(time.RFC3339))
}

// fetchWindow downloads one [start,end) window of a pair with failover.
func (c *Collector) fetchWindow(ctx context.Context, p config.Pair, w Window) (*monthSink, error) {
	return c.fetchWindowFrom(ctx, p, w, nil)
}

// fetchWindowFrom is fetchWindow restricted to the given source indexes.
func (c *Collector) fetchWindowFrom(ctx context.Context, p config.Pair, w Window, only []int) (*monthSink, error) {
	sink := &monthSink{window: w, resMS: c.resolution.Milliseconds(), records: map[int64][]byte{}, log: c.log}
	req := horizon.Request{Path: "/trade_aggregations", Params: c.pairParams(p, w), Pager: horizon.NewStartTimePager(c.resolution, w.End), Only: only}
	if err := c.client.FetchAll(ctx, req, sink); err != nil {
		return nil, fmt.Errorf("pair %s month %s: %w", p.ID, w.Month, err)
	}
	return sink, nil
}

// PairResult is the fetched data of one pair.
type PairResult struct {
	Pair        config.Pair
	Months      map[string]*monthSink
	Err         error
	StartedAt   time.Time
	CompletedAt time.Time
}

// Plan is a prepared trades update.
type Plan struct {
	c       *Collector
	now     time.Time
	windows []Window
	results []PairResult
	skipped []config.Pair
	Stats   horizon.Stats
}

// Module implements store.Plan.
func (p *Plan) Module() string { return Dir }

// Message implements store.Plan.
func (p *Plan) Message() string { return "trades: update " + UTCDate(p.now) }

// Fresh implements store.Plan.
func (p *Plan) Fresh(read store.Reader) (bool, string, error) {
	return p.c.Fresh(read, p.now)
}

// Build implements store.Plan: merges fetched aggregations into the monthly
// files of the current state (new records replace old ones by timestamp,
// nothing is ever removed) and rewrites the metadata.
func (p *Plan) Build(read store.Reader) (map[string][]byte, error) {
	files := map[string][]byte{}
	meta, ok, err := ReadMeta(read)
	if err != nil {
		p.c.log.Warn("existing meta is unreadable, it will be replaced", "err", err)
		meta = Meta{}
		ok = false
	}
	if !ok || meta.Pairs == nil {
		meta.Pairs = map[string]PairStatus{}
	}
	today := UTCDate(p.now)
	nowStr := p.now.Format(time.RFC3339)
	meta.ResolutionMinutes = int(p.c.resolution / time.Minute)
	meta.Collector = p.c.collector
	if n := len(p.windows); n > 0 {
		meta.Window = &MetaWindow{From: p.windows[0].Start.Format(time.RFC3339), To: p.windows[n-1].End.Format(time.RFC3339)}
	}

	allOK := true
	for _, r := range p.results {
		id := r.Pair.ID
		st, ok := meta.Pairs[id]
		if !ok || st.Status == "" {
			st = PairStatus{}
		}
		st.Base, st.Counter = r.Pair.Base.String(), r.Pair.Counter.String()
		st.UpdatedAt = nowStr
		if r.Err != nil {
			allOK = false
			st.Status, st.Error, st.Months, st.DepthWarning = StatusError, r.Err.Error(), nil, false
			meta.Pairs[id] = st
			continue
		}
		months := map[string]MonthStatus{}
		depth := false
		failed := ""
		for _, w := range p.windows {
			sink := r.Months[w.Month]
			if sink == nil {
				failed = fmt.Sprintf("month %s was not collected", w.Month)
				break
			}
			path := MonthPath(id, w.Month)
			existing, have, err := read.ReadFile(path)
			if err != nil {
				return nil, err
			}
			merged, info, err := Merge(existing, have, sink.records, w)
			if err != nil {
				failed = fmt.Sprintf("month %s: %v", w.Month, err)
				break
			}
			months[w.Month] = MonthStatus{Fetched: info.Fetched, Total: info.Total, Changed: info.Changed, DepthWarning: info.DepthWarning}
			depth = depth || info.DepthWarning
			if info.DepthWarning {
				p.c.log.Warn("source returned fewer aggregations than the archive holds for the range; existing records kept (possible history depth limit)",
					"pair", id, "month", w.Month, "fetched", info.Fetched, "in_archive", info.InRange)
			}
			if info.Changed {
				files[path] = merged
			}
		}
		if failed != "" {
			allOK = false
			st.Status, st.Error, st.Months, st.DepthWarning = StatusError, failed, nil, false
			meta.Pairs[id] = st
			p.c.log.Error("pair not published", "pair", id, "err", failed)
			continue
		}
		st.Status, st.Error, st.Date, st.Months, st.DepthWarning = StatusOK, "", today, months, depth
		meta.Pairs[id] = st
	}
	if allOK {
		meta.Date = today
	}
	meta.UpdatedAt = nowStr
	metaBytes, err := jsoncanon.EncodeLine(meta)
	if err != nil {
		return nil, err
	}
	files[MetaFile] = metaBytes
	return files, nil
}

// MergeInfo describes the outcome of Merge.
type MergeInfo struct {
	Changed      bool
	Existing     int  // records in the existing file
	InRange      int  // existing records inside the window
	Fetched      int  // new records
	Total        int  // records in the result
	DepthWarning bool // the source returned fewer records than the archive already had in range
}

// Merge combines fetched records with an existing monthly file by timestamp.
// A new record replaces an old one with the same timestamp; old records are
// never removed.
func Merge(existing []byte, have bool, fetched map[int64][]byte, w Window) ([]byte, MergeInfo, error) {
	info := MergeInfo{Fetched: len(fetched), Changed: !have && len(fetched) > 0}
	byTS := map[int64][]byte{}
	if have {
		recs, err := jsoncanon.ParseArray(existing)
		if err != nil {
			return nil, info, fmt.Errorf("%s: %w", "existing file", err)
		}
		start, end := w.Start.UnixMilli(), w.End.UnixMilli()
		for i, r := range recs {
			ts, err := horizon.Timestamp(r)
			if err != nil {
				return nil, info, fmt.Errorf("existing record %d: %w", i, err)
			}
			canonical, err := jsoncanon.Compact(r)
			if err != nil {
				return nil, info, fmt.Errorf("existing record %d: %w", i, err)
			}
			byTS[ts] = canonical
			if ts >= start && ts < end {
				info.InRange++
			}
		}
		info.Existing = len(recs)
	}
	for ts, r := range fetched {
		canonical, err := jsoncanon.Compact(r)
		if err != nil {
			return nil, info, fmt.Errorf("fetched record %d: %w", ts, err)
		}
		byTS[ts] = canonical
	}
	info.DepthWarning = info.Fetched < info.InRange
	if len(byTS) == 0 {
		if !have {
			return nil, info, nil // nothing to archive for this month
		}
	}
	tsList := make([]int64, 0, len(byTS))
	for ts := range byTS {
		tsList = append(tsList, ts)
	}
	sort.Slice(tsList, func(i, j int) bool { return tsList[i] < tsList[j] })
	out := make([][]byte, 0, len(tsList))
	for _, ts := range tsList {
		out = append(out, byTS[ts])
	}
	content := jsoncanon.ArrayFile(out)
	info.Total = len(out)
	info.Changed = !have || string(content) != string(existing)
	return content, info, nil
}

var _ store.Module = (*Collector)(nil)
var _ store.Plan = (*Plan)(nil)
