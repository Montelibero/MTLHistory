package trades

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"time"

	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/horizon"
	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
)

// Backfill implements a one-off historical import: every month from the
// earliest aggregation a source has for the pair up to the current closed
// interval. It is idempotent (merges by timestamp, identical files are not
// rewritten) and is meant to be run once when a pair is added to the
// configuration, or again after a source has extended its history.
type Backfill struct {
	c   *Collector
	log *slog.Logger
}

// NewBackfill creates a backfill module on top of a trades collector.
func NewBackfill(c *Collector) *Backfill {
	return &Backfill{c: c, log: c.log.With("module", "trades-backfill")}
}

// Name implements store.Module.
func (b *Backfill) Name() string { return "trades-backfill" }

// Fresh implements store.Module: a backfill is always an explicit request.
func (b *Backfill) Fresh(store.Reader, time.Time) (bool, string, error) {
	return false, "backfill is always explicit", nil
}

// BackfillWindows returns one window per month from the month of the first
// aggregation up to now; the last window ends at the start of the current
// unfinished interval.
func BackfillWindows(first int64, now time.Time, resolution time.Duration) []Window {
	now = now.UTC()
	end := now.Truncate(resolution)
	firstMonth := time.Date(time.UnixMilli(first).UTC().Year(), time.UnixMilli(first).UTC().Month(), 1, 0, 0, 0, 0, time.UTC)
	var ws []Window
	for m := firstMonth; m.Before(end); m = m.AddDate(0, 1, 0) {
		wEnd := m.AddDate(0, 1, 0)
		if wEnd.After(end) {
			wEnd = end
		}
		ws = append(ws, Window{Month: m.Format("2006-01"), Start: m, End: wEnd})
	}
	return ws
}

// firstTimestamp asks every source for the earliest aggregation of the pair
// and returns the minimum, so that a source with a short history never
// truncates the range. The label of the source that reported it is returned.
func (c *Collector) firstTimestamp(ctx context.Context, p config.Pair, now time.Time) (int64, string, error) {
	params := url.Values{}
	p.Base.SetParams("base", params)
	p.Counter.SetParams("counter", params)
	params.Set("resolution", strconv.FormatInt(c.resolution.Milliseconds(), 10))
	params.Set("start_time", "0")
	params.Set("end_time", strconv.FormatInt(now.UnixMilli(), 10))
	params.Set("limit", "1")
	params.Set("order", "asc")
	var min int64
	var label string
	var lastErr error
	for i, src := range c.client.Sources() {
		if err := c.client.CheckNetwork(ctx, i); err != nil {
			lastErr = fmt.Errorf("%s: %w", src.Label, err)
			continue
		}
		body, err := c.client.Get(ctx, i, "/trade_aggregations", params)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", src.Label, err)
			continue
		}
		records, err := horizon.ParsePage(body)
		if err != nil {
			lastErr = fmt.Errorf("%s: invalid response: %w", src.Label, err)
			continue
		}
		if len(records) == 0 {
			continue
		}
		ts, err := horizon.Timestamp(records[0])
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", src.Label, err)
			continue
		}
		if min == 0 || ts < min {
			min, label = ts, src.Label
		}
	}
	if min == 0 {
		if lastErr == nil {
			lastErr = errors.New("no source has any aggregation for the pair")
		}
		return 0, "", lastErr
	}
	return min, label, nil
}

type backfillPair struct {
	first   int64
	source  string
	months  map[string]*monthSink
	windows []Window
	err     error
}

// Fetch implements store.Module.
func (b *Backfill) Fetch(ctx context.Context, read store.Reader, now time.Time, _ store.FetchOptions) (store.Plan, error) {
	plan := &BackfillPlan{c: b.c, log: b.log, now: now, pairs: map[string]*backfillPair{}}
	var errs []error
	for _, p := range b.c.pairs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		first, src, err := b.c.firstTimestamp(ctx, p, now)
		if err != nil {
			b.log.Error("pair backfill failed", "pair", p.ID, "err", err)
			plan.pairs[p.ID] = &backfillPair{err: fmt.Errorf("pair %s: earliest aggregation: %w", p.ID, err)}
			errs = append(errs, plan.pairs[p.ID].err)
			continue
		}
		windows := BackfillWindows(first, now, b.c.resolution)
		b.log.Info("pair history starts", "pair", p.ID, "first_timestamp", time.UnixMilli(first).UTC().Format(time.RFC3339), "source", src, "months", len(windows))
		bp := &backfillPair{first: first, source: src, windows: windows, months: map[string]*monthSink{}}
		plan.pairs[p.ID] = bp
		for _, w := range windows {
			sink, err := b.c.fetchWindow(ctx, p, w)
			if err != nil {
				b.log.Error("month backfill failed", "pair", p.ID, "month", w.Month, "err", err)
				bp.err = err
				errs = append(errs, err)
				break
			}
			b.c.logWindowResult(p, w, sink)
			if len(sink.records) == 0 {
				b.log.Warn("source returned no aggregations for a month inside the known history", "pair", p.ID, "month", w.Month)
			}
			bp.months[w.Month] = sink
		}
	}
	plan.Stats = b.c.client.Stats()
	return plan, errors.Join(errs...)
}

// BackfillPlan is a prepared historical import.
type BackfillPlan struct {
	c     *Collector
	log   *slog.Logger
	now   time.Time
	pairs map[string]*backfillPair
	Stats horizon.Stats
}

// Module implements store.Plan.
func (p *BackfillPlan) Module() string { return Dir }

// Message implements store.Plan.
func (p *BackfillPlan) Message() string {
	from, to := p.rangeMonths()
	return "trades: backfill " + from + ".." + to
}

func (p *BackfillPlan) rangeMonths() (string, string) {
	from, to := "", ""
	for _, pr := range p.c.pairs {
		bp := p.pairs[pr.ID]
		if bp == nil || len(bp.windows) == 0 {
			continue
		}
		first, last := bp.windows[0].Month, bp.windows[len(bp.windows)-1].Month
		if from == "" || first < from {
			from = first
		}
		if last > to {
			to = last
		}
	}
	return from, to
}

// Fresh implements store.Plan: never fresh.
func (p *BackfillPlan) Fresh(store.Reader) (bool, string, error) { return false, "", nil }

// Build implements store.Plan: merges every fetched month into the monthly
// file of the current state and records the outcome in meta.backfill. The
// daily fields of the metadata are left untouched.
func (p *BackfillPlan) Build(read store.Reader) (map[string][]byte, error) {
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
	info := &BackfillInfo{UpdatedAt: p.now.Format(time.RFC3339), From: from, To: to, Collector: p.c.collector, Pairs: map[string]BackfillPairInfo{}}
	// keep entries of pairs that are no longer configured
	if meta.Backfill != nil {
		for id, pi := range meta.Backfill.Pairs {
			if _, configured := p.pairs[id]; !configured {
				info.Pairs[id] = pi
			}
		}
	}
	for _, pr := range p.c.pairs {
		bp := p.pairs[pr.ID]
		pi := BackfillPairInfo{Months: map[string]MonthStatus{}}
		if bp != nil && bp.err == nil {
			for _, w := range bp.windows {
				sink := bp.months[w.Month]
				if sink == nil {
					pi.Status, pi.Error, pi.Months = StatusError, "month "+w.Month+" was not collected", nil
					break
				}
				path := MonthPath(pr.ID, w.Month)
				existing, have, err := read.ReadFile(path)
				if err != nil {
					return nil, err
				}
				merged, mi, err := Merge(existing, have, sink.records, w)
				if err != nil {
					pi.Status, pi.Error, pi.Months = StatusError, fmt.Sprintf("month %s: %v", w.Month, err), nil
					break
				}
				pi.Months[w.Month] = MonthStatus{Fetched: mi.Fetched, Total: mi.Total, Changed: mi.Changed, DepthWarning: mi.DepthWarning}
				if mi.Changed {
					files[path] = merged
				}
			}
			if pi.Status != StatusError {
				pi.Status, pi.FirstTimestamp, pi.Source = StatusOK, time.UnixMilli(bp.first).UTC().Format(time.RFC3339), bp.source
			}
		} else if bp != nil {
			pi.Status, pi.Error, pi.Months = StatusError, bp.err.Error(), nil
		} else {
			pi.Status, pi.Error = StatusError, "not collected"
		}
		info.Pairs[pr.ID] = pi
	}
	meta.Backfill = info
	metaBytes, err := jsoncanon.EncodeLine(meta)
	if err != nil {
		return nil, err
	}
	files[MetaFile] = metaBytes
	return files, nil
}

var _ store.Module = (*Backfill)(nil)
var _ store.Plan = (*BackfillPlan)(nil)
