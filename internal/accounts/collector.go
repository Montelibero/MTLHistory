// Package accounts builds the daily account snapshot: the union of all
// accounts holding the configured assets, split into four files by address
// prefix, each a JSON array of untouched Horizon objects.
package accounts

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"path/filepath"
	"sort"
	"time"

	"github.com/Montelibero/MTLHistory/internal/asset"
	"github.com/Montelibero/MTLHistory/internal/horizon"
	"github.com/Montelibero/MTLHistory/internal/jsoncanon"
	"github.com/Montelibero/MTLHistory/internal/store"
)

// Prefixes are the stable file sections. Every ed25519 G-address starts with
// one of them (second character encodes two bits of the key).
var Prefixes = []string{"GA", "GB", "GC", "GD"}

const (
	Dir      = "accounts"
	MetaFile = Dir + "/meta.json"
)

// UTCDate formats a time as YYYY-MM-DD.
func UTCDate(t time.Time) string { return t.UTC().Format("2006-01-02") }

// Meta is data/accounts/meta.json.
type Meta struct {
	Date           string             `json:"date"`
	StartedAt      string             `json:"started_at"`
	CompletedAt    string             `json:"completed_at"`
	AccountsCount  int                `json:"accounts_count"`
	Collector      string             `json:"collector"`
	Assets         []asset.Asset      `json:"assets"`
	Sections       map[string]Section `json:"sections"`
	Duplicates     int                `json:"duplicates"`
	HorizonRequest int64              `json:"horizon_requests"`
	HorizonRetries int64              `json:"horizon_retries"`
}

// Section describes one file.
type Section struct {
	File  string `json:"file"`
	Count int    `json:"count"`
	Bytes int    `json:"bytes"`
}

// Collector implements the accounts module.
type Collector struct {
	client    *horizon.Client
	assets    []asset.Asset
	collector string
	log       *slog.Logger
	now       func() time.Time // wall clock used for started_at/completed_at and the snapshot date
}

// New creates a collector.
func New(client *horizon.Client, assets []asset.Asset, collector string, log *slog.Logger) *Collector {
	return &Collector{client: client, assets: assets, collector: collector, log: log.With("module", "accounts"), now: func() time.Time { return time.Now().UTC() }}
}

// SetClock overrides the wall clock (tests).
func (c *Collector) SetClock(now func() time.Time) { c.now = now }

func (c *Collector) timestamp() string { return c.now().UTC().Format(time.RFC3339) }

// Name implements store.Module.
func (c *Collector) Name() string { return Dir }

// ReadMeta reads accounts/meta.json from a state.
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

// Fresh implements store.Module.
func (c *Collector) Fresh(read store.Reader, now time.Time) (bool, string, error) {
	m, ok, err := ReadMeta(read)
	if err != nil {
		c.log.Warn("existing meta is unreadable, treating as not fresh", "err", err)
		return false, "", nil
	}
	if !ok {
		return false, "no snapshot yet", nil
	}
	if m.Date == UTCDate(now) {
		return true, "snapshot for " + m.Date + " already exists", nil
	}
	return false, "last snapshot is for " + m.Date, nil
}

// Fetch implements store.Module.
func (c *Collector) Fetch(ctx context.Context, read store.Reader, now time.Time, _ store.FetchOptions) (store.Plan, error) {
	started := c.now().UTC()
	union := &sink{records: map[string][]byte{}, log: c.log}
	for _, a := range c.assets {
		// Every asset is downloaded into its own sink so that a source switch
		// (which resets the sink) never discards previously collected assets.
		s := &sink{records: map[string][]byte{}, log: c.log}
		params := url.Values{"asset": {a.String()}}
		req := horizon.Request{Path: "/accounts", Params: params, Pager: &horizon.CursorPager{}}
		if err := c.client.FetchAll(ctx, req, s); err != nil {
			return nil, fmt.Errorf("asset %s: %w", a.Short(), err)
		}
		union.absorb(s)
		c.log.Info("asset collected", "asset", a.Short(), "accounts", len(s.records), "total", len(union.records), "duplicates", union.duplicates)
	}
	plan, err := c.build(started, union, now, c.client.Stats())
	if err != nil {
		return nil, err
	}
	return plan, nil
}

// absorb merges a finished asset sink into the union; later objects win.
func (u *sink) absorb(s *sink) {
	for id, rec := range s.records {
		if _, dup := u.records[id]; dup {
			u.duplicates++
		}
		u.records[id] = rec
	}
}

type sink struct {
	records    map[string][]byte
	duplicates int
	log        *slog.Logger
}

func (s *sink) Reset() {
	s.records = map[string][]byte{}
	s.duplicates = 0
}

func (s *sink) Add(records []json.RawMessage) error {
	for _, raw := range records {
		var head struct {
			AccountID string `json:"account_id"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			return fmt.Errorf("account record is not an object: %w", err)
		}
		if !validAddress(head.AccountID) {
			return fmt.Errorf("account record with invalid account_id %q", head.AccountID)
		}
		canonical, err := jsoncanon.Compact(raw)
		if err != nil {
			return fmt.Errorf("account %s: %w", head.AccountID, err)
		}
		if _, dup := s.records[head.AccountID]; dup {
			s.duplicates++
		}
		s.records[head.AccountID] = canonical
	}
	return nil
}

func validAddress(s string) bool {
	if len(s) != 56 || s[0] != 'G' {
		return false
	}
	for i := 1; i < len(s); i++ {
		ch := s[i]
		if !(ch >= 'A' && ch <= 'Z') && !(ch >= '2' && ch <= '7') {
			return false
		}
	}
	return true
}

// Plan is a prepared snapshot.
type Plan struct {
	collector string
	log       *slog.Logger
	now       time.Time

	Date        string
	StartedAt   time.Time
	CompletedAt time.Time
	Files       map[string][]byte // section file name → content
	Meta        Meta
	Stats       horizon.Stats
}

func (c *Collector) build(started time.Time, s *sink, now time.Time, stats horizon.Stats) (*Plan, error) {
	known := map[string]bool{}
	for _, p := range Prefixes {
		known[p] = true
	}
	ids := make([]string, 0, len(s.records))
	for id := range s.records {
		if !known[id[:2]] {
			return nil, fmt.Errorf("account %s does not belong to any section %v", id, Prefixes)
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)

	// Records are released as soon as their section file is rendered so that
	// the snapshot and the files never occupy memory together.
	files := make(map[string][]byte, len(Prefixes))
	meta := Meta{
		StartedAt:  started.Format(time.RFC3339),
		Collector:  c.collector,
		Assets:     c.assets,
		Sections:   map[string]Section{},
		Duplicates: s.duplicates,
		// Counters of the shared client at the end of the collection (the
		// accounts module runs first, so these are its own requests).
		HorizonRequest: stats.Requests,
		HorizonRetries: stats.Retries,
	}
	for _, p := range Prefixes {
		size := 3
		for _, id := range ids {
			if id[:2] == p {
				size += len(s.records[id]) + 2
			}
		}
		var buf bytes.Buffer
		buf.Grow(size)
		buf.WriteByte('[')
		count := 0
		for _, id := range ids {
			if id[:2] != p {
				continue
			}
			if count > 0 {
				buf.WriteByte(',')
			}
			buf.WriteByte('\n')
			buf.Write(s.records[id])
			delete(s.records, id)
			count++
		}
		if count > 0 {
			buf.WriteByte('\n')
		}
		buf.WriteString("]\n")
		content := buf.Bytes()
		if err := validateSection(p, content, count); err != nil {
			return nil, err
		}
		name := p + ".json"
		files[filepath.ToSlash(filepath.Join(Dir, name))] = content
		meta.Sections[p] = Section{File: name, Count: count, Bytes: len(content)}
		meta.AccountsCount += count
		c.log.Info("section prepared", "file", Dir+"/"+name, "accounts", count, "bytes", len(content))
	}
	meta.Date = UTCDate(started)
	meta.CompletedAt = c.timestamp()
	metaBytes, err := jsoncanon.EncodeLine(meta)
	if err != nil {
		return nil, err
	}
	files[MetaFile] = metaBytes
	return &Plan{
		collector:   c.collector,
		log:         c.log,
		now:         now,
		Date:        meta.Date,
		StartedAt:   started,
		CompletedAt: c.now().UTC(),
		Files:       files,
		Meta:        meta,
		Stats:       stats,
	}, nil
}

// validateSection re-parses a produced file element by element (without
// materialising it) and checks the invariants.
func validateSection(prefix string, content []byte, want int) error {
	dec := json.NewDecoder(bytes.NewReader(content))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('[') {
		return fmt.Errorf("section %s: invalid JSON array: %v", prefix, err)
	}
	seen := map[string]bool{}
	prev := ""
	n := 0
	for dec.More() {
		var r json.RawMessage
		if err := dec.Decode(&r); err != nil {
			return fmt.Errorf("section %s: invalid JSON: %w", prefix, err)
		}
		var head struct {
			AccountID string `json:"account_id"`
		}
		if err := json.Unmarshal(r, &head); err != nil {
			return fmt.Errorf("section %s: %w", prefix, err)
		}
		if len(head.AccountID) < 2 || head.AccountID[:2] != prefix {
			return fmt.Errorf("section %s: account %s has a different prefix", prefix, head.AccountID)
		}
		if seen[head.AccountID] {
			return fmt.Errorf("section %s: duplicate account %s", prefix, head.AccountID)
		}
		if prev != "" && head.AccountID <= prev {
			return fmt.Errorf("section %s: accounts are not sorted (%s after %s)", prefix, head.AccountID, prev)
		}
		seen[head.AccountID] = true
		prev = head.AccountID
		n++
	}
	if _, err := dec.Token(); err != nil {
		return fmt.Errorf("section %s: unterminated array: %w", prefix, err)
	}
	if n != want {
		return fmt.Errorf("section %s: expected %d records, got %d", prefix, want, n)
	}
	return nil
}

// Module implements store.Plan.
func (p *Plan) Module() string { return Dir }

// Message implements store.Plan.
func (p *Plan) Message() string { return "accounts: snapshot " + p.Date }

// Fresh implements store.Plan.
func (p *Plan) Fresh(read store.Reader) (bool, string, error) {
	m, ok, err := ReadMeta(read)
	if err != nil {
		return false, "", nil
	}
	if ok && m.Date == UTCDate(p.now) {
		return true, "snapshot for " + m.Date + " was published by another collector", nil
	}
	return false, "", nil
}

// Build implements store.Plan. The snapshot replaces the previous files as a
// whole; nothing from the current state is merged.
func (p *Plan) Build(read store.Reader) (map[string][]byte, error) {
	return p.Files, nil
}

var _ store.Module = (*Collector)(nil)
var _ store.Plan = (*Plan)(nil)
