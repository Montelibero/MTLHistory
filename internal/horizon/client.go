// Package horizon is a minimal Stellar Horizon HTTP client: sequential
// paginated requests, bounded retries with backoff, public-network
// verification and failover between sources that restarts the download of the
// current item from scratch.
package horizon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Montelibero/MTLHistory/internal/version"
)

// PublicNetworkPassphrase is the passphrase of the Stellar public network.
const PublicNetworkPassphrase = "Public Global Stellar Network ; September 2015"

// DefaultPageSize is the Horizon page size (also the maximum Horizon allows).
const DefaultPageSize = 200

const maxBody = 64 << 20

// Options tunes the client. Zero values are replaced by DefaultOptions.
type Options struct {
	Timeout       time.Duration // per HTTP request
	Attempts      int           // attempts per page before giving up on a source
	Backoff       time.Duration // base delay between attempts (doubled each time)
	MaxRetryAfter time.Duration // upper bound for any wait between attempts
	PageSize      int
	MaxPages      int // hard limit of pages per item (guards against broken servers)
}

// DefaultOptions returns the production defaults.
func DefaultOptions() Options {
	return Options{
		Timeout:       60 * time.Second,
		Attempts:      4,
		Backoff:       2 * time.Second,
		MaxRetryAfter: 2 * time.Minute,
		PageSize:      DefaultPageSize,
		MaxPages:      5000,
	}
}

func (o *Options) fill() {
	d := DefaultOptions()
	if o.Timeout <= 0 {
		o.Timeout = d.Timeout
	}
	if o.Attempts <= 0 {
		o.Attempts = d.Attempts
	}
	if o.Backoff <= 0 {
		o.Backoff = d.Backoff
	}
	if o.MaxRetryAfter <= 0 {
		o.MaxRetryAfter = d.MaxRetryAfter
	}
	if o.PageSize <= 0 || o.PageSize > DefaultPageSize {
		o.PageSize = d.PageSize
	}
	if o.MaxPages <= 0 {
		o.MaxPages = d.MaxPages
	}
}

// Source is one Horizon instance.
type Source struct {
	URL     *url.URL
	Label   string // used in logs; never contains credentials
	Private bool
}

// NewSource parses a base URL. When private is true the label never contains
// the host name unless an explicit name is given.
func NewSource(raw, name string, private bool) (Source, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return Source{}, err
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawQuery = ""
	u.Fragment = ""
	label := name
	if label == "" {
		if private {
			label = "private"
		} else {
			label = u.Host
		}
	}
	return Source{URL: u, Label: label, Private: private}, nil
}

// Stats are counters collected during a run.
type Stats struct {
	Requests int64    `json:"requests"`
	Retries  int64    `json:"retries"`
	Pages    int64    `json:"pages"`
	Switches int64    `json:"switches"`
	Used     []string `json:"sources_used"`
}

// Error describes a failed Horizon request without exposing the URL.
type Error struct {
	Op         string // e.g. "GET /accounts"
	Status     int    // HTTP status, 0 for transport errors
	Retryable  bool
	RetryAfter time.Duration
	Err        error
}

func (e *Error) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("%s: HTTP %d", e.Op, e.Status)
	}
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Op, e.Err)
	}
	return e.Op
}

// Unwrap implements errors.Unwrap.
func (e *Error) Unwrap() error { return e.Err }

// Page is one received page handed to a Pager.
type Page struct {
	Records []json.RawMessage
	Total   int
	Limit   int
}

// PageParams are query parameters of the next page.
type PageParams map[string]string

// Pager decides how to request the page after the current one. A pager is
// reset every time the download restarts on another source.
type Pager interface {
	Next(page Page) (next PageParams, done bool, err error)
	Reset()
}

// CursorPager paginates endpoints whose records carry a paging_token
// (accounts, offers, ...).
type CursorPager struct {
	last string
}

// Reset implements Pager.
func (p *CursorPager) Reset() { p.last = "" }

// Next implements Pager.
func (p *CursorPager) Next(page Page) (PageParams, bool, error) {
	if len(page.Records) == 0 || len(page.Records) < page.Limit {
		return nil, true, nil
	}
	var rec struct {
		PagingToken string `json:"paging_token"`
	}
	if err := json.Unmarshal(page.Records[len(page.Records)-1], &rec); err != nil {
		return nil, false, fmt.Errorf("last record is not an object: %w", err)
	}
	if rec.PagingToken == "" {
		return nil, false, errors.New("last record has no paging_token")
	}
	if rec.PagingToken == p.last {
		return nil, false, fmt.Errorf("repeating cursor %s", rec.PagingToken)
	}
	p.last = rec.PagingToken
	return PageParams{"cursor": rec.PagingToken}, false, nil
}

// StartTimePager paginates /trade_aggregations by advancing start_time to
// last timestamp + resolution. Horizon 30.x ignores cursor for this endpoint
// and emits a broken _links.next, so this is the only reliable strategy.
type StartTimePager struct {
	Resolution int64 // milliseconds
	End        int64 // exclusive end of the range in milliseconds
	limit      int
	lastNext   int64
	started    bool
}

// NewStartTimePager creates a pager for a [start,end) range.
func NewStartTimePager(resolution time.Duration, end time.Time) *StartTimePager {
	return &StartTimePager{Resolution: resolution.Milliseconds(), End: end.UnixMilli()}
}

// Reset implements Pager.
func (p *StartTimePager) Reset() { p.lastNext, p.started = 0, false }

// Next implements Pager.
func (p *StartTimePager) Next(page Page) (PageParams, bool, error) {
	if len(page.Records) == 0 || len(page.Records) < page.Limit {
		return nil, true, nil
	}
	ts, err := Timestamp(page.Records[len(page.Records)-1])
	if err != nil {
		return nil, false, fmt.Errorf("last record: %w", err)
	}
	next := ts + p.Resolution
	if p.started && next <= p.lastNext {
		return nil, false, fmt.Errorf("pagination made no progress (timestamp %d)", ts)
	}
	p.started, p.lastNext = true, next
	if next >= p.End {
		return nil, true, nil
	}
	return PageParams{"start_time": strconv.FormatInt(next, 10)}, false, nil
}

// Timestamp extracts the trade aggregation timestamp accepting both a JSON
// number and a numeric string (Horizon returns a string).
func Timestamp(raw json.RawMessage) (int64, error) {
	var rec struct {
		Timestamp json.RawMessage `json:"timestamp"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return 0, err
	}
	ts := bytes.TrimSpace(rec.Timestamp)
	if len(ts) == 0 {
		return 0, errors.New("record has no timestamp")
	}
	if ts[0] == '"' {
		var s string
		if err := json.Unmarshal(ts, &s); err != nil {
			return 0, err
		}
		return strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	}
	var n json.Number
	if err := json.Unmarshal(ts, &n); err != nil {
		return 0, err
	}
	return n.Int64()
}

// Request describes one paginated download.
type Request struct {
	Path   string
	Params url.Values
	Pager  Pager
	// Only, when non-empty, restricts the download to these source indexes
	// (in configured order). Used when a source is known to lack the history.
	Only []int
}

func (r Request) allows(i int) bool {
	if len(r.Only) == 0 {
		return true
	}
	for _, v := range r.Only {
		if v == i {
			return true
		}
	}
	return false
}

// Sink receives records of one item. Reset is called every time a download
// (re)starts on a source so that incomplete pages are never mixed.
type Sink interface {
	Reset()
	Add(records []json.RawMessage) error
}

// Client fetches items from the configured sources in order.
type Client struct {
	sources   []Source
	opts      Options
	http      *http.Client
	log       *slog.Logger
	preferred int
	verified  map[int]error
	mu        sync.Mutex
	stats     Stats
	used      map[string]bool
	rnd       *rand.Rand
}

// NewClient creates a client. The logger must not be nil.
func NewClient(sources []Source, opts Options, log *slog.Logger) *Client {
	if len(sources) == 0 {
		panic("horizon: no sources")
	}
	if log == nil {
		log = slog.Default()
	}
	opts.fill()
	c := &Client{
		sources:  sources,
		opts:     opts,
		log:      log,
		verified: map[int]error{},
		used:     map[string]bool{},
		rnd:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	c.http = &http.Client{
		Timeout: opts.Timeout + 5*time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("too many redirects")
			}
			if !sameHost(req.URL, via[0].URL) {
				return errors.New("cross-host redirect refused")
			}
			return nil
		},
	}
	for i := range c.sources {
		if c.sources[i].Private && c.sources[i].Label == "private" {
			c.sources[i].Label = fmt.Sprintf("private#%d", i)
		}
	}
	return c
}

// PageSize returns the configured page size.
func (c *Client) PageSize() int { return c.opts.PageSize }

// Options returns the effective options.
func (c *Client) Options() Options { return c.opts }

// Stats returns a snapshot of the counters.
func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.Used = append([]string(nil), c.stats.Used...)
	return s
}

// CheckNetwork verifies that the source serves the public Stellar network.
func (c *Client) CheckNetwork(ctx context.Context, i int) error {
	if i < 0 || i >= len(c.sources) {
		return errors.New("source index out of range")
	}
	return c.ensureNetwork(ctx, i, &c.sources[i])
}

// Sources returns the configured sources.
func (c *Client) Sources() []Source { return append([]Source(nil), c.sources...) }

// FetchAll downloads every page of the request into sink, trying the allowed
// sources in configured order (starting from the source that last succeeded).
// When a source fails, the download restarts from scratch on the next one.
func (c *Client) FetchAll(ctx context.Context, req Request, sink Sink) error {
	if req.Pager == nil {
		return errors.New("horizon: request has no pager")
	}
	n := len(c.sources)
	start := c.preferred
	var order []int
	for k := 0; k < n; k++ {
		if i := (start + k) % n; req.allows(i) {
			order = append(order, i)
		}
	}
	if len(order) == 0 {
		return fmt.Errorf("no horizon source is allowed for %s", req.Path)
	}
	var lastErr error
	for k, i := range order {
		if err := ctx.Err(); err != nil {
			return err
		}
		src := &c.sources[i]
		if k > 0 {
			from := c.sources[order[k-1]].Label
			c.bump(func(s *Stats) { s.Switches++ })
			c.log.Warn("switching horizon source", "module_path", req.Path, "from", from, "to", src.Label, "reason", lastErr)
		}
		if err := c.ensureNetwork(ctx, i, src); err != nil {
			lastErr = fmt.Errorf("%s: %w", src.Label, err)
			continue
		}
		sink.Reset()
		err := c.fetchFrom(ctx, src, req, sink)
		if err == nil {
			c.preferred = i
			c.bump(func(s *Stats) {
				if !c.used[src.Label] {
					c.used[src.Label] = true
					s.Used = append(s.Used, src.Label)
				}
			})
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		lastErr = fmt.Errorf("%s: %w", src.Label, err)
		c.log.Warn("horizon source failed", "path", req.Path, "source", src.Label, "err", err)
	}
	return fmt.Errorf("all %d horizon sources failed for %s: %w", len(order), req.Path, lastErr)
}

// Get fetches a single document (used for the network check).
func (c *Client) Get(ctx context.Context, i int, path string, params url.Values) ([]byte, error) {
	if i < 0 || i >= len(c.sources) {
		return nil, errors.New("source index out of range")
	}
	return c.get(ctx, &c.sources[i], path, params)
}

func (c *Client) fetchFrom(ctx context.Context, src *Source, req Request, sink Sink) error {
	params := url.Values{}
	for k, v := range req.Params {
		params[k] = append([]string(nil), v...)
	}
	params.Set("limit", strconv.Itoa(c.opts.PageSize))
	params.Set("order", "asc")
	req.Pager.Reset()
	total := 0
	for page := 1; ; page++ {
		if page > c.opts.MaxPages {
			return fmt.Errorf("more than %d pages: server does not terminate", c.opts.MaxPages)
		}
		body, err := c.get(ctx, src, req.Path, params)
		if err != nil {
			return err
		}
		records, err := ParsePage(body)
		if err != nil {
			return fmt.Errorf("invalid response: %w", err)
		}
		c.bump(func(s *Stats) { s.Pages++ })
		if len(records) > 0 {
			if err := sink.Add(records); err != nil {
				return err
			}
		}
		total += len(records)
		c.log.Debug("page received", "path", req.Path, "source", src.Label, "page", page, "records", len(records), "total", total, "bytes", len(body))
		next, done, err := req.Pager.Next(Page{Records: records, Total: total, Limit: c.opts.PageSize})
		if err != nil {
			return fmt.Errorf("pagination: %w", err)
		}
		if done {
			return nil
		}
		for k, v := range next {
			params.Set(k, v)
		}
	}
}

func (c *Client) ensureNetwork(ctx context.Context, i int, src *Source) error {
	c.mu.Lock()
	err, ok := c.verified[i]
	c.mu.Unlock()
	if ok {
		return err
	}
	err = c.checkNetwork(ctx, src)
	var he *Error
	if err == nil || (errors.As(err, &he) && !he.Retryable) {
		c.mu.Lock()
		c.verified[i] = err
		c.mu.Unlock()
	}
	return err
}

func (c *Client) checkNetwork(ctx context.Context, src *Source) error {
	body, err := c.get(ctx, src, "/", nil)
	if err != nil {
		return err
	}
	var root struct {
		NetworkPassphrase   string `json:"network_passphrase"`
		HorizonVersion      string `json:"horizon_version"`
		CoreVersion         string `json:"core_version"`
		HistoryLatestLedger int64  `json:"history_latest_ledger"`
	}
	if err := json.Unmarshal(body, &root); err != nil {
		return &Error{Op: "GET /", Err: errors.New("invalid root document")}
	}
	if root.NetworkPassphrase != PublicNetworkPassphrase {
		return &Error{Op: "GET /", Err: errors.New("source is not on the public Stellar network")}
	}
	c.log.Info("horizon source verified", "source", src.Label, "horizon_version", root.HorizonVersion, "ledger", root.HistoryLatestLedger)
	return nil
}

func (c *Client) get(ctx context.Context, src *Source, path string, params url.Values) ([]byte, error) {
	u := *src.URL
	u.Path = strings.TrimRight(u.Path, "/") + path
	if len(params) > 0 {
		u.RawQuery = params.Encode()
	}
	op := "GET " + path
	var lastErr error
	for attempt := 1; attempt <= c.opts.Attempts; attempt++ {
		c.bump(func(s *Stats) { s.Requests++ })
		body, err := c.do(ctx, &u, op)
		if err == nil {
			return body, nil
		}
		lastErr = err
		var he *Error
		if ctx.Err() != nil || !errors.As(err, &he) || !he.Retryable {
			return nil, err
		}
		if attempt == c.opts.Attempts {
			break
		}
		wait := c.backoff(attempt, he.RetryAfter)
		c.bump(func(s *Stats) { s.Retries++ })
		c.log.Debug("retrying request", "path", path, "source", src.Label, "attempt", attempt+1, "wait", wait, "status", he.Status)
		if !sleep(ctx, wait) {
			return nil, ctx.Err()
		}
	}
	return nil, lastErr
}

func (c *Client) backoff(attempt int, retryAfter time.Duration) time.Duration {
	d := c.opts.Backoff
	for i := 1; i < attempt && d < c.opts.MaxRetryAfter; i++ {
		d *= 2
	}
	if d > c.opts.MaxRetryAfter {
		d = c.opts.MaxRetryAfter
	}
	if retryAfter > d {
		d = retryAfter
	}
	if d > c.opts.MaxRetryAfter {
		d = c.opts.MaxRetryAfter
	}
	return d + time.Duration(c.rnd.Int63n(int64(d/5)+1))
}

func (c *Client) do(ctx context.Context, u *url.URL, op string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, &Error{Op: op, Err: errors.New("invalid request URL")}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", version.UserAgent())
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, &Error{Op: op, Retryable: true, Err: transportErr(err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, &Error{
			Op:         op,
			Status:     resp.StatusCode,
			Retryable:  retryableStatus(resp.StatusCode),
			RetryAfter: ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, &Error{Op: op, Retryable: true, Err: transportErr(err)}
	}
	if len(body) > maxBody {
		return nil, &Error{Op: op, Err: errors.New("response body too large")}
	}
	if ct := resp.Header.Get("Content-Type"); ct != "" && !strings.Contains(ct, "json") {
		return nil, &Error{Op: op, Err: fmt.Errorf("unexpected content type %q", ct)}
	}
	return body, nil
}

func (c *Client) bump(f func(*Stats)) {
	c.mu.Lock()
	f(&c.stats)
	c.mu.Unlock()
}

// ParsePage extracts the records of a Horizon page: either {"_embedded":
// {"records": [...]}} or a bare array (older trade_aggregations responses).
func ParsePage(body []byte) ([]json.RawMessage, error) {
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmed) == 0 {
		return nil, errors.New("empty body")
	}
	switch trimmed[0] {
	case '[':
		var recs []json.RawMessage
		if err := json.Unmarshal(body, &recs); err != nil {
			return nil, err
		}
		return recs, nil
	case '{':
		var env struct {
			Embedded struct {
				Records []json.RawMessage `json:"records"`
			} `json:"_embedded"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			return nil, err
		}
		if env.Embedded.Records == nil {
			return nil, errors.New("no _embedded.records")
		}
		return env.Embedded.Records, nil
	}
	return nil, errors.New("body is neither a JSON object nor an array")
}

func retryableStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusRequestTimeout || code == http.StatusServiceUnavailable || code == http.StatusBadGateway || code == http.StatusGatewayTimeout || code >= 500
}

func transportErr(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) && ue.Err != nil {
		return ue.Err
	}
	return errors.New("transport error")
}

func sameHost(a, b *url.URL) bool { return a.Host == b.Host }

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// ParseRetryAfter parses a Retry-After header value (seconds or HTTP date).
func ParseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			secs = 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}
