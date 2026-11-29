// Package config loads and validates the JSON configuration.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/Montelibero/MTLHistory/internal/asset"
)

// Resolution is the only trade aggregation resolution supported in v1.
const Resolution = 15 * time.Minute

// Environment variables that override configuration values.
const (
	EnvConfigPath   = "CONFIG_PATH"
	EnvDataDir      = "DATA_DIR"
	EnvGitRepo      = "GIT_REPOSITORY"
	EnvGitBranch    = "GIT_BRANCH"
	EnvCheckoutDir  = "GIT_CHECKOUT_DIR"
	EnvGitToken     = "GIT_TOKEN"
	EnvGitUser      = "GIT_USER"
	EnvRunAtUTC     = "RUN_AT_UTC"
	EnvCollector    = "COLLECTOR"
	DefaultSchedule = "00:07"
)

// Duration is a time.Duration that unmarshals from "60s" or a number of seconds.
type Duration time.Duration

// UnmarshalJSON implements json.Unmarshaler.
func (d *Duration) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		v, err := time.ParseDuration(s)
		if err != nil {
			return err
		}
		*d = Duration(v)
		return nil
	}
	var secs float64
	if err := json.Unmarshal(b, &secs); err != nil {
		return err
	}
	*d = Duration(time.Duration(secs * float64(time.Second)))
	return nil
}

// MarshalJSON implements json.Marshaler.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// D returns the value as time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Horizon is one Horizon source. It is written either as a plain URL string
// or as an object {"url": "...", "name": "...", "private": true}. Private
// sources are never logged with their URL or host.
type Horizon struct {
	URL     string
	Name    string
	Private bool
}

// UnmarshalJSON implements json.Unmarshaler.
func (h *Horizon) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '"' {
		return json.Unmarshal(b, &h.URL)
	}
	var o struct {
		URL     string `json:"url"`
		Name    string `json:"name"`
		Private bool   `json:"private"`
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&o); err != nil {
		return err
	}
	h.URL, h.Name, h.Private = o.URL, o.Name, o.Private
	return nil
}

// MarshalJSON implements json.Marshaler.
func (h Horizon) MarshalJSON() ([]byte, error) {
	if h.Name == "" && !h.Private {
		return json.Marshal(h.URL)
	}
	type plain struct {
		URL     string `json:"url"`
		Name    string `json:"name,omitempty"`
		Private bool   `json:"private,omitempty"`
	}
	return json.Marshal(plain{URL: h.URL, Name: h.Name, Private: h.Private})
}

// Pair is a trade pair with a directory-safe unique id.
type Pair struct {
	ID      string      `json:"id"`
	Base    asset.Asset `json:"base"`
	Counter asset.Asset `json:"counter"`
}

// String returns "BASE/COUNTER" using short asset names.
func (p Pair) String() string { return p.Base.Short() + "/" + p.Counter.Short() }

// TradesConfig configures the trade aggregation module.
type TradesConfig struct {
	ResolutionMinutes *int   `json:"resolution_minutes"`
	Pairs             []Pair `json:"pairs"`
}

// AccountsConfig configures the account snapshot module.
type AccountsConfig struct {
	Assets []asset.Asset `json:"assets"`
}

// GitConfig configures publishing.
type GitConfig struct {
	Repository  string `json:"repository"`
	Branch      string `json:"branch"`
	CheckoutDir string `json:"checkout_dir"`
	UserName    string `json:"user_name"`
	UserEmail   string `json:"user_email"`
}

// HTTPConfig tunes the Horizon HTTP client.
type HTTPConfig struct {
	Timeout       Duration `json:"timeout"`
	Attempts      int      `json:"attempts"`
	Backoff       Duration `json:"backoff"`
	MaxRetryAfter Duration `json:"max_retry_after"`
	PageSize      int      `json:"page_size"`
	MaxPages      int      `json:"max_pages"`
}

// Limits are file size guards (bytes).
type Limits struct {
	WarnBytes int64 `json:"warn_bytes"`
	MaxBytes  int64 `json:"max_bytes"`
}

// Config is the whole configuration file with resolved paths.
type Config struct {
	// Path is the absolute path of the file the configuration was loaded from.
	Path string `json:"-"`

	Horizons  []Horizon      `json:"horizons"`
	DataDir   string         `json:"data_dir"`
	Collector string         `json:"collector"`
	Accounts  AccountsConfig `json:"accounts"`
	Trades    TradesConfig   `json:"trades"`
	Git       GitConfig      `json:"git"`
	HTTP      HTTPConfig     `json:"http"`
	Limits    Limits         `json:"limits"`
}

var pairIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// Load reads the configuration file, resolves relative paths against the
// directory of the file, applies environment overrides and validates the result.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	c.Path = abs
	base := filepath.Dir(abs)
	c.DataDir = resolvePath(base, c.DataDir)
	c.Git.CheckoutDir = resolvePath(base, c.Git.CheckoutDir)
	c.applyEnv(os.Getenv)
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return &c, nil
}

func resolvePath(base, p string) string {
	if p == "" {
		return base
	}
	if filepath.IsAbs(p) {
		return filepath.Clean(p)
	}
	return filepath.Join(base, p)
}

// applyEnv applies environment overrides.
func (c *Config) applyEnv(get func(string) string) {
	if v := get(EnvDataDir); v != "" {
		c.DataDir = v
	}
	if v := get(EnvGitRepo); v != "" {
		c.Git.Repository = v
	}
	if v := get(EnvGitBranch); v != "" {
		c.Git.Branch = v
	}
	if v := get(EnvCheckoutDir); v != "" {
		c.Git.CheckoutDir = v
	}
	if v := get(EnvCollector); v != "" {
		c.Collector = v
	}
}

// Validate fills defaults and checks the configuration. It must be called
// before use.
func (c *Config) Validate() error {
	var errs []error
	if len(c.Horizons) == 0 {
		errs = append(errs, errors.New("horizons: at least one Horizon source is required"))
	}
	for i, h := range c.Horizons {
		if h.URL == "" {
			errs = append(errs, fmt.Errorf("horizons[%d]: empty url", i))
			continue
		}
		u, err := url.Parse(h.URL)
		if err != nil {
			errs = append(errs, fmt.Errorf("horizons[%d]: %w", i, err))
			continue
		}
		if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("horizons[%d]: url must be absolute http(s)", i))
		}
		if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			errs = append(errs, fmt.Errorf("horizons[%d]: url must not contain credentials, query or fragment", i))
		}
	}
	if c.DataDir == "" {
		errs = append(errs, errors.New("data_dir: must not be empty"))
	}
	if c.Collector == "" {
		c.Collector = "manual"
	}

	seen := map[asset.Asset]bool{}
	for i, a := range c.Accounts.Assets {
		if a.Native {
			errs = append(errs, fmt.Errorf("accounts.assets[%d]: native asset is not supported for account snapshots", i))
			continue
		}
		if err := a.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("accounts.assets[%d]: %w", i, err))
			continue
		}
		if seen[a] {
			errs = append(errs, fmt.Errorf("accounts.assets[%d]: duplicate asset %s", i, a.String()))
		}
		seen[a] = true
	}

	if c.Trades.ResolutionMinutes == nil {
		fifteen := 15
		c.Trades.ResolutionMinutes = &fifteen
	} else if *c.Trades.ResolutionMinutes != 15 {
		errs = append(errs, fmt.Errorf("trades.resolution_minutes: %d is not supported, only 15 is allowed in v1", *c.Trades.ResolutionMinutes))
	}
	ids := map[string]bool{}
	for i, p := range c.Trades.Pairs {
		if !pairIDRe.MatchString(p.ID) || p.ID == "." || p.ID == ".." {
			errs = append(errs, fmt.Errorf("trades.pairs[%d]: id %q must match %s", i, p.ID, pairIDRe.String()))
		}
		if ids[p.ID] {
			errs = append(errs, fmt.Errorf("trades.pairs[%d]: duplicate pair id %q", i, p.ID))
		}
		ids[p.ID] = true
		if err := p.Base.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("trades.pairs[%d].base: %w", i, err))
		}
		if err := p.Counter.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("trades.pairs[%d].counter: %w", i, err))
		}
		if p.Base == p.Counter {
			errs = append(errs, fmt.Errorf("trades.pairs[%d]: base and counter must differ", i))
		}
	}

	if c.Git.Repository != "" {
		if c.Git.Branch == "" {
			c.Git.Branch = "main"
		}
	}
	if c.Git.CheckoutDir == "" {
		c.Git.CheckoutDir = "."
	}
	if c.Git.UserName == "" {
		c.Git.UserName = "MTL History"
	}
	if c.Git.UserEmail == "" {
		c.Git.UserEmail = "mtlhistory@users.noreply.github.com"
	}
	if c.HTTP.Timeout <= 0 {
		c.HTTP.Timeout = Duration(60 * time.Second)
	}
	if c.HTTP.Attempts <= 0 {
		c.HTTP.Attempts = 4
	}
	if c.HTTP.Backoff <= 0 {
		c.HTTP.Backoff = Duration(2 * time.Second)
	}
	if c.HTTP.MaxRetryAfter <= 0 {
		c.HTTP.MaxRetryAfter = Duration(2 * time.Minute)
	}
	if c.HTTP.PageSize <= 0 {
		c.HTTP.PageSize = 200
	} else if c.HTTP.PageSize > 200 {
		errs = append(errs, fmt.Errorf("http.page_size: %d must not exceed 200", c.HTTP.PageSize))
	}
	if c.HTTP.MaxPages <= 0 {
		c.HTTP.MaxPages = 5000
	}
	if c.Limits.WarnBytes <= 0 {
		c.Limits.WarnBytes = 50 << 20
	}
	if c.Limits.MaxBytes <= 0 {
		c.Limits.MaxBytes = 100 << 20
	}
	if c.Limits.MaxBytes < c.Limits.WarnBytes {
		errs = append(errs, errors.New("limits.max_bytes must not be less than limits.warn_bytes"))
	}
	return errors.Join(errs...)
}

// AccountsEnabled reports whether the accounts module has work to do.
func (c *Config) AccountsEnabled() bool { return len(c.Accounts.Assets) > 0 }

// TradesEnabled reports whether the trades module has work to do.
func (c *Config) TradesEnabled() bool { return len(c.Trades.Pairs) > 0 }

// Resolution returns the trade resolution.
func (c *Config) Resolution() time.Duration {
	return time.Duration(*c.Trades.ResolutionMinutes) * time.Minute
}

// Resolved pairs helpers.

// DefaultConfigPath returns the default configuration location: CONFIG_PATH
// if set, otherwise config.json next to the executable.
func DefaultConfigPath(getenv func(string) string) string {
	if v := getenv(EnvConfigPath); v != "" {
		return v
	}
	exe, err := os.Executable()
	if err != nil {
		return "config.json"
	}
	return filepath.Join(filepath.Dir(exe), "config.json")
}

// SanitizeURL strips user info, query and fragment from a URL for safe
// logging.
func SanitizeURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "[invalid url]"
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/")
}

// NormalizeRepoURL canonicalises a repository URL for comparison: lower-case
// scheme and host, no credentials, query or fragment, no trailing slash or
// ".git" suffix ("https://github.com/O/R" and "https://GitHub.com/O/R.git/"
// compare equal).
func NormalizeRepoURL(raw string) string {
	raw = strings.TrimSpace(raw)
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return strings.TrimSuffix(strings.TrimRight(raw, "/"), ".git")
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	p := strings.TrimRight(u.Path, "/")
	if strings.HasSuffix(strings.ToLower(p), ".git") {
		p = p[:len(p)-4]
	}
	u.Path = p
	return strings.TrimRight(u.String(), "/")
}
