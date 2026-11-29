package config

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Montelibero/MTLHistory/internal/asset"
	"github.com/Montelibero/MTLHistory/internal/testutil"
)

const iss = testutil.Issuer

func write(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadExampleConfig(t *testing.T) {
	cfg, err := Load("../../config.json")
	if err != nil {
		t.Fatal(err)
	}
	root, _ := filepath.Abs("../..")
	if cfg.DataDir != filepath.Join(root, "data") {
		t.Fatalf("data_dir: %s", cfg.DataDir)
	}
	if cfg.Git.CheckoutDir != root {
		t.Fatalf("checkout_dir: %s", cfg.Git.CheckoutDir)
	}
	if cfg.Git.Branch != "main" || cfg.Collector != "github-actions" || cfg.HTTP.PageSize != 200 {
		t.Fatalf("unexpected values: %+v %+v", cfg.Git, cfg.HTTP)
	}
	if cfg.Resolution() != 15*time.Minute || cfg.HTTP.Timeout.D() != 60*time.Second || cfg.Limits.MaxBytes != 100<<20 {
		t.Fatalf("defaults not applied: %+v", cfg)
	}
	if !cfg.AccountsEnabled() || !cfg.TradesEnabled() {
		t.Fatal("modules must be enabled")
	}
}

func TestLoadResolvesRelativePathsAndAppliesEnv(t *testing.T) {
	dir := t.TempDir()
	path := write(t, dir, "sub/config.json", `{"horizons":["http://127.0.0.1:1/"],"data_dir":"out/data","git":{"repository":"x","checkout_dir":"co"}}`)
	t.Setenv(EnvDataDir, "/tmp/envdata")
	t.Setenv(EnvGitRepo, "https://example.com/r.git")
	t.Setenv(EnvGitBranch, "prod")
	t.Setenv(EnvCheckoutDir, "/tmp/envco")
	t.Setenv(EnvCollector, "server-1")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DataDir != "/tmp/envdata" || cfg.Git.CheckoutDir != "/tmp/envco" || cfg.Git.Repository != "https://example.com/r.git" || cfg.Git.Branch != "prod" || cfg.Collector != "server-1" {
		t.Fatalf("env overrides not applied: %+v", cfg)
	}

	// without env: relative paths resolve against the config directory
	t.Setenv(EnvDataDir, "")
	t.Setenv(EnvGitRepo, "")
	t.Setenv(EnvGitBranch, "")
	t.Setenv(EnvCheckoutDir, "")
	t.Setenv(EnvCollector, "")
	cfg, err = Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DataDir != filepath.Join(dir, "sub", "out", "data") || cfg.Git.CheckoutDir != filepath.Join(dir, "sub", "co") || cfg.Git.Branch != "main" {
		t.Fatalf("relative paths: %+v", cfg)
	}
}

func TestValidationErrors(t *testing.T) {
	base := `{"horizons":["https://h1.example","https://h2.example"],"data_dir":"data",` +
		`"accounts":{"assets":[{"code":"MTL","issuer":"` + iss + `"}]},` +
		`"trades":{"resolution_minutes":15,"pairs":[{"id":"MTL-XLM","base":{"code":"MTL","issuer":"` + iss + `"},"counter":{"type":"native"}}]}}`
	cases := map[string]struct {
		body  string
		want  string
		fixed func(c *Config)
	}{
		"ok":                  {base, "", nil},
		"empty horizons":      {`{"horizons":[],"data_dir":"data","accounts":{"assets":[]},"trades":{"pairs":[]}}`, "at least one Horizon", nil},
		"userinfo in url":     {`{"horizons":["https://user:tok@h.example"],"data_dir":"data","accounts":{"assets":[]},"trades":{"pairs":[]}}`, "credentials", nil},
		"unsupported res":     {strings.Replace(base, `"resolution_minutes":15`, `"resolution_minutes":5`, 1), "resolution_minutes", nil},
		"native in accounts":  {strings.Replace(base, `{"code":"MTL","issuer":"`+iss+`"}]},`, `{"type":"native"}]},`, 1), "native asset is not supported", nil},
		"bad issuer":          {strings.Replace(base, iss, "GABC", 1), "invalid issuer", nil},
		"dup pair id":         {strings.Replace(base, `]}}`, `,{"id":"MTL-XLM","base":{"type":"native"},"counter":{"code":"MTL","issuer":"`+iss+`"}}]}}`, 1), "duplicate pair id", nil},
		"bad pair id":         {strings.Replace(base, `"id":"MTL-XLM"`, `"id":"../x"`, 1), "must match", nil},
		"slash in pair id":    {strings.Replace(base, `"id":"MTL-XLM"`, `"id":"a/b"`, 1), "must match", nil},
		"same assets":         {strings.Replace(base, `"counter":{"type":"native"}`, `"counter":{"code":"MTL","issuer":"`+iss+`"}`, 1), "must differ", nil},
		"unknown field":       {strings.Replace(base, `{"horizons"`, `{"horizon":"x","horizons"`, 1), "unknown field", nil},
		"dup asset":           {strings.Replace(base, `{"code":"MTL","issuer":"`+iss+`"}]},`, `{"code":"MTL","issuer":"`+iss+`"},{"code":"MTL","issuer":"`+iss+`"}]},`, 1), "duplicate asset", nil},
		"page size too big":   {strings.Replace(base, `{"horizons"`, `{"http":{"page_size":201},"horizons"`, 1), "page_size", nil},
		"limits inconsistent": {strings.Replace(base, `{"horizons"`, `{"limits":{"warn_bytes":200,"max_bytes":100},"horizons"`, 1), "max_bytes", nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			path := write(t, t.TempDir(), "config.json", tc.body)
			cfg, err := Load(path)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if cfg.Trades.Pairs[0].Counter.Native != true || cfg.Trades.Pairs[0].Base.Code != "MTL" {
					t.Fatalf("pair parsing: %+v", cfg.Trades.Pairs[0])
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestEmptyListsDisableModules(t *testing.T) {
	path := write(t, t.TempDir(), "config.json", `{"horizons":["https://h.example"],"data_dir":"data","accounts":{"assets":[]},"trades":{"pairs":[]}}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AccountsEnabled() || cfg.TradesEnabled() {
		t.Fatal("modules should be disabled")
	}
	if *cfg.Trades.ResolutionMinutes != 15 {
		t.Fatalf("resolution default: %d", *cfg.Trades.ResolutionMinutes)
	}
}

func TestHorizonForms(t *testing.T) {
	var c Config
	body := `{"horizons":["https://a.example", {"url":"http://10.0.0.5:8000","private":true,"name":"office"}],"data_dir":"data","accounts":{"assets":[]},"trades":{"pairs":[]}}`
	if err := json.Unmarshal([]byte(body), &c); err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.Horizons[0].URL != "https://a.example" || c.Horizons[0].Private {
		t.Fatalf("plain horizon: %+v", c.Horizons[0])
	}
	if c.Horizons[1].URL != "http://10.0.0.5:8000" || !c.Horizons[1].Private || c.Horizons[1].Name != "office" {
		t.Fatalf("object horizon: %+v", c.Horizons[1])
	}
	b, _ := c.Horizons[0].MarshalJSON()
	if string(b) != `"https://a.example"` {
		t.Fatalf("marshal plain: %s", b)
	}
	b, _ = c.Horizons[1].MarshalJSON()
	if !strings.Contains(string(b), `"private":true`) {
		t.Fatalf("marshal object: %s", b)
	}
	bad := `{"horizons":[{"url":"http://10.0.0.5:8000","privat":true}]}`
	if err := json.Unmarshal([]byte(bad), &c); err == nil {
		t.Fatal("expected error for unknown field in horizon object")
	}
}

func TestAssetForms(t *testing.T) {
	var a asset.Asset
	if err := a.UnmarshalJSON([]byte(`{"type":"native"}`)); err != nil || !a.Native || a.Type() != "native" || a.String() != "native" || a.Short() != "XLM" {
		t.Fatalf("native: %+v %v", a, err)
	}
	if err := a.UnmarshalJSON([]byte(`{"code":"EURMTL","issuer":"` + iss + `"}`)); err != nil || a.Type() != "credit_alphanum12" {
		t.Fatalf("alphanum12: %+v %v", a, err)
	}
	if err := a.UnmarshalJSON([]byte(`{"type":"credit_alphanum4","code":"MTL","issuer":"` + iss + `"}`)); err != nil || a.Type() != "credit_alphanum4" {
		t.Fatalf("alphanum4: %+v %v", a, err)
	}
	for _, bad := range []string{`{"type":"native","code":"X"}`, `{"type":"credit_alphanum5","code":"MTL","issuer":"` + iss + `"}`, `{"code":"TOOLONGCODE123","issuer":"` + iss + `"}`, `{"code":"MTL","issuer":"GACK"}`, `{"code":"MTL"}`} {
		if err := a.UnmarshalJSON([]byte(bad)); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
	if err := a.UnmarshalJSON([]byte(`{"code":"MTL","issuer":"` + iss + `"}`)); err != nil {
		t.Fatal(err)
	}
	q := url.Values{}
	a.SetParams("base", q)
	if q["base_asset_code"][0] != "MTL" || q["base_asset_type"][0] != "credit_alphanum4" || q["base_asset_issuer"][0] != iss {
		t.Fatalf("params: %v", q)
	}
}

func TestDuration(t *testing.T) {
	var d Duration
	if err := d.UnmarshalJSON([]byte(`"90s"`)); err != nil || d.D() != 90*time.Second {
		t.Fatalf("string: %v %v", d, err)
	}
	if err := d.UnmarshalJSON([]byte(`30`)); err != nil || d.D() != 30*time.Second {
		t.Fatalf("number: %v %v", d, err)
	}
}

func TestDefaultConfigPath(t *testing.T) {
	if p := DefaultConfigPath(func(string) string { return "" }); !strings.HasSuffix(p, "config.json") {
		t.Fatalf("default: %s", p)
	}
	if p := DefaultConfigPath(func(string) string { return "/x/y.json" }); p != "/x/y.json" {
		t.Fatalf("env: %s", p)
	}
}

func TestNormalizeRepoURL(t *testing.T) {
	same := "https://github.com/Montelibero/MTLHistory"
	for _, v := range []string{"https://github.com/Montelibero/MTLHistory.git", "https://GitHub.com/Montelibero/MTLHistory/", "HTTPS://github.com/Montelibero/MTLHistory", "https://x-access-token:tok@github.com/Montelibero/MTLHistory.git?x=1", "/tmp/local/repo.git", "/tmp/local/repo"} {
		if got := NormalizeRepoURL(v); got != same && !strings.HasPrefix(v, "/tmp") {
			t.Fatalf("%s: got %s", v, got)
		}
	}
	if NormalizeRepoURL("/tmp/local/repo.git") != NormalizeRepoURL("/tmp/local/repo") {
		t.Fatal("local paths must compare equal")
	}
	if NormalizeRepoURL("https://github.com/O/Other") == same {
		t.Fatal("different repos must differ")
	}
}

func TestSanitizeURL(t *testing.T) {
	if s := SanitizeURL("https://user:secret@github.com/o/r.git?x=1#f"); s != "https://github.com/o/r.git" {
		t.Fatalf("got %s", s)
	}
}
