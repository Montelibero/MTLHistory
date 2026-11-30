// Command mtlhistory archives public Stellar Horizon data (account snapshots
// and 15-minute trade aggregations) into a git repository.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/Montelibero/MTLHistory/internal/app"
	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/logging"
	"github.com/Montelibero/MTLHistory/internal/version"
)

const usageText = `mtlhistory — archives Stellar Horizon data into git

Usage:
  mtlhistory [flags] <command> [flags]

Commands:
  accounts   Collect the daily account snapshot into data_dir (no git)
  trades     Update monthly trade aggregation files in data_dir (no git)
  run        Sync git, check freshness, collect and publish both modules
  trades-backfill  Import the whole available history of every pair into the
             monthly files and publish it as one commit (idempotent)
  trades-import --file ROWS.json [--source NAME]
             Merge an export of aggregation buckets (BigQuery/Hubble query
             reproducing Horizon) into the monthly files and publish it
  daemon     Run "run" daily at --at (UTC) with bounded retries
  smoke      Check Horizon sources, pagination and formats; writes nothing
  version    Print version
  help       Show this help

Flags:
`

func main() {
	os.Exit(run())
}

type flags struct {
	configPath   string
	force        bool
	logLevel     string
	logFormat    string
	at           string
	retryAfter   time.Duration
	maxRetries   int
	importFile   string
	importSource string
}

func register(fs *flag.FlagSet, f *flags) {
	fs.StringVar(&f.configPath, "config", "", "config file (overrides CONFIG_PATH; default config.json next to the binary)")
	fs.BoolVar(&f.force, "force", f.force, "collect again even if today's result exists (never affects git push)")
	fs.StringVar(&f.logLevel, "log-level", f.logLevel, "log level: debug, info, warn or error (LOG_LEVEL)")
	fs.StringVar(&f.logFormat, "log-format", f.logFormat, "log format: text or json (LOG_FORMAT)")
	fs.StringVar(&f.importFile, "file", "", "trades-import: JSON export of aggregation buckets (bq query --format=json)")
	fs.StringVar(&f.importSource, "source", "hubble", "trades-import: source name recorded in meta.imports")
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	// The snapshot is held in memory as ~100 MiB of JSON; a tighter GC keeps the
	// peak footprint of the daily job well below a gigabyte (GOGC env still wins).
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(40)
	}

	f := flags{
		logLevel:   envOr("LOG_LEVEL", "info"),
		logFormat:  envOr("LOG_FORMAT", "text"),
		at:         envOr(config.EnvRunAtUTC, config.DefaultSchedule),
		retryAfter: 30 * time.Minute,
		maxRetries: 4,
	}
	global := flag.NewFlagSet("mtlhistory", flag.ContinueOnError)
	global.SetOutput(os.Stderr)
	global.Usage = func() { fmt.Fprint(os.Stderr, usageText); global.PrintDefaults() }
	register(global, &f)
	if err := global.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	cmd, rest := global.Arg(0), global.Args()[1:]
	if cmd == "" {
		global.Usage()
		return 2
	}
	if cmd == "help" || cmd == "version" {
		if cmd == "version" {
			fmt.Println(version.String())
		} else {
			global.Usage()
		}
		return 0
	}

	sub := flag.NewFlagSet(cmd, flag.ContinueOnError)
	sub.SetOutput(os.Stderr)
	register(sub, &f)
	switch cmd {
	case "daemon":
		sub.StringVar(&f.at, "at", f.at, "daily run time HH:MM in UTC (RUN_AT_UTC)")
		sub.DurationVar(&f.retryAfter, "retry-after", f.retryAfter, "delay before retrying a failed run")
		sub.IntVar(&f.maxRetries, "max-retries", f.maxRetries, "retries per day after a failed run")
	case "accounts", "trades", "run", "smoke", "trades-backfill", "trades-import":
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		global.Usage()
		return 2
	}
	sub.Usage = func() { fmt.Fprintf(os.Stderr, "mtlhistory %s [flags]\n\n", cmd); sub.PrintDefaults() }
	if err := sub.Parse(rest); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	level := slog.LevelInfo
	switch strings.ToLower(f.logLevel) {
	case "debug":
		level = slog.LevelDebug
	case "info":
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		fmt.Fprintf(os.Stderr, "invalid --log-level %q\n", f.logLevel)
		return 2
	}
	red := logging.NewRedactor()
	log := logging.New(level, strings.ToLower(f.logFormat), os.Stdout, red)
	slog.SetDefault(log)

	path := f.configPath
	if path == "" {
		path = config.DefaultConfigPath(os.Getenv)
	}
	abs, err := filepath.Abs(path)
	if err == nil {
		path = abs
	}
	cfg, err := config.Load(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		return 2
	}
	log.Info("mtlhistory starting", "version", version.Version, "commit", version.Commit, "config", cfg.Path, "command", cmd)

	a := app.New(cfg, f.force, red, log)
	switch cmd {
	case "version":
		return 0
	case "accounts":
		err = a.Accounts(ctx)
	case "trades":
		err = a.Trades(ctx)
	case "trades-backfill":
		err = a.TradesBackfill(ctx)
	case "trades-import":
		if f.importFile == "" {
			fmt.Fprintln(os.Stderr, "trades-import requires --file")
			return 2
		}
		err = a.TradesImport(ctx, f.importFile, f.importSource)
	case "run":
		err = a.Run(ctx)
	case "smoke":
		err = a.Smoke(ctx)
	case "daemon":
		err = a.Daemon(ctx, f.at, f.retryAfter, f.maxRetries)
	}
	if err == nil {
		return 0
	}
	if errors.Is(err, app.ErrInterrupted) {
		log.Error("terminated by signal during a run", "err", err)
		return 1
	}
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		log.Error("terminated by signal", "err", err)
		return 1
	}
	log.Error("failed", "command", cmd, "err", err)
	return 1
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
