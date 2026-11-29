// Package gitrepo publishes data files into a git branch using the git
// executable. Commits are built with plumbing commands on top of the current
// remote tip, so the work tree is never modified by publishing, force pushes
// are impossible and a competing collector cannot have its work overwritten.
package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	"github.com/Montelibero/MTLHistory/internal/config"
	"github.com/Montelibero/MTLHistory/internal/store"
)

// MaxPublishAttempts bounds the non-fast-forward retry loop.
const MaxPublishAttempts = 3

// Config configures the repository.
type Config struct {
	Repository  string
	Branch      string
	CheckoutDir string
	UserName    string
	UserEmail   string
	DataDir     string
	Limits      config.Limits
}

// Repo is an open checkout.
type Repo struct {
	cfg     Config
	token   string
	gitUser string
	log     *slog.Logger
	root    string // absolute work tree root
	dataRel string // data directory relative to root, slash separated, "" when equal to root
	dataAbs string
}

// Open opens (or clones) the checkout and verifies its remote.
func Open(ctx context.Context, cfg Config, token, gitUser string, log *slog.Logger) (*Repo, error) {
	if cfg.Repository == "" {
		return nil, errors.New("git.repository is not configured")
	}
	if cfg.Branch == "" {
		cfg.Branch = "main"
	}
	r := &Repo{cfg: cfg, token: token, gitUser: gitUser, log: log.With("module", "git")}
	r.dataAbs = filepath.Clean(cfg.DataDir)

	dir := cfg.CheckoutDir
	fi, err := os.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
			return nil, err
		}
		if err := r.clone(ctx); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	case !fi.IsDir():
		return nil, fmt.Errorf("checkout_dir %s is not a directory", dir)
	default:
		empty, err := isEmptyDir(dir)
		if err != nil {
			return nil, err
		}
		if empty {
			if err := r.clone(ctx); err != nil {
				return nil, err
			}
		} else if err := r.verifyExisting(ctx); err != nil {
			return nil, err
		}
	}

	root, err := r.git(ctx, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, err
	}
	r.root = filepath.Clean(strings.TrimSpace(root))
	rel, err := filepath.Rel(r.root, r.dataAbs)
	if err != nil {
		return nil, err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("data_dir %s is outside of the git checkout %s", r.dataAbs, r.root)
	}
	r.dataRel = filepath.ToSlash(rel)
	r.log.Info("checkout ready", "dir", r.root, "branch", r.cfg.Branch, "data_dir", r.dataAbs)
	return r, nil
}

func (r *Repo) clone(ctx context.Context) error {
	r.log.Info("cloning repository", "url", config.SanitizeURL(r.cfg.Repository), "branch", r.cfg.Branch, "dir", r.cfg.CheckoutDir)
	_, err := r.run(ctx, filepath.Dir(r.cfg.CheckoutDir), nil, nil,
		"clone", "--quiet", "--depth", "1", "--single-branch", "--branch", r.cfg.Branch, r.cfg.Repository, r.cfg.CheckoutDir)
	return err
}

func (r *Repo) verifyExisting(ctx context.Context) error {
	out, err := r.git(ctx, "rev-parse", "--is-inside-work-tree")
	if err != nil || strings.TrimSpace(out) != "true" {
		return fmt.Errorf("checkout_dir %s exists but is not a git work tree", r.cfg.CheckoutDir)
	}
	remote, err := r.git(ctx, "remote", "get-url", "origin")
	if err != nil {
		return fmt.Errorf("checkout %s has no origin remote: %w", r.cfg.CheckoutDir, err)
	}
	if config.NormalizeRepoURL(remote) != config.NormalizeRepoURL(r.cfg.Repository) {
		return fmt.Errorf("checkout %s has origin %s but git.repository is %s", r.cfg.CheckoutDir, config.SanitizeURL(remote), config.SanitizeURL(r.cfg.Repository))
	}
	return nil
}

// Fetch updates the remote-tracking ref of the configured branch.
func (r *Repo) Fetch(ctx context.Context) error {
	ref := "+refs/heads/" + r.cfg.Branch + ":refs/remotes/origin/" + r.cfg.Branch
	_, err := r.git(ctx, "fetch", "--quiet", "origin", ref)
	return err
}

// Rev returns the current commit id of the remote branch.
func (r *Repo) Rev(ctx context.Context) (string, error) {
	out, err := r.git(ctx, "rev-parse", "refs/remotes/origin/"+r.cfg.Branch)
	if err != nil {
		return "", fmt.Errorf("cannot resolve origin/%s (does the branch exist?): %w", r.cfg.Branch, err)
	}
	return strings.TrimSpace(out), nil
}

// Reader implements store.Committer: it reads from the current remote tip.
func (r *Repo) Reader() (store.Reader, error) {
	rev, err := r.Rev(context.Background())
	if err != nil {
		return nil, err
	}
	return revReader{r: r, rev: rev}, nil
}

// RemoteReader returns a reader for the given commit.
func (r *Repo) RemoteReader(rev string) store.Reader { return revReader{r: r, rev: rev} }

type revReader struct {
	r   *Repo
	rev string
}

func (rr revReader) ReadFile(path string) ([]byte, bool, error) {
	full := rr.r.dataPath(path)
	out, err := rr.r.git(context.Background(), "ls-tree", "-z", rr.rev, "--", full)
	if err != nil {
		return nil, false, err
	}
	fields := strings.Fields(out)
	if len(fields) < 3 {
		return nil, false, nil
	}
	content, err := rr.r.git(context.Background(), "cat-file", "-p", fields[2])
	if err != nil {
		return nil, false, err
	}
	return []byte(content), true, nil
}

// Commit implements store.Committer. It re-reads the remote state before
// every attempt, applies the plan on top of it and pushes a normal (never
// forced) commit. On a non-fast-forward rejection the plan is re-applied on
// the new tip up to MaxPublishAttempts times.
func (r *Repo) Commit(ctx context.Context, plan store.Plan, force bool) (store.Status, error) {
	var lastErr error
	for attempt := 1; attempt <= MaxPublishAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if err := r.Fetch(ctx); err != nil {
			return "", err
		}
		rev, err := r.Rev(ctx)
		if err != nil {
			return "", err
		}
		read := r.RemoteReader(rev)
		if !force {
			fresh, why, err := plan.Fresh(read)
			if err != nil {
				return "", err
			}
			if fresh {
				r.log.Info("result already published by another collector, skipping", "data_module", plan.Module(), "reason", why)
				return store.StatusSkipped, nil
			}
		}
		files, err := plan.Build(read)
		if err != nil {
			return "", err
		}
		// Drop files whose content is already on the remote: no empty commits.
		for p, b := range files {
			cur, ok, err := read.ReadFile(p)
			if err != nil {
				return "", err
			}
			if ok && bytes.Equal(cur, b) {
				delete(files, p)
			}
		}
		if len(files) == 0 {
			r.log.Info("nothing to publish", "data_module", plan.Module())
			return store.StatusNoChange, nil
		}
		for p, b := range files {
			if err := store.CheckLimits(r.log, r.cfg.Limits, p, int64(len(b))); err != nil {
				return "", err
			}
		}
		commit, err := r.push(ctx, rev, files, plan.Message())
		if err == nil {
			r.log.Info("published", "data_module", plan.Module(), "commit", commit, "files", len(files), "message", plan.Message())
			r.syncWorkTree(ctx, commit)
			return store.StatusPublished, nil
		}
		lastErr = err
		if !isRejected(err) || attempt == MaxPublishAttempts {
			return "", err
		}
		r.log.Warn("remote branch advanced meanwhile, re-applying on the current state", "data_module", plan.Module(), "attempt", attempt)
	}
	return "", lastErr
}

func (r *Repo) push(ctx context.Context, parent string, files map[string][]byte, message string) (string, error) {
	tmp, err := os.MkdirTemp("", "mtlhistory-index-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	indexEnv := []string{"GIT_INDEX_FILE=" + filepath.Join(tmp, "index")}
	dir := r.cfg.CheckoutDir

	if _, err := r.run(ctx, dir, indexEnv, nil, "read-tree", parent); err != nil {
		return "", err
	}
	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		out, err := r.run(ctx, dir, indexEnv, bytes.NewReader(files[p]), "hash-object", "-w", "--stdin")
		if err != nil {
			return "", err
		}
		blob := strings.TrimSpace(out)
		if _, err := r.run(ctx, dir, indexEnv, nil, "update-index", "--add", "--cacheinfo", "100644,"+blob+","+r.dataPath(p)); err != nil {
			return "", err
		}
	}
	tree, err := r.run(ctx, dir, indexEnv, nil, "write-tree")
	if err != nil {
		return "", err
	}
	commit, err := r.run(ctx, dir, nil, nil,
		"-c", "user.name="+r.cfg.UserName, "-c", "user.email="+r.cfg.UserEmail, "-c", "commit.gpgsign=false",
		"commit-tree", strings.TrimSpace(tree), "-p", parent, "-m", message)
	if err != nil {
		return "", err
	}
	commit = strings.TrimSpace(commit)
	if _, err := r.run(ctx, dir, nil, nil, "push", "--quiet", "origin", commit+":refs/heads/"+r.cfg.Branch); err != nil {
		return "", err
	}
	return commit, nil
}

// syncWorkTree fast-forwards the local branch when it is checked out and clean.
// It is a convenience for humans inspecting the checkout and never fails hard.
func (r *Repo) syncWorkTree(ctx context.Context, commit string) {
	status, err := r.run(ctx, r.cfg.CheckoutDir, nil, nil, "status", "--porcelain", "--untracked-files=no")
	if err != nil {
		r.log.Debug("work tree not updated", "err", err)
		return
	}
	if strings.TrimSpace(status) != "" {
		r.log.Debug("work tree has local changes, not updating it")
		return
	}
	cur, err := r.run(ctx, r.cfg.CheckoutDir, nil, nil, "symbolic-ref", "-q", "HEAD")
	if err != nil || strings.TrimSpace(cur) != "refs/heads/"+r.cfg.Branch {
		r.log.Debug("HEAD is not on the data branch, work tree left as is")
		return
	}
	if _, err := r.run(ctx, r.cfg.CheckoutDir, nil, nil, "merge", "--ff-only", "--quiet", commit); err != nil {
		r.log.Debug("work tree not fast-forwarded", "err", err)
		return
	}
	r.log.Debug("work tree fast-forwarded", "commit", commit)
}

func isRejected(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, s := range []string{"non-fast-forward", "fetch first", "stale info", "rejected"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

func (r *Repo) dataPath(p string) string {
	if r.dataRel == "" || r.dataRel == "." {
		return p
	}
	return r.dataRel + "/" + p
}

func (r *Repo) git(ctx context.Context, args ...string) (string, error) {
	return r.run(ctx, r.cfg.CheckoutDir, nil, nil, args...)
}

// run executes git with the given arguments in cwd. Credentials are passed
// through an in-memory credential helper that reads GIT_TOKEN from the
// environment; the helper itself is configured through GIT_CONFIG_KEY_*/VALUE_*
// so nothing secret ever appears in URLs, git configuration files, command
// lines or logs.
func (r *Repo) run(ctx context.Context, cwd string, extraEnv []string, stdin io.Reader, args ...string) (string, error) {
	full := append([]string{"-c", "gc.auto=0"}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Dir = cwd
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_TOKEN="+r.token, "GIT_USER="+r.gitUser)
	if r.token != "" {
		env = append(env,
			"GIT_CONFIG_COUNT=2",
			"GIT_CONFIG_KEY_0=credential.helper", "GIT_CONFIG_VALUE_0=", // drop helpers from user/system config
			"GIT_CONFIG_KEY_1=credential.helper", "GIT_CONFIG_VALUE_1="+credentialHelper,
		)
	}
	env = append(env, extraEnv...)
	cmd.Env = env
	cmd.Stdin = stdin
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		if r.token != "" {
			msg = strings.ReplaceAll(msg, r.token, "***")
		}
		return "", fmt.Errorf("git %s: %s", args[0], msg)
	}
	return stdout.String(), nil
}

// credentialHelper is executed by git through sh; it only answers "get" and
// reads the secret from the environment.
const credentialHelper = `!f() { if [ "$1" = get ]; then printf 'username=%s\npassword=%s\n' "$GIT_USER" "$GIT_TOKEN"; fi; return 0; }; f`

func isEmptyDir(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	return len(entries) == 0, nil
}
