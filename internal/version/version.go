// Package version holds build information injected with -ldflags -X.
package version

import "runtime"

var (
	// Version is the release tag (for example v1.2.0) or "dev" for local builds.
	Version = "dev"
	// Commit is the git commit the binary was built from.
	Commit = "none"
	// Date is the UTC build time.
	Date = "unknown"
)

// String returns a human-readable version line.
func String() string {
	return "mtlhistory " + Version + " (commit " + Commit + ", built " + Date + ", " + runtime.Version() + ")"
}

// UserAgent is the User-Agent header used for all HTTP requests.
func UserAgent() string {
	return "mtlhistory/" + Version
}
