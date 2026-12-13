// Package version holds the single version constant every mqlite binary
// reports (mqlite CLI/broker and mqlite-mcp). Both release workflows verify it against
// the release tag before building, so a tag whose binaries would self-report a
// different version cannot ship.
package version

import "strings"

// Version is the semantic version of this source tree, without the tag's "v"
// prefix. Bump it in the release PR; the tag must match (CI-enforced — a
// pre-release tag like v0.3.0-rc.1 is checked against its base version).
const Version = "0.4.3"

// BuildVersion optionally overrides Reported at link time for unreleased demo
// or canary builds via:
//
//	-ldflags "-X github.com/mqlitehq/mqlite/internal/version.BuildVersion=..."
//
// Official builds leave BuildVersion empty so binaries report Version verbatim.
var BuildVersion string

// Reported returns BuildVersion when set (trimmed) and Version otherwise.
func Reported() string {
	if v := strings.TrimSpace(BuildVersion); v != "" {
		return v
	}
	return Version
}
