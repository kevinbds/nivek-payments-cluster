// Package lake holds the SQL models of the silver and gold tables. README.md
// explains how to write one, and internal/lake/models runs them.
package lake

import "embed"

// Models has one file per table: models/<namespace>/<name>.sql.
//
//go:embed models/*/*.sql
var Models embed.FS
