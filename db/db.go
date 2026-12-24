// Package db embeds the schema, so every pod carries the migrations it needs.
package db

import "embed"

// Migrations holds migrations/NNNN_name.sql. Numbers 0001 to 0099 belong to
// the payments services, 0100 to 0199 to change data capture.
//
//go:embed migrations/*.sql
var Migrations embed.FS
