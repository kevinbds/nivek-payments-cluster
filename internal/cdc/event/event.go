// Package event is the message that change data capture publishes. It has no
// dependencies, so whoever consumes it does not carry a database driver.
package event

import "encoding/json"

// Change is the message of subject cdc.<schema>.<table>. Names are Debezium's.
type Change struct {
	Op     string          `json:"op"` // c, u, d, or r for rows that existed before the capture
	Before json.RawMessage `json:"before"`
	After  json.RawMessage `json:"after"`
	Source Origin          `json:"source"`
	TsMS   int64           `json:"ts_ms"`
}

// Origin says where a change comes from.
type Origin struct {
	Schema string `json:"schema"`
	Table  string `json:"table"`
	TxID   string `json:"txid"`
	LSN    int64  `json:"lsn"` // orders the changes of a row

	// Fractional lists the columns that can hold fractions. JSON writes the
	// float 1.0 as 1, and whoever creates a column from that would pick an integer.
	Fractional []string `json:"fractional,omitempty"`
}
