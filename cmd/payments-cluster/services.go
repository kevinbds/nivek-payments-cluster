// Package main imports every service so it can register itself.
package main

import (
	_ "github.com/kevinbds/nivek-payments-cluster/internal/cdc"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/controlplane"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/ledger"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/loadgen"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/objectstore"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/payments/api"
	_ "github.com/kevinbds/nivek-payments-cluster/internal/payments/processor"
)
