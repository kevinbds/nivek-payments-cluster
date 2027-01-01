# Contributing

Read [docs/contracts.md](docs/contracts.md) first: it has the ground rules and everything two parts of the system must agree on. A change of a
route, a subject, a schema or a manifest changes that file in the same pull request.

## Set up

Go 1.27, Node 22.18 or newer, and `npm ci`. The Go tests need the programs of Postgres (`initdb`, `postgres`) and skip what uses them when they are
missing, except in CI. The fraud service needs Python 3.14.

## Before a pull request

```sh
gofmt -l . && go vet ./... && staticcheck ./...
go test -race ./...
npm run typecheck && npm run test:runtime && npm run test:wasm && npm run test:members
npm run build && npm run test:images && npm run test:browser
```

CI runs all of this, and the tests of the fraud service, which are in the [README](README.md#tests).

## How the code is written

- One source for the browser and Linux. Only `internal/platform` and the hosts of the control plane know where they run. Build tags anywhere else
  need a good reason.
- A message or a request may arrive twice, late, or in the middle of a crash. A change to a consumer comes with a test that does one of these.
- A fix comes with a test that fails without it. Tests that fail at times are bugs.
- An interface needs two users, and a dependency needs a reason. Its license ends up in `LICENSES.txt`.
- Comments give a reason, a limit or a way to fail, never a description of the line below.
- A released migration is never edited. New ones only move forward.
- Settings are environment variables, documented where the service starts and read with `internal/platform`.

A commit does one thing. Its first line is a plain sentence that says what is true after it.
