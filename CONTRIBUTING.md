# Contributing

Bug reports are welcome. Say which browsers and versions were on both sides,
what the page showed, and what the browser console says.

Before a larger change, open an issue first. The code in `web/engine` is shared
with filester.app, so a change there has to work on both, and some are turned
down for that reason only.

For a change to be taken:

1. `go vet ./... && go test -race ./...` and the browser test (README, "Tests")
   pass.
2. A change of behaviour comes with a test that fails without it.
3. You agree to the [contributor licence agreement](CLA.md) by writing in the
   pull request: "I have read the CLA and agree to it."

The agreement is needed because the engine is also used in Filester's own
products, which are not under the AGPL. You keep the copyright in your work.
