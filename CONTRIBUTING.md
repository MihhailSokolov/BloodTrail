# Contributing

Thanks for looking at BloodTrail. It is a small, correctness-obsessed codebase;
the notes below are what keep it that way.

## Development setup

- Go: the version pinned in [go.mod](go.mod).
- The integration suite needs a disposable PostgreSQL, reached with the
  `sslmode=disable` CI uses, since that server runs with TLS off:

      docker compose -f docker-compose.test.yml up -d
      export BLOODTRAIL_TEST_PG='postgresql://bloodtrail:bloodtrail@127.0.0.1:55432/bloodtrail?sslmode=disable'

  The suite wipes and reseeds that database freely.

## Before opening a pull request

Run these locally:

    make test          # unit suite
    make lint          # golangci-lint, integration-tagged code included; refuses any
                       # version but the one CI pins
    make integration   # the full -tags integration suite against BLOODTRAIL_TEST_PG
    make test-bench-scripts test-build-scripts  # when touching bench/ or build/ scripts

CI (`.github/workflows/`) runs more than that, so green locally is necessary but not
sufficient:

- `ci.yml` runs the unit and integration suites with `-race` (`go test -race ./...`, and
  `go test -race -tags integration -count=1 -p 1 ./...`) -- add `-race` locally when
  touching concurrency; golangci-lint with `--build-tags integration`, so the
  integration-tagged code is linted too; `go vet` and `go test` in `bench/csrbench`, a
  separate module the `./...` patterns above never reach; the benchmark and build
  scripts' own tests (`make test-bench-scripts`, `make test-build-scripts`); a
  patch-guard job that checks `patches/bloodhound-driver.patch` still applies
  (`git apply --check`) to every supported upstream tag (`build/upstream-tags.sh`: each
  stable BloodHound CE release from v9.6.0 on, read from upstream's release list -- so a
  new upstream release can turn this job red on a change that did not touch the patch;
  that is the signal to update the patch, not noise); and the `dawgs-versions` and
  `dawgs` jobs (`build/dawgs-suites.sh`): the first resolves the dawgs version each
  supported release's image would ship, leaving out, with a warning, a release whose
  version is not listed in `internal/engine/dialect/versions.txt`, and the second runs the
  unit and integration suites against every one other than `go.mod`'s, one matrix leg per
  version (`go get` switches to a newer Go where a version needs it).
  `TestTranslatesAsWritten` pins which shapes each dialect's dawgs releases translate
  wrongly; one that repairs such a shape fails it, which is the signal to compare that
  shape with PostgreSQL and move its row.
- `vet-dawgs.yml` runs daily. When a BloodHound release ships a dawgs version that is not
  listed, it runs the suites and the end-to-end test against it and files an issue with the
  outcome, and with a branch that lists the version if they passed. What to check before
  merging that is in [build/README.md](build/README.md#a-new-dawgs-version).
- `e2e.yml` builds the patched image and runs `build/e2e.sh`, the full
  install/verify/rollback cycle against a live compose stack, for the oldest and the
  newest supported upstream release whose dawgs is listed (needs Docker; see
  [build/README.md](build/README.md#end-to-end-test)).
- The two workflows that run on pull requests, `ci.yml` and `e2e.yml`, each end in an
  aggregate job, `ci-ok` and `e2e-ok`, that fails unless every job before it succeeded;
  those two are the checks to require before merging (see
  [build/README.md](build/README.md#merge-gate)). A job added to a workflow belongs in
  its gate's `needs`.

## Ground rules the codebase follows

- **Decline over guess.** The engine serves a query only when its behavior is
  pinned to what the PostgreSQL driver would return; anything uncertain
  delegates. A change that widens serving needs differential evidence against
  the live pg oracle (see the `*_integration_test.go` differential suites) --
  not an argument.
- **Every behavior change lands with a test that fails without it.**
- **Measured numbers, not invented ones.** Enforced thresholds in the benches
  are derived as measured-worst × ~1.75 and pinned by a `TestMeasured*` test;
  don't move a bar without a fresh measurement (each bench README records the
  derivation history).
- New Go files start with `// SPDX-License-Identifier: Apache-2.0` (files
  derived from upstream carry upstream's full header instead).
- No local paths, usernames, or machine-specific details in code, comments, or
  committed output.

## Security issues

See [SECURITY.md](SECURITY.md) -- please do not open public issues for
vulnerabilities.
