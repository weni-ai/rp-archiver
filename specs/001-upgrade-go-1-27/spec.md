# Engineering Specification: Upgrade Go Toolchain to 1.27

**Repository**: `weni-ai/rp-archiver` — backend

**Feature Branch**: `002-upgrade-go-1-27`

**Created**: 2026-12-11

**Status**: Draft

## Origin Without Product Spec

- Product Spec: none
- Problem: The repository pins Go `1.23.0` in `go.mod`, `golang:1.23-alpine3.20` in `docker/Dockerfile`, and `1.23.0` in `.specify/memory/constitution.md`, while `.github/workflows/ci.yml` runs on `golang:1.25-trixie`. This leaves the build and runtime toolchain behind current Go releases and misaligned between CI, Docker, and module metadata across all archiver slices (archive building, rollup, upload, deletion, and cycle scheduling).
- Acceptance criteria:
  - `go.mod` declares `go 1.27`, and `go mod tidy` produces no unrelated diff.
  - The CI `Test` job runs on `golang:1.27.5-trixie`, and `go test -p=1 ./...`, `gofmt`, and `go vet` pass.
  - The Docker image builds on an existing Go 1.27 Alpine builder tag and the resulting `rp-archiver` binary starts.
  - Any compile errors, `go vet` findings, or deprecated API usage introduced by Go 1.27 are fixed, or explicitly justified in this spec.
  - Dependencies and standard library usage are checked for known vulnerabilities (e.g. `govulncheck ./...`) per Principle VI and Quality Gate 9.
  - `.specify/memory/constitution.md` reflects Go `1.27` in "Technology & Operational Constraints", removes `TODO(GO_TOOLCHAIN)` from the Sync Impact Report, and bumps its version by a PATCH increment (`2.1.0` → `2.1.1`) via pull request.
  - `WENI-CHANGELOG.md` records the toolchain upgrade as `1.7.1`, the next patch after `1.7.0`.
  - Rollback is reverting the change to Go 1.23 with no schema or data impact.

## Scope in This Repository

**This repository implements**: Upgrading every Go toolchain version pin in `weni-ai/rp-archiver` (`go.mod`, `.github/workflows/ci.yml`, `docker/Dockerfile`, `.specify/memory/constitution.md`, and `WENI-CHANGELOG.md`), resolving any Go 1.27 compilation/`go vet`/deprecation issues if encountered, verifying the Docker build and binary startup, and running vulnerability checks (`govulncheck ./...`).

**Out of scope here**:
- Functional behavior changes to archive building, rollup, upload, deletion, or cycle scheduling.
- Dependency upgrades beyond what Go 1.27 strictly requires to compile and pass tests.
- Refactors, reformatting, or unrelated lint fixes outside Go 1.27 compatibility.
- Editing upstream `CHANGELOG.md` or combining this change with an upstream `nyaruka/rp-archiver` merge.
- Editing `README.md` (it does not currently document a Go version requirement).
- Changes to RapidPro, mailroom, or Kubernetes manifests (`weni-ai/kubernetes-manifests-platform`, which is updated automatically by release tag workflows).

**Depends on**: Official Docker Hub images (`golang:1.27.5-trixie` for CI, an existing `golang:1.27-alpine*` tag for the Docker builder, and `alpine:3.20` for the runtime stage) and the Go module proxy / checksum database (`proxy.golang.org`, `sum.golang.org`).

## Current State

- `go.mod` — declares `go 1.23.0` on line 45.
- `.github/workflows/ci.yml` — runs the `Test` job in container `golang:1.25-trixie` with a `postgres:15-alpine` service, executing `go test -p=1 -coverprofile=coverage.text -covermode=atomic ./...`. This mismatches `go.mod` and `docker/Dockerfile`.
- `docker/Dockerfile` — multi-stage build using `FROM golang:1.23-alpine3.20 AS builder` to compile `./cmd/rp-archiver/*.go` into `/bin/rp-archiver`, then copies the binary into `FROM alpine:3.20` with `tzdata` installed.
- `.specify/memory/constitution.md` — currently at version `2.1.0`; states `Go, at the version declared in go.mod (currently 1.23.0)` under "Technology & Operational Constraints" and lists `TODO(GO_TOOLCHAIN): CI uses golang:1.25 while go.mod and docker/Dockerfile use 1.23` in the Sync Impact Report.
- `WENI-CHANGELOG.md` — latest entry on `main` is `1.7.0` (call recordings retention); previous Go 1.23 upgrade was recorded under `1.2.4-archiver-7.1.1`.
- `README.md` — documents build/test commands (`go build`, `go test ./... -p=1`) without pinning a Go version; no change required.
- `cmd/rp-archiver/` and `archives/` — single Go binary and domain package (`archives.go`, `config.go`, `messages.go`, `metrics.go`, `runs.go`, `s3.go`, `utils.go`, `archives_test.go`). No functional changes are planned unless Go 1.27 surfaces compile errors, `go vet` findings, or deprecated API issues.

## Technical Approach

### Components Affected

| Component | Change | Why |
|-----------|--------|-----|
| `go.mod` | modified | Update `go 1.23.0` directive to `go 1.27` and verify `go mod tidy` produces no unrelated diff. |
| `.github/workflows/ci.yml` | modified | Update `jobs.test.container.image` from `golang:1.25-trixie` to `golang:1.27.5-trixie` to align CI with Go 1.27. |
| `docker/Dockerfile` | modified | Update `builder` stage base image from `golang:1.23-alpine3.20` to an existing Go 1.27 Alpine tag (keeping runtime stage on `alpine:3.20` unless required to change). |
| `.specify/memory/constitution.md` | modified | Update Go version to `1.27` in "Technology & Operational Constraints", remove `TODO(GO_TOOLCHAIN)` from the Sync Impact Report, update `Last Amended`, and bump version `2.1.0` → `2.1.1` (PATCH). |
| `WENI-CHANGELOG.md` | modified | Record the Go 1.27 toolchain upgrade as patch `1.7.1`, above the `1.7.0` call recordings release already on `main`. |
| `cmd/rp-archiver/` / `archives/` | conditional (only if required) | Fix any compile errors, `go vet` findings, or deprecated API usage introduced by Go 1.27; otherwise untouched. |

### Flow

This change modifies the build, test, and container packaging toolchain rather than runtime request/cycle logic:

1. **Module resolution**: `go.mod` specifies `go 1.27`. Running `go mod tidy` under Go 1.27 verifies module graph consistency without introducing unrelated dependency bumps.
2. **CI verification**: GitHub Actions `.github/workflows/ci.yml` executes the `Test` job inside `golang:1.27.5-trixie` against `postgres:15-alpine`, running `go test -p=1 ./...`, `gofmt`, and `go vet`.
3. **Container build and startup**: `docker/Dockerfile` compiles `./cmd/rp-archiver/*.go` in the Go 1.27 Alpine builder stage and copies `/bin/rp-archiver` into the `alpine:3.20` runtime stage. Starting the built image (e.g. `./rp-archiver --help`) verifies the compiled binary executes cleanly on the runtime base.
4. **Vulnerability check**: `govulncheck ./...` scans the module and Go 1.27 standard library for known vulnerabilities.

### Rejected Alternatives

- **Upgrading only `go.mod` while leaving CI on `golang:1.25-trixie`**: Rejected because Go 1.25 cannot build a module declaring `go 1.27` without toolchain auto-downloading, and it would preserve the toolchain mismatch tracked by `TODO(GO_TOOLCHAIN)`.
- **Bundling dependency upgrades (e.g. `aws-sdk-go` v1 → v2 or `raven-go` replacement)**: Rejected per Principle V (Contained Changes) and explicit out-of-scope rules; dependency migrations belong in their own dedicated changes.
- **Upgrading the runtime `alpine:3.20` base image unconditionally**: Rejected to keep the change minimal and avoid unrelated OS-level changes unless required by the Go 1.27 builder binary.

## Contracts

No public interface (archive JSONL format, S3 object key layout/metadata, `archives_archive` rows, `ARCHIVER_*` configuration surface, or Prometheus metrics) is added, modified, or deprecated by this change.

| Interface | Change | Version impact | Backward compatible |
|-----------|--------|----------------|---------------------|
| All public interfaces (Principle XIII) | unchanged | patch (toolchain-only release `1.7.1`, after `1.7.0` on `main`) | yes |

**Consumers affected**: None. RapidPro, S3 archive consumers, operators, and Prometheus dashboards see no contract changes.

## Non-Functional Requirements

### Peak Load

This toolchain upgrade does not alter runtime concurrency, query shapes, or memory usage. The service continues to operate within its 24-hour daily cycle window between `StartTime` runs as a single instance per RapidPro database (`MaxConcurrentArchivation`, `ParallelArchiveFileCreation`, `MaxConcurrentArchiveUploadDB`, `MaxOpenConnections`). Exact org-level peak figures remain tracked under `TODO(PEAK_LOAD)` in `.specify/memory/constitution.md` and are unaffected by this change.

### Observability

Unchanged. Structured `logrus` logging with `org_id` and archive identity (`archive_type`, `period`, `start_date`, `id`) correlation identifiers, Sentry error forwarding (`logrus_sentry`), and Prometheus metrics on `GET /metrics` remain intact. No new log statements, metrics, secrets, or personal data are introduced.

### Failure Handling

Unchanged. Existing PostgreSQL `context.Context` deadlines (`CommonTimeout`, `RollupOrgTimeout`, `BuildRollupArchiveTimeout`), bounded S3 retry and idempotent deterministic object keys, and per-org error containment are preserved. During CI and image builds, compilation, `go vet`, test, or `govulncheck` failures fail fast and block merge.

### Security and Authorization

- **Trust boundary & authorization**: No new inputs cross the trust boundary and no HTTP endpoints are added or modified. `GET /metrics` remains under the internal-network exception in Principle XVII.
- **Secrets**: No secrets are added or modified; runtime credentials continue to be injected via `ARCHIVER_*` environment variables and GitHub Actions secrets.
- **Supply chain & vulnerabilities**: Only official Docker Hub `golang` / `alpine` images and Go module proxy/checksum-verified dependencies are used. `govulncheck ./...` is executed for this change to satisfy Principle VI and Quality Gate 9.

## Test Strategy

| Success / acceptance criterion | How this repository proves it |
|--------------------------------|-------------------------------|
| `go.mod` declares `go 1.27`, and `go mod tidy` produces no unrelated diff. | Inspect `go.mod` diff and run `go mod tidy` followed by `git diff --exit-code go.mod go.sum`. |
| CI `Test` job runs on `golang:1.27.5-trixie`; `go test -p=1 ./...`, `gofmt`, and `go vet` pass. | Run `gofmt -l .`, `go vet ./...`, and `go test -p=1 ./...` against PostgreSQL locally and verify green CI `Test` job on the PR. |
| Docker image builds on Go 1.27 Alpine builder and resulting binary starts. | Run `docker build -f docker/Dockerfile -t rp-archiver:go127-test .` and `docker run --rm rp-archiver:go127-test --help`. |
| Any Go 1.27 compile errors, `go vet` findings, or deprecated API usage are fixed or justified. | Verified by clean `go build ./...`, `go vet ./...`, and `go test -p=1 ./...` output under Go 1.27. |
| Dependencies checked for known vulnerabilities. | Run `govulncheck ./...` and record findings/resolution in the PR. |
| Constitution updated and `TODO(GO_TOOLCHAIN)` removed. | Inspect `.specify/memory/constitution.md` for `1.27`, removed `TODO(GO_TOOLCHAIN)`, updated Sync Impact Report, and version `2.1.1`. |
| `WENI-CHANGELOG.md` updated under release version. | Inspect `WENI-CHANGELOG.md` for the `1.7.1` entry above `1.7.0`. |
| Rollback reverts to Go 1.23 with no schema or data impact. | Confirm zero database schema, migration, or archive format changes in the PR diff. |

**Flow coverage**: The existing end-to-end flow suite in `archives/archives_test.go` (`go test -p=1 ./...` against real PostgreSQL) exercises archive building (monthly/daily messages and runs), monthly rollups, S3 upload + `archives_archive` persistence, record deletion, broadcast deletion, and org selection.

**Failure paths covered**: Existing failure and refusal-path tests in `archives/archives_test.go` (including deletion abort guards and cross-org isolation) execute unchanged under Go 1.27.

**Stubbed at the boundary**: No new stubs introduced; the existing test harness runs against PostgreSQL (`postgres:15-alpine` in CI) and the repository's current S3 test setup (hermetic S3 migration remains tracked under `TODO(S3_HERMETIC_TESTS)`).

## Rollout and Rollback

- **Rollout**:
  1. Merge the pull request into `main` after at least one approved review and a green CI `Test` job on `golang:1.27.5-trixie`.
  2. Validate in pre-production using `-develop` / `-staging` release tags via `.github/workflows/build-rp-archiver-push-tag-*.yaml` before cutting the unsuffixed production release tag (`1.7.1`).
- **Rollback**: Revert the pull request commit(s) to restore the previous Go toolchain pins, or redeploy the previous container image tag (`1.7.0`). Call recordings retention from `1.7.0` stays in place. Because this change has no database schema, archive format, S3 key layout, or configuration contract changes, rollback is immediate and has zero data impact.

## Constitution Alignment

| Principle | How this spec complies | Exception + justification |
|-----------|------------------------|---------------------------|
| I. Specification Traceability | Opens with `## Origin Without Product Spec` in exact required format; no Product Spec exists. | none |
| III. Version Control and Review | Delivered via PR to `main`, < 2,000 changed lines, requiring 1 approval and green CI `Test` job. | none |
| IV. Commit Messages | Atomic Conventional Commits (`chore:` / `docs:` / `fix:`) <= 50 chars. | none |
| V. Contained Changes | Strictly limited to Go 1.27 toolchain upgrade; no unrelated refactors, dependency upgrades, or upstream merges. | none |
| VI. Security and Secrets | Uses official Docker Hub images, Go module proxy/checksum DB, and runs `govulncheck ./...`. | none |
| XI. Scalability and Peak Load | Peak load behavior and 24h cycle window unchanged; no new in-memory state or query changes. | none |
| XII. Observability and Diagnosable Errors | Existing structured logging, Sentry hook, and Prometheus metrics unchanged. | none |
| XIII. Versioned Contracts | No public contract modified; backward compatible. | none |
| XIV. Changelog Maintenance | Recorded in `WENI-CHANGELOG.md` under next release version; upstream `CHANGELOG.md` untouched. | none |
| XV. Tests Exercise Flows | Full existing flow test suite (`go test -p=1 ./...`) runs against PostgreSQL under Go 1.27. | none |
| XVII. Explicit, Scoped Authorization | No HTTP endpoints or org-scoped queries added or modified. | none |
| XVIII. Verification Integrity | No tests or checks silenced or skipped; `go vet` and `go test -p=1 ./...` must pass. | none |
| XIX. Proportional Design | Minimal toolchain-only edits; no speculative abstractions. | none |
| XX. Code Clarity and Language | Spec, changelog, and any compatibility fixes written in English. | none |
| XXI. Backward-Compatible Data Evolution | No schema or persisted data changes. | none |
| Governance (Constitution Amendment) | `.specify/memory/constitution.md` amended via PR with Sync Impact Report update, PATCH bump (`2.1.0` → `2.1.1`), `Ratified` preserved, `Last Amended` updated. | none |

## Implementation Decisions

- **Exact CI image tag**: Pin `.github/workflows/ci.yml` to `golang:1.27.5-trixie` as requested, ensuring reproducible CI runs on Debian Trixie while resolving the previous `1.25` vs `1.23` mismatch.
- **Docker builder vs runtime base**: Update only the `builder` stage in `docker/Dockerfile` to an existing Go 1.27 Alpine tag and keep the runtime stage on `alpine:3.20` unless the Go 1.27 binary requires a newer Alpine runtime.
- **Constitution PATCH bump**: Updating the Go version in "Technology & Operational Constraints" and resolving `TODO(GO_TOOLCHAIN)` does not add, remove, or redefine any principle, so it is a PATCH bump (`2.1.0` → `2.1.1`) per Governance.
- **Lite vs full cycle**: Because this change does not modify deletion paths, public contracts, or cross-org concurrency, it is eligible for either the lite cycle (`/speckit-implement`) or full cycle (`/speckit-plan`), at the developer's choice.
- **Go 1.27 `compress/gzip` test expectations**: Go 1.27's `compress/flate` / `compress/gzip` encoder produces slightly different compressed byte streams (e.g. 20 bytes vs 23 bytes for an empty gzip stream) while decompressing to the exact same JSONL fixture content (`assertArchiveFile` passes unchanged). Updated the expected compressed sizes and MD5 hashes in `archives/archives_test.go` (`TestCreateMsgArchive`, `TestCreateRunArchive`).
