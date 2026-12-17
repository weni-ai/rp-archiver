# Engineering Specification: S3 default credential chain (IRSA)

**Repository**: rp-archiver — backend

**Feature Branch**: `003-s3-irsa-credentials`

**Created**: 2026-12-14

**Status**: Draft

**Cycle**: SDD Lite (spec → implement). No plan.md, tasks.md, or analyze. Justified: one repository, no schema, no new public route, no change to deletion logic or org-worker sharing. The change is how S3 requests are signed when static keys are absent. Stacked on `001-call-recordings-retention`.

## Origin Without Product Spec

- Product Spec: none
- Problem: Production archiver pods run as the `flows` service account (IRSA), but both S3 clients always sign with `credentials.NewStaticCredentials` from `ARCHIVER_AWS_ACCESS_KEY_ID` / `ARCHIVER_AWS_SECRET_ACCESS_KEY`. Cloud cannot attach a policy to that IAM user (legacy account deny). Emptying `archiver-secret` today does not fall through to the role: the SDK keeps a static provider, and if the variables are unset the process still uses the non-functional placeholders `missing_aws_access_key_id` / `missing_aws_secret_access_key`.
- Acceptance criteria:
  1. When both access key and secret are absent (empty, or equal to the `NewConfig()` placeholders), the archive client and the call-recordings client sign with the AWS default credential chain (IRSA on the pod). A startup log line reports `s3_credentials=default_chain` and does not print the key, the secret, or signed headers.
  2. When both access key and secret are present and are not the placeholders, behaviour is unchanged: static keys, same S3 operations, rollback by restoring `archiver-secret`.
  3. When exactly one of the two is present, the process refuses to start and does not make an S3 request.
  4. The S3 endpoint, path-style, and SSL flags are applied only on the S3 service client, not on the AWS session, so a web-identity STS call is not sent to the S3 endpoint.
  5. Call-recordings retention, archive upload, rollup, and record deletion are otherwise unchanged. Period `0` still skips the recordings client.

## Scope in This Repository

**This repository implements**:

- One credential helper used by `NewS3Client` and `NewCallRecordingsS3Client`.
- Session without S3-only settings; S3 endpoint / SSL / path-style on the service client only.
- `aws-sdk-go` at least `v1.38.8` (same as `weni-webchat-socket`), because `v1.13.47`'s default chain has no web-identity provider and fails with `NoCredentialProviders` under IRSA.
- Startup log of the credential mode (`static_keys` or `default_chain`).
- Tests for static, default-chain, partial, and placeholder-as-absent cases.
- README and `WENI-CHANGELOG.md` (`1.8.0`).

**Out of scope here**:

- Removing keys from `archiver-secret` (Cloud).
- IAM on `weni-production-flows` / `weni-staging-flows` (Cloud).
- Enabling call-recordings retention (`PERIOD` stays an operator choice; production stays `0` until Cloud finishes the IRSA cutover).
- The pre-existing archive-client debug handler that logs signed headers (Principle V; recorded constitution gap).
- kubernetes-manifests-platform.

## Current State

Surveyed on `001-call-recordings-retention` at `721126a`:

- `NewS3Client` and `callRecordingsAWSConfig` both set `Credentials: credentials.NewStaticCredentials(...)` and `Endpoint` on the **session**.
- `NewConfig()` defaults keys to `missing_aws_access_key_id` / `missing_aws_secret_access_key` (Principle VI; must stay).
- Deployments use `serviceAccountName: flows` and `envFrom` `archiver-secret`.
- Recordings client is built only when `CallRecordingsRetentionPeriod > 0`.

## Requirements

### Functional Requirements

- **FR-001**: Both S3 clients MUST use the same credential decision.
- **FR-002**: Both keys present (and not placeholders) MUST use static credentials.
- **FR-003**: Both keys absent (empty or placeholders) MUST use the SDK default chain (`Credentials` unset on the session).
- **FR-004**: Exactly one key present MUST return an error before any S3 call.
- **FR-005**: Session config MUST NOT set `Endpoint`, `S3ForcePathStyle`, or `DisableSSL`. Those MUST be set only on the S3 service client.
- **FR-006**: Startup MUST log `s3_credentials` as `static_keys` or `default_chain` without the secret, access key, or `Authorization` header.
- **FR-007**: Placeholders in `NewConfig()` MUST remain `missing_aws_access_key_id` / `missing_aws_secret_access_key`.

### Edge Cases

- Env vars unset → placeholders → default chain (Cloud removing keys from the Secret).
- Env vars set to empty string → default chain.
- One placeholder and one real secret → refuse start (partial).
- `UploadToS3=false` → archive client is not built; recordings client still follows FR-001–FR-005 when period > 0.
- Period `0` → recordings client is not built.

## Success Criteria

- **SC-001**: With keys in `archiver-secret`, archive upload and (when enabled) recordings listing behave as today.
- **SC-002**: With both keys removed, the process starts and S3 calls are signed by the pod role, not by a static access key.
- **SC-003**: A partial key pair never reaches S3.
- **SC-004**: Restoring the Secret returns the process to static keys without a code revert.

## Assumptions

- The `flows` service account already has IRSA and, after Cloud's cutover, permission on the archive bucket and (when retention is enabled) the recordings bucket.
- Operators empty **both** keys together.
- `ARCHIVER_S3_ENDPOINT` remains `https://s3.amazonaws.com` in Weni environments.

## Rollout

- Release: `1.8.0` (minor: credential fallback; static keys still the production path until Cloud empties the Secret).
- Order: merge on top of `001-call-recordings-retention` → image in staging with the Secret **still populated** → notify Cloud → Cloud empties `archiver-secret` in `flows-staging` and confirms role-signed requests → production image → Cloud repeats in `flows`.
- Rollback: restore the keys in the Secret. The static path remains in this binary.
- This image does not require Cloud to touch the Secret before Engine says the staging tag is running.

## Constitution Alignment

| Principle | How this spec complies | Exception + justification |
|-----------|------------------------|---------------------------|
| I. Specification Traceability | Origin without product spec; SDD Lite by complexity | none |
| II. No Silent Divergence | Not applicable (no product spec) | none |
| III. Version Control and Review | PR to `main`, stacked on `001-call-recordings-retention` | none |
| IV. Commit Messages | Conventional commits | none |
| V. Contained Changes | Only S3 session/credential construction, tests, README, changelog. Deletion logic, debug header logger, and manifests untouched | none |
| VI. Security and Secrets | Placeholders unchanged; no secret committed; least privilege unchanged (Cloud IAM) | none |
| VII. Never Trust the Client | Partial key pair refused at client construction | none |
| VIII. Fail Gracefully and Predictably | Error returned before S3; `Fatal` stays at `main` | none |
| IX. Bounded Retry Over REST | Recordings `MaxRetries` unchanged | none |
| X. Verified Archive Before Deletion | Deletion path not changed | none |
| XI. Scalability and Peak Load | No new load | none |
| XII. Observability and Diagnosable Errors | Mode log without secrets. Recordings client still has no header logger | Archive client debug handler still logs signed headers (pre-existing, not expanded) |
| XIII. Versioned Contracts | No new public contract; `1.8.0` | none |
| XIV. Changelog Maintenance | `WENI-CHANGELOG.md` `1.8.0` | none |
| XV. Tests Exercise Flows | Credential decision tested at the real helpers used by both clients | Default-chain tests do not call live AWS (Principle XVIII) |
| XVI. Explicit Over Clever | Shared helper; placeholders named constants | none |
| XVII. Explicit, Scoped Authorization | No endpoint added | none |
| XVIII. Verification Integrity | No live S3 in the per-change suite | none |
| XIX. Proportional Design | One helper; defaults only in `NewConfig()` | none |
| XX. Code Clarity and Language | English | none |
| XXI. Backward-Compatible Data Evolution | No schema | none |

## Implementation Decisions

- Placeholders count as absent so unsetting the Secret (env missing) matches emptying the values.
- `Credentials: nil` (omitted) is the documented SDK signal for the default chain. An empty `NewStaticCredentials("", "")` is not that signal.
- Default-chain sessions use `session.NewSessionWithOptions` with `SharedConfigEnable` so the SDK reads `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`. Staging on 2026-12-17 with `v1.13.47` logged `s3_credentials=default_chain` then `NoCredentialProviders`.
- Endpoint stays off the session for the same reason as `weni-webchat-socket`: IRSA STS built from session config would hit S3 (`405 MethodNotAllowed`).
- Spec `001` recorded static keys as the recordings identity. This spec does not edit `001`; with keys present that identity is unchanged, with keys absent it becomes the `flows` role.

## Open Questions

None.
