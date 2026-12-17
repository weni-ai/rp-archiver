# Engineering Specification: Omit canned ACL on archive S3 uploads

**Repository**: rp-archiver — backend

**Feature Branch**: `004-s3-omit-acl`

**Created**: 2026-12-17

**Status**: Draft

**Cycle**: SDD Lite (spec → implement). No plan.md, tasks.md, or analyze. Justified: one repository, no schema, no new public route, no change to credentials, retention, or deletion. The change is whether `UploadToS3` sends `x-amz-acl`.

## Origin Without Product Spec

- Product Spec: none
- Problem: Production archive uploads fail for many orgs with `AccessControlListNotSupported: The bucket does not allow ACLs` (HTTP 400). `UploadToS3` sets `ACL: s3.BucketCannedACLPrivate` on both `PutObjectInput` (objects ≤ 5 GiB) and `s3manager.UploadInput` (larger). Buckets with Object Ownership **Bucket owner enforced** reject any canned ACL. `HeadBucket` still succeeds, so the pod looks healthy while every `PutObject` fails. The same failure mode is already handled in `mailroom` (`withoutACL`).
- Acceptance criteria:
  1. `UploadToS3` MUST NOT set `ACL` on `PutObjectInput` or `s3manager.UploadInput`. The PutObject/CreateMultipartUpload request MUST NOT include `x-amz-acl`.
  2. Other PutObject fields stay: bucket, key, body, `ContentType` `application/json`, `ContentEncoding` `gzip`, `ContentMD5`, `md5chksum` metadata. Multipart still uses 1 GiB parts.
  3. Objects remain private through bucket Object Ownership / bucket policy, not through a canned ACL header.
  4. Credentials, retention, HeadBucket, GetObject, and record deletion are unchanged.

## Scope in This Repository

**This repository implements**:

- Remove the `ACL` field from both upload paths in `archives.UploadToS3`.
- A test that `UploadToS3` issues `PutObject` with `ACL == nil`.
- `WENI-CHANGELOG.md` (`1.7.3`).

**Out of scope here**:

- Amending the constitution line that objects MUST be written with a private ACL (recorded gap: privacy is bucket ownership, not `x-amz-acl`).
- Changing the archive-client debug header logger.
- Call-recordings client (no PutObject).
- kubernetes-manifests-platform.

## Current State

Surveyed on `main` at `867afb7` (after `#35`):

- `archives/s3.go` `UploadToS3` lines set `ACL: aws.String(s3.BucketCannedACLPrivate)` on both the single-part and multipart inputs.
- Production log 2026-12-17T20:39:40Z: `error creating archive` / `AccessControlListNotSupported` for multiple orgs (first observed: Uniodonto, org_id=175).
- `mailroom/runtime/s3.go` already strips canned ACLs for the same bucket setting.

## Requirements

### Functional Requirements

- **FR-001**: Single-part upload (`archive.Size <= 5e9`) MUST call `PutObjectWithContext` with `ACL` unset.
- **FR-002**: Multipart upload (`archive.Size > 5e9`) MUST call `s3manager.Upload` with `ACL` unset on `UploadInput`.
- **FR-003**: Upload MUST still send content type, encoding, MD5, and metadata as today.
- **FR-004**: A PutObject error other than ACL MUST still be returned to the caller; this change does not swallow S3 errors.

### Edge Cases

- Empty archive file (size 0) still uses PutObject without ACL.
- Files just above 5e9 still use the uploader without ACL.
- Bucket that still allows ACLs: omitting `private` is equivalent; default object ownership is private.

## Success Criteria

- **SC-001**: `TestUploadToS3OmitsACL` observes `PutObjectInput.ACL == nil` and a successful return.
- **SC-002**: After deploy, archive cycles for previously failing orgs complete without `AccessControlListNotSupported`.

## Assumptions

- `weni-production-flows` (and staging) use Object Ownership Bucket owner enforced.
- No caller depends on a canned ACL being stored on archive objects.

## Rollout

- Release: `1.7.3` (patch: omit ACL on archive upload).
- Deploy the image over 1.7.2. No new environment variables. Secret / IRSA unchanged.
- Rollback: previous image restores the ACL header and the 400s return if the bucket still rejects ACLs.

## Constitution Alignment

| Principle | How this spec complies | Exception + justification |
|-----------|------------------------|---------------------------|
| I. Specification Traceability | Origin without product spec; SDD Lite by complexity | none |
| II. No Silent Divergence | Not applicable (no product spec) | none |
| III. Version Control and Review | PR to `main` | none |
| IV. Commit Messages | Conventional commits | none |
| V. Contained Changes | Only `UploadToS3`, its test, changelog | Constitution still says "private ACL"; not amended here (gap: privacy is bucket ownership) |
| VI. Security and Secrets | Objects stay private via bucket policy; no public-read | none |
| VII. Never Trust the Client | No client input | none |
| VIII. Fail Gracefully and Predictably | S3 errors still returned | none |
| IX. Bounded Retry Over REST | Unchanged | none |
| X. Verified Archive Before Deletion | Deletion path not changed | none |
| XI. Scalability and Peak Load | No new load | none |
| XII. Observability and Diagnosable Errors | Existing error wrap unchanged | Debug header logger pre-existing, not expanded |
| XIII. Versioned Contracts | No new public contract; `1.7.3` | none |
| XIV. Changelog Maintenance | `WENI-CHANGELOG.md` `1.7.3` | none |
| XV. Tests Exercise Flows | Real `UploadToS3` against a capturing `s3iface.S3API` | Multipart path not executed in the suite (would need CreateMultipartUpload); ACL omitted in source on both inputs |
| XVI. Explicit Over Clever | Field omitted, no wrapper type | none |
| XVII. Explicit, Scoped Authorization | No endpoint added | none |
| XVIII. Verification Integrity | No live S3 | none |
| XIX. Proportional Design | Two field deletions | none |
| XX. Code Clarity and Language | English | none |
| XXI. Backward-Compatible Data Evolution | No schema | none |

## Implementation Decisions

- Omit the field rather than wrapping the client (mailroom wraps because `gocommon/storage` sets ACL internally). Archiver owns the PutObject input.
- Do not send `ObjectCannedACLPrivate` either: Bucket owner enforced rejects every `x-amz-acl` value, including `private`.

## Open Questions

None.
