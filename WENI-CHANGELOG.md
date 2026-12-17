1.7.3
----------
 * fix: omit canned ACL on archive S3 uploads (BucketOwnerEnforced rejects x-amz-acl)

1.7.2
----------
 * feat: S3 default credential chain (IRSA) when ARCHIVER_AWS_* keys are absent
 * chore: bump aws-sdk-go to v1.38.8 so the default chain can assume the pod IRSA role

1.7.1
----------
 * Changed: Upgrade Go toolchain from 1.23 to 1.27 (go.mod, CI golang:1.27.5-trixie, Dockerfile golang:1.27-alpine3.25)

1.7.0
----------
 * feat: call recordings retention step
 * feat: ARCHIVER_CALL_RECORDINGS_* configuration
 * feat: archiver_call_recordings_* metrics

1.6.0
----------
 * feat: archiving by org priorization
 * feat: creating archives in parallel by org option

1.5.0
----------
 * Archiver metrics

1.4.0
----------
 * Config for broadcast delete batch size
 * Config for db max connections

1.3.1
----------
 * Incrementing logs on deleting broadcasts with periodic infos
 * Allow delete active already archived runs

1.3.0
----------
 * Configuration to archive inactive orgs
 * Force expire and then archive runs that is out from retention period

1.2.4-archiver-7.1.1
----------
 * Update go version to 1.23
 * Update Dockerfile to go 1.23, alpine 3.20 and multistage build
 * Concurrent archive processing

1.2.3-archiver-7.1.1
----------
 * Configuration for rollup timeouts
 * fix to prevent stuck caused by broken pipe on db connection

1.2.2-archiver-7.1.1
----------
 * No longer consider retention time on delete operation

1.2.1-archiver-7.1.1
----------
 * Merge tag v7.1.1 from nyaruka into 1.2.0-archiver-7.1.0

1.2.0-archiver-7.1.0
----------
 * Merge tag v7.1.0 from nyaruka into 1.0.0-archiver-7.0.0

1.0.0-archiver-7.0.0
----------
 * Consider retention time on delete operation
