# Changelog

Notable changes to this project are recorded here.

## [Unreleased]

### Added

- Video chunking and local assembly with configurable chunk sizes, byte offsets, manifest validation, and per-chunk and whole-file SHA-256 checksums.
- Typed video chunk and completion message contracts, plus a producer workflow that uploads chunks and publishes keyed Kafka events.
- Video consumer validation and in-memory metadata tracking by video ID and chunk index, including duplicate handling; valid completion events trigger ordered chunk retrieval, size and SHA-256 verification, assembly, and upload to the `video-assembled` bucket. Cached metadata is cleared only after a successful upload.
- S3-compatible object storage with local SeaweedFS support, covered by chunk storage and video producer-consumer integration tests.
- Transient chunk upload and Kafka event publication failures retry up to three attempts with exponential jitter; exhausted retries log an error, raise `VideoSendError`, and stop processing without publishing `video.completed`.

## [v0.1.0] - 2026-11-13
### Added

- Local single-node Kafka broker configuration using Docker Compose and KRaft.
- Python topic initialization script for the `messages` topic.
- Python producer and consumer classes for sending and receiving UTF-8 text messages.
- Unit tests for producer delivery failures and integration tests for message round trips.
