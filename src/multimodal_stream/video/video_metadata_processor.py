from enum import Enum
from typing import TypedDict, cast

from multimodal_stream.video.message_types import (
    VideoChunkMessage,
    VideoCompletedMessage,
)


class ChunkErrorCode(str, Enum):
    MISSING_REQUIRED_FIELDS = "missing_required_fields"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    INVALID_EVENT_TYPE = "invalid_event_type"
    INVALID_EVENT_ID = "invalid_event_id"
    INVALID_VIDEO_ID = "invalid_video_id"
    INVALID_CREATED_AT = "invalid_created_at"
    INVALID_CHUNK_INDEX = "invalid_chunk_index"
    INVALID_CHUNK_COUNT = "invalid_chunk_count"
    CHUNK_INDEX_OUT_OF_RANGE = "chunk_index_out_of_range"
    INVALID_BUCKET = "invalid_bucket"
    INVALID_OBJECT_KEY = "invalid_object_key"
    INVALID_OFFSET_BYTES = "invalid_offset_bytes"
    INVALID_SIZE_BYTES = "invalid_size_bytes"
    INVALID_SHA256 = "invalid_sha256"
    INCONSISTENT_CHUNK_COUNT = "inconsistent_chunk_count"
    CONFLICTING_DUPLICATE = "conflicting_duplicate"


class VideoCompletedErrorCode(str, Enum):
    MISSING_REQUIRED_FIELDS = "missing_required_fields"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    INVALID_EVENT_TYPE = "invalid_event_type"
    INVALID_EVENT_ID = "invalid_event_id"
    INVALID_VIDEO_ID = "invalid_video_id"
    INVALID_CREATED_AT = "invalid_created_at"
    INVALID_FILE_NAME = "invalid_file_name"
    INVALID_CONTENT_TYPE = "invalid_content_type"
    INVALID_TOTAL_SIZE_BYTES = "invalid_total_size_bytes"
    INVALID_CHUNK_COUNT = "invalid_chunk_count"
    INVALID_SHA256 = "invalid_sha256"
    INCONSISTENT_VIDEO_SIZE = "inconsistent_video_size"
    UNEXPECTED_CHUNK_METADATA = "unexpected_chunk_metadata"
    MISSING_CHUNK_METADATA = "missing_chunk_metadata"
    INCONSISTENT_CHUNK_COUNT = "inconsistent_chunk_count"
    MISSING_CHUNK_INDEX = "missing_chunk_index"
    INVALID_CHUNK_OFFSET = "invalid_chunk_offset"
    INCONSISTENT_TOTAL_SIZE = "inconsistent_total_size"


class VideoChunkCollection(TypedDict):
    chunk_count: int
    chunks: dict[int, dict[str, object]]


class VideoMetadataProcessor:
    def is_video_chunk_metadata_valid(
        self,
        payload: dict[str, object],
        video_chunks: dict[str, VideoChunkCollection],
    ) -> ChunkErrorCode | None:
        if VideoChunkMessage.__required_keys__.difference(payload):
            return ChunkErrorCode.MISSING_REQUIRED_FIELDS

        schema_version = payload["schema_version"]
        if (
            not isinstance(schema_version, int)
            or isinstance(schema_version, bool)
            or schema_version != 1
        ):
            return ChunkErrorCode.UNSUPPORTED_SCHEMA_VERSION

        if payload["event_type"] != "video.chunk":
            return ChunkErrorCode.INVALID_EVENT_TYPE

        for field, error_code in (
            ("event_id", ChunkErrorCode.INVALID_EVENT_ID),
            ("video_id", ChunkErrorCode.INVALID_VIDEO_ID),
            ("created_at", ChunkErrorCode.INVALID_CREATED_AT),
            ("bucket", ChunkErrorCode.INVALID_BUCKET),
            ("object_key", ChunkErrorCode.INVALID_OBJECT_KEY),
        ):
            value = payload[field]
            if not isinstance(value, str) or not value:
                return error_code

        chunk_index = payload["chunk_index"]
        if (
            not isinstance(chunk_index, int)
            or isinstance(chunk_index, bool)
            or chunk_index < 0
        ):
            return ChunkErrorCode.INVALID_CHUNK_INDEX

        chunk_count = payload["chunk_count"]
        if (
            not isinstance(chunk_count, int)
            or isinstance(chunk_count, bool)
            or chunk_count <= 0
        ):
            return ChunkErrorCode.INVALID_CHUNK_COUNT

        if chunk_index >= chunk_count:
            return ChunkErrorCode.CHUNK_INDEX_OUT_OF_RANGE

        offset_bytes = payload["offset_bytes"]
        if (
            not isinstance(offset_bytes, int)
            or isinstance(offset_bytes, bool)
            or offset_bytes < 0
        ):
            return ChunkErrorCode.INVALID_OFFSET_BYTES

        size_bytes = payload["size_bytes"]
        if (
            not isinstance(size_bytes, int)
            or isinstance(size_bytes, bool)
            or size_bytes <= 0
        ):
            return ChunkErrorCode.INVALID_SIZE_BYTES

        sha256 = payload["sha256"]
        if not isinstance(sha256, str) or len(sha256) != 64 or any(
            character not in "0123456789abcdefABCDEF" for character in sha256
        ):
            return ChunkErrorCode.INVALID_SHA256

        video_id = payload["video_id"]
        video_metadata = video_chunks.get(video_id)
        if video_metadata is None:
            return None

        if video_metadata["chunk_count"] != chunk_count:
            return ChunkErrorCode.INCONSISTENT_CHUNK_COUNT

        existing_chunk = video_metadata["chunks"].get(chunk_index)
        if existing_chunk is not None and existing_chunk != payload:
            return ChunkErrorCode.CONFLICTING_DUPLICATE

        return None

    def is_video_completed_metadata_valid(
        self,
        payload: dict[str, object],
        video_chunks: dict[str, VideoChunkCollection],
    ) -> tuple[VideoCompletedErrorCode, dict[str, object]] | None:
        missing_fields = VideoCompletedMessage.__required_keys__.difference(payload)
        if missing_fields:
            return (
                VideoCompletedErrorCode.MISSING_REQUIRED_FIELDS,
                {"missing_fields": sorted(missing_fields)},
            )

        schema_version = payload["schema_version"]
        if (
            not isinstance(schema_version, int)
            or isinstance(schema_version, bool)
            or schema_version != 1
        ):
            return VideoCompletedErrorCode.UNSUPPORTED_SCHEMA_VERSION, {}

        if payload["event_type"] != "video.completed":
            return VideoCompletedErrorCode.INVALID_EVENT_TYPE, {}

        for field, error_code in (
            ("event_id", VideoCompletedErrorCode.INVALID_EVENT_ID),
            ("video_id", VideoCompletedErrorCode.INVALID_VIDEO_ID),
            ("created_at", VideoCompletedErrorCode.INVALID_CREATED_AT),
            ("file_name", VideoCompletedErrorCode.INVALID_FILE_NAME),
            ("content_type", VideoCompletedErrorCode.INVALID_CONTENT_TYPE),
        ):
            value = payload[field]
            if not isinstance(value, str) or not value:
                return error_code, {}

        total_size_bytes = payload["total_size_bytes"]
        if (
            not isinstance(total_size_bytes, int)
            or isinstance(total_size_bytes, bool)
            or total_size_bytes < 0
        ):
            return VideoCompletedErrorCode.INVALID_TOTAL_SIZE_BYTES, {}

        chunk_count = payload["chunk_count"]
        if (
            not isinstance(chunk_count, int)
            or isinstance(chunk_count, bool)
            or chunk_count < 0
        ):
            return VideoCompletedErrorCode.INVALID_CHUNK_COUNT, {}

        if (chunk_count == 0) != (total_size_bytes == 0):
            return VideoCompletedErrorCode.INCONSISTENT_VIDEO_SIZE, {}

        sha256 = payload["sha256"]
        if not isinstance(sha256, str) or len(sha256) != 64 or any(
            character not in "0123456789abcdefABCDEF" for character in sha256
        ):
            return VideoCompletedErrorCode.INVALID_SHA256, {}

        completed_message = cast(VideoCompletedMessage, payload)
        video_id = completed_message["video_id"]
        video_metadata = video_chunks.get(video_id)

        if chunk_count == 0:
            if video_metadata is not None:
                return VideoCompletedErrorCode.UNEXPECTED_CHUNK_METADATA, {}
            return None

        if video_metadata is None:
            return VideoCompletedErrorCode.MISSING_CHUNK_METADATA, {}

        if video_metadata["chunk_count"] != chunk_count:
            return (
                VideoCompletedErrorCode.INCONSISTENT_CHUNK_COUNT,
                {"stored_chunk_count": video_metadata["chunk_count"]},
            )

        missing_chunk_indexes = sorted(
            set(range(chunk_count)).difference(video_metadata["chunks"])
        )
        if missing_chunk_indexes:
            return (
                VideoCompletedErrorCode.MISSING_CHUNK_INDEX,
                {"missing_chunk_indexes": missing_chunk_indexes},
            )

        assembled_size_bytes = 0
        for chunk_index in range(chunk_count):
            chunk = cast(
                VideoChunkMessage,
                video_metadata["chunks"][chunk_index],
            )
            if chunk["offset_bytes"] != assembled_size_bytes:
                return (
                    VideoCompletedErrorCode.INVALID_CHUNK_OFFSET,
                    {
                        "chunk_index": chunk_index,
                        "expected_offset_bytes": assembled_size_bytes,
                        "actual_offset_bytes": chunk["offset_bytes"],
                    },
                )
            assembled_size_bytes += chunk["size_bytes"]

        if assembled_size_bytes != total_size_bytes:
            return (
                VideoCompletedErrorCode.INCONSISTENT_TOTAL_SIZE,
                {
                    "expected_total_size_bytes": total_size_bytes,
                    "actual_total_size_bytes": assembled_size_bytes,
                },
            )

        return None
