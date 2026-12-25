from uuid import uuid4

from multimodal_stream.database.sample_table_repository import (
    PostgresSampleTableRepository,
    SampleTableRecord,
)


def main() -> None:
    record_id = f"sample-check-{uuid4().hex[:8]}"
    repository = PostgresSampleTableRepository()

    try:
        created_record = repository.create(record_id, "initial value")
        if created_record != SampleTableRecord(record_id, "initial value"):
            raise AssertionError(f"Unexpected created record: {created_record!r}")
        print(f"Created record: {created_record}")

        fetched_record = repository.get(record_id)
        if fetched_record != created_record:
            raise AssertionError(f"Could not read the created record: {fetched_record!r}")
        print(f"Read record: {fetched_record}")

        if not repository.update(record_id, "updated value"):
            raise AssertionError(f"Could not update record {record_id!r}.")
        updated_record = SampleTableRecord(record_id, "updated value")
        if repository.get(record_id) != updated_record:
            raise AssertionError(f"Updated record did not persist: {record_id!r}")
        print(f"Updated record: {updated_record}")

        if updated_record not in repository.list_all():
            raise AssertionError(f"Updated record missing from list: {record_id!r}")
        print("Listed records successfully.")

        if not repository.delete(record_id):
            raise AssertionError(f"Could not delete record {record_id!r}.")
        if repository.get(record_id) is not None:
            raise AssertionError(f"Record still exists after deletion: {record_id!r}")
        print(f"Deleted record: {record_id}")
        print("PostgreSQL repository CRUD check passed.")
    finally:
        try:
            repository.delete(record_id)
        finally:
            repository.close()


if __name__ == "__main__":
    main()
