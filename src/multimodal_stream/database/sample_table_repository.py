import os
from dataclasses import dataclass
from typing import Protocol

from sqlalchemy import Text, create_engine, select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    pass


class SampleTableModel(Base):
    __tablename__ = "sample_table"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    value: Mapped[str] = mapped_column(Text, nullable=False)


@dataclass(frozen=True)
class SampleTableRecord:
    id: str
    value: str


class SampleTableRepository(Protocol):
    def create(self, record_id: str, value: str) -> SampleTableRecord:
        ...

    def get(self, record_id: str) -> SampleTableRecord | None:
        ...

    def list_all(self) -> list[SampleTableRecord]:
        ...

    def update(self, record_id: str, value: str) -> bool:
        ...

    def delete(self, record_id: str) -> bool:
        ...


class PostgresSampleTableRepository:
    def __init__(
        self,
        database_url: str | None = None,
        *,
        engine: Engine | None = None,
    ) -> None:
        if database_url is not None and engine is not None:
            raise ValueError("Provide either database_url or engine, not both.")

        self._owns_engine = engine is None
        if engine is None:
            database_url = database_url or os.getenv("DATABASE_URL")
            if database_url is None:
                raise RuntimeError(
                    "Set DATABASE_URL or provide a SQLAlchemy engine."
                )
            engine = create_engine(database_url)

        self._engine = engine

    def create(self, record_id: str, value: str) -> SampleTableRecord:
        with Session(self._engine) as session, session.begin():
            record = SampleTableModel(id=record_id, value=value)
            session.add(record)
            session.flush()
            return self._to_record(record)

    def get(self, record_id: str) -> SampleTableRecord | None:
        with Session(self._engine) as session:
            record = session.get(SampleTableModel, record_id)
            return self._to_record(record) if record is not None else None

    def list_all(self) -> list[SampleTableRecord]:
        with Session(self._engine) as session:
            records = session.scalars(
                select(SampleTableModel).order_by(SampleTableModel.id)
            ).all()
            return [self._to_record(record) for record in records]

    def update(self, record_id: str, value: str) -> bool:
        with Session(self._engine) as session, session.begin():
            record = session.get(SampleTableModel, record_id)
            if record is None:
                return False

            record.value = value
            return True

    def delete(self, record_id: str) -> bool:
        with Session(self._engine) as session, session.begin():
            record = session.get(SampleTableModel, record_id)
            if record is None:
                return False

            session.delete(record)
            return True

    def close(self) -> None:
        if self._owns_engine:
            self._engine.dispose()

    @staticmethod
    def _to_record(record: SampleTableModel) -> SampleTableRecord:
        return SampleTableRecord(id=record.id, value=record.value)
