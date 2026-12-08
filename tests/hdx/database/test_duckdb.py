"""DuckDB Arrow bulk load tests"""

import builtins
from datetime import UTC, datetime
from decimal import Decimal
from os.path import join

import pytest
from sqlalchemy import Double, Numeric, String, create_engine, select
from sqlalchemy.orm import Mapped, mapped_column

pytest.importorskip("duckdb_engine")
pytest.importorskip("pyarrow")

from hdx.database import Database
from hdx.database import database as database_module
from hdx.database.no_timezone import Base


class Item(Base):
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    name: Mapped[str | None] = mapped_column(String)
    amount: Mapped[Decimal | None] = mapped_column(Numeric(38, 15))
    ratio: Mapped[float | None] = mapped_column(Double)
    ts: Mapped[datetime | None]


def make_rows():
    return [
        {
            "id": 1,
            "name": 'it\'s, "quoted"\nnewline',
            "amount": Decimal("1.234567890123456"),
            "ratio": 0.5,
            "ts": datetime(2023, 10, 20, 22, 35, 55, tzinfo=UTC),
        },
        {"id": 2, "name": None, "amount": None, "ratio": None, "ts": None},
        {
            "id": 3,
            "name": "a,b",
            "amount": Decimal(-7),
            "ratio": 1e-9,
            "ts": datetime(2020, 1, 1, 0, 0, 1),
        },
    ] + [
        {
            "id": 10 + i,
            "name": f"n{i}",
            "amount": Decimal(i),
            "ratio": i / 3,
            "ts": None,
        }
        for i in range(7)
    ]


def load(path, **kwargs):
    engine = create_engine(f"duckdb:///{path}")
    with Database(engine=engine) as db:
        db.batch_populate(make_rows(), Item, **kwargs)
        return [
            tuple(r)
            for r in db.get_session()
            .execute(select(*Item.__table__.columns).order_by(Item.id))
            .all()
        ]


class TestDuckDB:
    def test_equivalence(self, tmp_path, monkeypatch):
        arrow = load(join(tmp_path, "a.duckdb"))
        assert len(arrow) == 10
        real_import = builtins.__import__

        def no_pyarrow(name, *args, **kwargs):
            if name == "pyarrow":
                raise ImportError
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", no_pyarrow)
        fallback = load(join(tmp_path, "b.duckdb"))
        monkeypatch.undo()
        assert arrow == fallback
        assert arrow[0][4] == datetime(2023, 10, 20, 22, 35, 55, tzinfo=UTC)

    def test_chunks_and_free_rows(self, tmp_path, monkeypatch):
        monkeypatch.setattr(database_module, "ARROW_CHUNK_SIZE", 3)
        engine = create_engine(f"duckdb:///{join(tmp_path, 'c.duckdb')}")
        with Database(engine=engine) as db:
            rows = make_rows()
            db.batch_populate(rows, Item, free_rows=True)
            assert rows == [None] * 10
            db.release_connections()
            session = db.get_session()
            assert len(session.execute(select(Item)).all()) == 10
            more = [{"id": 100, "name": "x", "amount": None, "ratio": None, "ts": None}]
            db.batch_populate(more, Item)
            assert len(session.execute(select(Item)).all()) == 11
