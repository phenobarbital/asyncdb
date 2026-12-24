from unittest.mock import AsyncMock

import pytest

from asyncdb import AsyncDB
from asyncdb.drivers.pg import pg
from asyncdb.drivers._pg_filters import model_where
from asyncdb.models import Column, Model


class Client(Model):
    client_id: int = Column(primary_key=True)
    name: str

    class Meta:
        name = "clients"
        schema = "auth"


@pytest.fixture
def driver() -> pg:
    connection = AsyncDB("pg", dsn="postgresql://localhost/test")
    connection._connection = AsyncMock()
    return connection


@pytest.mark.asyncio
async def test_filter_binds_url_values(driver: pg) -> None:
    driver._connection.fetch.return_value = []
    assert await Client.filter(_connection=driver, client_id="42", name="O'Brien") == []
    driver._connection.fetch.assert_awaited_once_with(
        "SELECT * FROM auth.clients WHERE client_id = $1 AND name = $2", 42, "O'Brien"
    )


@pytest.mark.asyncio
async def test_invalid_integer_never_reaches_connection(driver: pg) -> None:
    with pytest.raises(ValueError):
        await driver._filter_(Client, client_id="not an integer")
    driver._connection.fetch.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["_get_", "_fetch_"])
async def test_single_row_reads_bind_filters(driver: pg, method: str) -> None:
    model = Client if method == "_get_" else Client(client_id=7, name="Ana")
    await getattr(driver, method)(model, where={"name": {"$ilike": "%Ana%"}})
    sql, value = driver._connection.fetchrow.await_args.args
    assert sql.endswith("WHERE (name ILIKE $1)")
    assert value == "%Ana%"


def test_compound_filters() -> None:
    where = {
        "$or": [{"client_id": [None, "2"]}, {"name": {"$in": ["a", "b"]}}],
        "$not": {"client_id": {"$lte": "3"}},
    }
    sql, params = model_where(Client.columns(Client), where)
    assert sql == (
        "WHERE ((client_id IN ($1, $2) OR client_id IS NULL) OR " "(name IN ($3, $4))) AND (NOT ((client_id <= $5)))"
    )
    assert params == [None, 2, "a", "b", 3]


@pytest.mark.parametrize(
    "where", [{"$not": "text"}, {"missing": 1}, {"where": {}, "client_id": 2}, {"name": {"$unknown": 2}}]
)
def test_invalid_filter_structure(where: dict) -> None:
    with pytest.raises(ValueError):
        model_where(Client.columns(Client), where)
