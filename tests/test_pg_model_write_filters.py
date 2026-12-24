from unittest.mock import AsyncMock

import pytest

from asyncdb import AsyncDB
from asyncdb.drivers.pg import pg
from asyncdb.exceptions import DriverError
from asyncdb.models import Column, Model


class Item(Model):
    item_id: int = Column(primary_key=True)
    label: str

    class Meta:
        name = "items"
        schema = "inventory"


class NoPrimaryKey(Model):
    label: str


@pytest.fixture
def driver() -> pg:
    conn = AsyncDB("pg", dsn="postgresql://localhost/test")
    conn._connection = AsyncMock()
    return conn


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["remove", "deleting", "updating"])
@pytest.mark.parametrize("filters", [{}, {"unknown": 1}, {"$or": []}, {"item_id": {"$nin": []}}])
async def test_bulk_write_requires_filter(driver: pg, method: str, filters: dict) -> None:
    kwargs = {"where": filters} if method == "remove" else {"_filter": filters}
    if method == "updating":
        kwargs["label"] = "new"
    with pytest.raises(DriverError):
        await getattr(Item, method)(_connection=driver, **kwargs)
    assert not driver._connection.mock_calls


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["_delete_", "_update_"])
async def test_instance_write_requires_key(driver: pg, method: str) -> None:
    with pytest.raises(DriverError, match="WHERE"):
        await getattr(driver, method)(NoPrimaryKey(label="old"))
    assert not driver._connection.mock_calls


@pytest.mark.asyncio
async def test_zero_primary_key(driver: pg) -> None:
    item = Item(item_id=0, label="old")
    await driver._delete_(item)
    driver._connection.execute.assert_awaited_once_with("DELETE FROM inventory.items WHERE (item_id = $1);", 0)
    driver._connection.fetchrow.return_value = {"item_id": 0, "label": "old"}
    assert await driver._update_(item) is item
    driver._connection.fetchrow.assert_awaited_once_with(
        "UPDATE inventory.items SET item_id = $1, label = $2 WHERE (item_id = $3) RETURNING *", 0, "old", 0, timeout=2
    )


@pytest.mark.asyncio
async def test_filtered_bulk_writes(driver: pg) -> None:
    await Item.remove(_connection=driver, item_id="3")
    driver._connection.execute.assert_awaited_with("DELETE FROM inventory.items WHERE item_id = $1", 3)
    await Item.deleting({"label": "old"}, _connection=driver)
    driver._connection.execute.assert_awaited_with("DELETE FROM inventory.items WHERE label = $1", "old")
    driver._connection.fetch.return_value = [{"item_id": 3, "label": "new"}]
    rows = await Item.updating({"item_id": "3"}, _connection=driver, label="new")
    assert [row.item_id for row in rows] == [3]
    driver._connection.fetch.assert_awaited_once_with(
        "UPDATE inventory.items SET label = $1 WHERE item_id = $2 RETURNING *", "new", 3, timeout=2
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["remove", "deleting", "updating"])
async def test_bulk_write_without_filter(driver: pg, method: str) -> None:
    kwargs = {"label": "new"} if method == "updating" else {}
    with pytest.raises(DriverError, match="WHERE"):
        await getattr(Item, method)(_connection=driver, **kwargs)
    assert not driver._connection.mock_calls
