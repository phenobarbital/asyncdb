"""Credential-free regression tests for BigQuery async execution and Arrow I/O."""

import asyncio
import datetime
import threading
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as parquet
import pytest
from google.cloud import bigquery as bq
from google.cloud.exceptions import Conflict, NotFound

from asyncdb.drivers.bigquery import bigquery
from asyncdb.exceptions import DriverError

pytestmark = pytest.mark.asyncio


@pytest.fixture
def driver(monkeypatch: pytest.MonkeyPatch) -> bigquery:
    """Use a real driver with a mocked SDK client and no credential discovery."""
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    db = bigquery()
    db._connection = MagicMock(project="adc-project")
    db._connected = True
    return db


@pytest.fixture
def off_loop() -> Callable[..., Callable[..., Any]]:
    """Assert every simulated blocking SDK operation runs in a worker thread."""
    event_loop_thread = threading.get_ident()

    def wrap(value: Any = None, error: Exception | None = None) -> Callable[..., Any]:
        def call(*args: Any, **kwargs: Any) -> Any:
            assert threading.get_ident() != event_loop_thread
            if error is not None:
                raise error
            return value

        return call

    return wrap


@pytest.mark.parametrize("params", [None, {}, {"project_id": "explicit-project"}])
async def test_adc_connection(params: dict | None, monkeypatch: pytest.MonkeyPatch, off_loop: Callable) -> None:
    """ADC needs neither a key file nor an environment credential path."""
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    client = MagicMock(project="adc-project")
    factory = MagicMock(side_effect=off_loop(client))
    monkeypatch.setattr(bq, "Client", factory)
    db = bigquery(params=params)
    assert await db.connection() is db
    assert db.is_connected()
    assert db._project_id == ((params or {}).get("project_id") or "adc-project")
    factory.assert_called_once_with(project=(params or {}).get("project_id"))
    assert db.credentials is None
    await db.close()
    assert not db.is_connected()


async def test_service_account_connection(monkeypatch: pytest.MonkeyPatch, off_loop: Callable) -> None:
    """Explicit key files still resolve their project and load off-loop."""
    credentials = MagicMock(project_id="key-project")
    loader = MagicMock(side_effect=off_loop(credentials))
    monkeypatch.setattr(
        "asyncdb.drivers.bigquery.service_account.Credentials.from_service_account_file",
        loader,
    )
    factory = MagicMock(side_effect=off_loop(MagicMock(project="key-project")))
    monkeypatch.setattr(bq, "Client", factory)
    db = bigquery(params={"credentials": "/tmp/test-bigquery-key.json"})
    await db.connection()
    factory.assert_called_once_with(credentials=credentials, project="key-project")
    assert db.is_connected()


@pytest.mark.parametrize("method", ["execute", "execute_many", "query"])
async def test_query_execution(driver: bigquery, off_loop: Callable, method: str) -> None:
    """Submission and completion run off-loop and preserve query configuration."""
    rows = [{"value": 1}]
    job = MagicMock()
    job.result.side_effect = off_loop(rows)
    driver._connection.query.side_effect = off_loop(job)
    config = bq.QueryJobConfig(maximum_bytes_billed=1000)
    result, error = await getattr(driver, method)("SELECT 1", job_config=config, location="EU")
    assert result is rows
    assert error is None
    driver._connection.query.assert_called_once_with("SELECT 1", job_config=config, location="EU")
    job.result.assert_called_once_with()


@pytest.mark.parametrize("factory", ["pandas", "tuple", "json"])
async def test_query_formats(driver: bigquery, off_loop: Callable, factory: str) -> None:
    """Materialization, including row pagination, stays off-loop."""
    job = MagicMock()
    frame = pd.DataFrame({"value": [1]})
    job.to_dataframe.side_effect = off_loop(frame)

    def rows() -> Any:
        off_loop()()
        yield {"value": 1}

    job.result.side_effect = off_loop(rows())
    driver._connection.query.side_effect = off_loop(job)
    result, error = await driver.query("SELECT 1", factory=factory)
    assert error is None
    if factory == "pandas":
        assert result is frame
    elif factory == "tuple":
        assert result == [(1,)]
    else:
        assert '"value"' in result


@pytest.mark.parametrize("use_pandas", [False, True])
async def test_fetch_dataframe(
    driver: bigquery,
    off_loop: Callable,
    monkeypatch: pytest.MonkeyPatch,
    use_pandas: bool,
) -> None:
    """Both dataframe read paths run off-loop, including ADC project fallback."""
    frame = pd.DataFrame({"value": [1]})
    job = MagicMock()
    job.to_dataframe.side_effect = off_loop(frame)
    driver._connection.query.side_effect = off_loop(job)
    read = MagicMock(side_effect=off_loop(frame))
    monkeypatch.setattr("asyncdb.drivers.bigquery.pandas_gbq.read_gbq", read)
    result, error = await driver.fetch("SELECT 1", use_pandas=use_pandas)
    assert result is frame
    assert error is None
    if use_pandas:
        assert read.call_args.kwargs["project_id"] == "adc-project"
        assert read.call_args.kwargs["credentials"] is None


@pytest.mark.parametrize("method", ["execute", "execute_many", "query", "fetch", "fetch_arrow"])
@pytest.mark.parametrize("stage", ["submission", "completion"])
async def test_cancellation_propagates(driver: bigquery, method: str, stage: str) -> None:
    """A blocked SDK request must not freeze the loop or swallow task cancellation."""
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    finished = asyncio.Event()
    release = threading.Event()

    def blocked_query(*args: Any, **kwargs: Any) -> Any:
        loop.call_soon_threadsafe(started.set)
        try:
            assert release.wait(5), "Event loop blocked during SDK submission"
            return MagicMock()
        finally:
            loop.call_soon_threadsafe(finished.set)

    if stage == "submission":
        driver._connection.query.side_effect = blocked_query
    else:
        job = MagicMock()
        driver._connection.query.return_value = job
        completion = {"fetch": "to_dataframe", "fetch_arrow": "to_arrow"}.get(method, "result")
        getattr(job, completion).side_effect = blocked_query
    task = asyncio.create_task(getattr(driver, method)("SELECT 1"))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=2)


@pytest.mark.parametrize("method", ["execute", "execute_many", "query", "fetch", "fetch_arrow"])
async def test_query_failure_contract(driver: bigquery, off_loop: Callable, method: str) -> None:
    """SDK failures keep the existing result/error contract."""
    driver._connection.query.side_effect = off_loop(error=RuntimeError("query failed"))
    result, error = await getattr(driver, method)("SELECT 1")
    assert result is None
    assert "query failed" in str(error)


async def test_pagination_failure(driver: bigquery, off_loop: Callable) -> None:
    """A later page failure must not return a partially consumed iterator as data."""

    def rows() -> Any:
        yield {"id": 1}
        raise RuntimeError("page failed")

    job = MagicMock()
    job.result.side_effect = off_loop(rows())
    driver._connection.query.side_effect = off_loop(job)
    result, error = await driver.query("SELECT 1", factory="json")
    assert result is None
    assert "page failed" in error


@pytest.mark.parametrize("rows, expected", [([{"value": 1}, {"value": 2}], {"value": 1}), ([], None)])
async def test_fetch_one(driver: bigquery, off_loop: Callable, rows: list, expected: dict | None) -> None:
    """fetch_one unpacks execute's pair and consumes only the first row off-loop."""

    def paged_rows() -> Any:
        off_loop()()
        yield from rows

    driver.execute = AsyncMock(return_value=(paged_rows(), None))
    assert await driver.fetch_one("SELECT 1", location="EU") == expected
    driver.execute.assert_awaited_once_with("SELECT 1", location="EU")


async def test_fetch_one_failure(driver: bigquery) -> None:
    """Execution errors are raised instead of trying to iterate the error pair."""
    error = RuntimeError("query failed")
    driver.execute = AsyncMock(return_value=(None, error))
    with pytest.raises(DriverError, match="query failed") as caught:
        await driver.fetch_one("SELECT 1")
    assert caught.value.__cause__ is error


@pytest.mark.parametrize("method", ["create_dataset", "drop_dataset"])
async def test_dataset_lazy_connection(
    driver: bigquery, monkeypatch: pytest.MonkeyPatch, off_loop: Callable, method: str
) -> None:
    """Provisioning supports ADC, lazy connect, location and expiration."""
    client = driver._connection
    client.create_dataset.side_effect = off_loop()
    client.delete_dataset.side_effect = off_loop()
    monkeypatch.setattr(bq, "Client", MagicMock(side_effect=off_loop(client)))
    driver._connection = None
    if method == "create_dataset":
        await driver.create_dataset("dataset", location="EU", default_table_expiration_ms=86400000)
        dataset = client.create_dataset.call_args.args[0]
        assert dataset.project == "adc-project"
        assert dataset.location == "EU"
        assert dataset.default_table_expiration_ms == 86400000
    else:
        assert await driver.drop_dataset("dataset")
        client.delete_dataset.assert_called_once_with(
            bq.DatasetReference("adc-project", "dataset"),
            delete_contents=True,
            not_found_ok=True,
        )


async def test_create_table_options(driver: bigquery, off_loop: Callable) -> None:
    """Table properties are sent to the SDK and creation runs off-loop."""

    def create_table(table: bq.Table) -> bq.Table:
        off_loop()()
        return table

    driver._connection.create_table.side_effect = create_table
    expires = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
    partitioning = bq.TimePartitioning(field="created_at")
    schema = [bq.SchemaField("id", "STRING"), bq.SchemaField("created_at", "TIMESTAMP")]
    await driver.create_table("dataset", "table", schema, ["id"], partitioning, expires)
    table = driver._connection.create_table.call_args.args[0]
    assert table.project == "adc-project"
    assert table.schema == schema
    assert table.clustering_fields == ["id"]
    assert table.time_partitioning == partitioning
    assert table.expires == expires


@pytest.mark.parametrize("resource", ["dataset", "table"])
async def test_create_conflict(driver: bigquery, off_loop: Callable, resource: str) -> None:
    """Existing resource handling remains idempotent."""
    getattr(driver._connection, f"create_{resource}").side_effect = off_loop(error=Conflict("exists"))
    if resource == "dataset":
        result = await driver.create_dataset("dataset")
    else:
        result = await driver.create_table("dataset", "table", [])
    assert result.dataset_id == "dataset"


async def test_truncate(driver: bigquery, off_loop: Callable) -> None:
    """Truncation resolves the ADC project and waits for completion off-loop."""
    driver._connection.get_table.side_effect = off_loop()
    job = MagicMock()
    job.result.side_effect = off_loop()
    driver._connection.query.side_effect = off_loop(job)
    assert await driver.truncate_table("table", "dataset")
    call = driver._connection.query.call_args
    assert "`adc-project.dataset.table`" in call.args[0]
    assert call.kwargs["job_config"].write_disposition == "WRITE_TRUNCATE"
    job.result.assert_called_once_with()


async def test_truncate_missing_table(driver: bigquery, off_loop: Callable) -> None:
    """A missing table is reported before submitting a truncation query."""
    driver._connection.get_table.side_effect = off_loop(error=NotFound("missing"))
    with pytest.raises(DriverError, match="does not exist"):
        await driver.truncate_table("table", "dataset")
    driver._connection.query.assert_not_called()


@pytest.mark.parametrize("storage", [True, False])
async def test_fetch_arrow(driver: bigquery, off_loop: Callable, storage: bool) -> None:
    """Arrow hydration runs off-loop and keeps storage options out of query kwargs."""
    table = pa.table({"id": [1, 2]})
    job = MagicMock()
    job.to_arrow.side_effect = off_loop(table)
    driver._connection.query.side_effect = off_loop(job)
    config = bq.QueryJobConfig(maximum_bytes_billed=1000)
    result, error = await driver.fetch_arrow("SELECT 1", create_bqstorage_client=storage, job_config=config)
    assert result is table
    assert error is None
    job.to_arrow.assert_called_once_with(bqstorage_client=None, create_bqstorage_client=storage)
    driver._connection.query.assert_called_once_with("SELECT 1", job_config=config)


@pytest.mark.parametrize("kind", ["dataframe", "json", "arrow"])
@pytest.mark.parametrize(
    "mode, disposition",
    [
        ("append", "WRITE_APPEND"),
        ("replace", "WRITE_TRUNCATE"),
        ("fail", "WRITE_EMPTY"),
    ],
)
async def test_write_load_jobs(driver: bigquery, off_loop: Callable, kind: str, mode: str, disposition: str) -> None:
    """All bulk formats honor schema and disposition, and await load completion."""
    job = MagicMock(errors=None)
    job.result.side_effect = off_loop()
    rows = [{"id": 1}, {"id": 2}]
    schema = [bq.SchemaField("id", "INTEGER")]
    if kind == "dataframe":
        data = pd.DataFrame(rows)
        loader = driver._connection.load_table_from_dataframe
        loader.side_effect = off_loop(job)
    elif kind == "json":
        data = rows
        loader = driver._connection.load_table_from_json
        loader.side_effect = off_loop(job)
    else:
        data = pa.Table.from_pylist(rows)
        loader = driver._connection.load_table_from_file

        def upload(buffer: Any, *args: Any, **kwargs: Any) -> Any:
            off_loop()()
            assert buffer.tell() == 0
            assert parquet.read_table(buffer).equals(data)
            return job

        loader.side_effect = upload
    result = await driver.write(data, "table", "dataset", use_schema=schema, if_exists=mode, location="EU")
    assert result is job
    call = loader.call_args
    config = call.kwargs["job_config"]
    assert config.schema == schema
    assert config.write_disposition == disposition
    assert call.kwargs["location"] == "EU"
    target = call.args[1]
    assert (target.project if isinstance(target, bq.Table) else target.split(".")[0]) == "adc-project"
    job.result.assert_called_once_with()
    if kind == "arrow":
        assert config.source_format == bq.SourceFormat.PARQUET
        assert call.args[0].closed


@pytest.mark.parametrize("kind", ["dataframe", "json", "arrow"])
async def test_write_job_failure(driver: bigquery, off_loop: Callable, kind: str) -> None:
    """A successful submission must not hide a failed load job."""
    job = MagicMock()
    job.result.side_effect = off_loop(error=RuntimeError("load failed"))
    for name in ("dataframe", "json", "file"):
        getattr(driver._connection, f"load_table_from_{name}").side_effect = off_loop(job)
    rows = [{"id": 1}]
    data = {
        "dataframe": pd.DataFrame(rows),
        "json": rows,
        "arrow": pa.Table.from_pylist(rows),
    }[kind]
    with pytest.raises(DriverError, match="load failed"):
        await driver.write(data, "table", "dataset")


async def test_json_autodetect(driver: bigquery, off_loop: Callable) -> None:
    """JSON loads infer a schema when callers do not supply one."""
    job = MagicMock(errors=None)
    job.result.side_effect = off_loop()
    driver._connection.load_table_from_json.side_effect = off_loop(job)
    await driver.write([{"id": 1}], "table", "dataset")
    config = driver._connection.load_table_from_json.call_args.kwargs["job_config"]
    assert config.autodetect is True


@pytest.mark.parametrize("target", [None, "adc-project.dataset.table"])
async def test_load_uri(driver: bigquery, off_loop: Callable, target: str | None) -> None:
    """URI loads wait off-loop and accept either inferred or explicit destinations."""
    job = MagicMock(output_rows=2)
    job.result.side_effect = off_loop()
    driver._connection.load_table_from_uri.side_effect = off_loop(job)
    assert (
        await driver.load_table_from_uri(
            "gs://bucket/data.json",
            table=target,
            dataset_id="dataset",
            table_id="table",
        )
        is job
    )
    job.result.assert_called_once_with()


async def test_arrow_cancellation_keeps_buffer_alive(driver: bigquery) -> None:
    """Cancelling an await cannot close a buffer still in use by the upload worker."""
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    finished = asyncio.Event()
    release = threading.Event()
    buffers = []
    job = MagicMock()

    def upload(buffer: Any, *args: Any, **kwargs: Any) -> Any:
        buffers.append(buffer)
        loop.call_soon_threadsafe(started.set)
        assert release.wait(5)
        assert not buffer.closed
        assert parquet.read_table(buffer).to_pylist() == [{"id": 1}]
        return job

    job.result.side_effect = lambda: loop.call_soon_threadsafe(finished.set)
    driver._connection.load_table_from_file.side_effect = upload
    task = asyncio.create_task(driver.write(pa.table({"id": [1]}), "table", "dataset"))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not buffers[0].closed
    finally:
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=2)
