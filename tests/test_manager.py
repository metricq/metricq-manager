from typing import List, Union

import pytest
from aiocouch import NotFoundError

from metricq_manager.manager import Manager, Metric, MetricInputAlias


@pytest.mark.parametrize(
    ("metrics", "data_bindings", "history_bindings"),
    [
        # An empty list if bindings does not yield either data or history bindings
        ([], [], []),
        # A list of strings translates into the same data/history bindings
        (["foo", "bar"], ["foo", "bar"], ["foo", "bar"]),
        # Data bindings can assign input aliases in object form
        ([{"input": "foo", "name": "bar"}], ["foo"], ["bar"]),
        # Fall back to "name" for data bindings
        ([{"name": "bar"}], ["bar"], ["bar"]),
        # Mixed bindings of strings and objects are allowed
        (["foo", {"name": "bar"}], ["foo", "bar"], ["foo", "bar"]),
    ],
)
def test_parse_db_bindings(
    metrics: List[Union[Metric, MetricInputAlias]],
    data_bindings: List[Metric],
    history_bindings: List[Metric],
):
    assert Manager.parse_db_bindings(bindings=metrics) == (
        data_bindings,
        history_bindings,
    )


@pytest.fixture
def manager(mocker):
    manager = Manager(
        management_url="amqp://localhost",
        data_url="amqp://localhost",
        config_path=None,
        queue_ttl=None,
        couchdb_url=None,
        couchdb_user=None,
        couchdb_password=None,
    )
    manager.queue_manager = mocker.Mock(data_exchange="metricq.data")
    manager.couchdb_db_config = mocker.MagicMock()
    manager.couchdb_db_config.__getitem__ = mocker.AsyncMock()
    return manager


@pytest.mark.parametrize("method", ["source.register", "transformer.register"])
async def test_source_registration_missing_config(manager, method):
    manager.couchdb_db_config.__getitem__.side_effect = NotFoundError(
        "document not found"
    )

    with pytest.raises(NotFoundError) as exc:
        await manager.rpc_dispatch(method, from_token="source-test")

    message = str(exc.value)
    assert "source-test" in message
    assert "Create a document" in message
    assert "config" in message


async def test_source_registration_with_config(manager, mocker):
    config = {"interval": 10}
    manager.couchdb_db_config.__getitem__.return_value = mocker.Mock(data=config)

    result = await manager.rpc_dispatch("source.register", from_token="source-test")

    assert result == {
        "dataServerAddress": manager.data_server_address,
        "dataExchange": "metricq.data",
        "config": config,
    }
