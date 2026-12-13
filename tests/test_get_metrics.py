from typing import Any, Dict, List, Optional

import pytest

from metricq_manager.manager import Manager


class FakeDoc:
    def __init__(self, id: str, data: Dict[str, Any]):
        self.id = id
        self.data = {"_id": id, **data}

    def __getitem__(self, key: str) -> Any:
        return self.data[key]


def components(metric: str) -> List[str]:
    """Keys emitted by the components views for one metric"""
    parts = metric.split(".")
    return [".".join(parts[i:]) for i in range(len(parts))]


class FakeView:
    """Emulates a CouchDB view of the components design document"""

    def __init__(self, metadata: Dict[str, Dict[str, Any]], include):
        self.rows = sorted(
            (key, metric)
            for metric, data in metadata.items()
            if include(data)
            for key in components(metric)
        )
        self.metadata = metadata

    def _matching(self, prefix: str, limit: Optional[int]):
        rows = [metric for key, metric in self.rows if key.startswith(prefix)]
        return rows if limit is None else rows[:limit]

    async def ids(self, prefix: str, limit: Optional[int]):
        for metric in self._matching(prefix, limit):
            yield metric

    async def docs(self, prefix: str, limit: Optional[int]):
        for metric in self._matching(prefix, limit):
            yield FakeDoc(metric, self.metadata[metric])


class FakeMetadataDB:
    def __init__(self, metadata: Dict[str, Dict[str, Any]]):
        self.metadata = metadata

    def view(self, design_doc: str, view: str) -> FakeView:
        assert design_doc == "components"
        include = {
            "all": lambda data: True,
            "historic": lambda data: bool(data.get("historic")),
            "not_hidden_and_historic": lambda data: bool(data.get("historic"))
            and not data.get("hidden"),
        }[view]
        return FakeView(self.metadata, include)


METADATA = {
    "host.cpu.usage": {"historic": True},
    "host.cpu.temp": {"historic": False},
    "host.cpu.freq": {},
    "host.power": {"historic": True, "hidden": True},
}


@pytest.fixture
def manager() -> Manager:
    manager = Manager.__new__(Manager)
    manager.couchdb_db_metadata = FakeMetadataDB(METADATA)
    return manager


async def test_infix_without_historic_finds_all_metrics(manager: Manager):
    result = await manager.handle_get_metrics("test", infix="cpu", limit=10)
    assert result == {"metrics": ["host.cpu.freq", "host.cpu.temp", "host.cpu.usage"]}


async def test_infix_without_historic_object_format(manager: Manager):
    result = await manager.handle_get_metrics(
        "test", infix="cpu", format="object", limit=10
    )
    assert sorted(result["metrics"]) == [
        "host.cpu.freq",
        "host.cpu.temp",
        "host.cpu.usage",
    ]
    assert result["metrics"]["host.cpu.temp"]["historic"] is False


async def test_infix_without_historic_includes_hidden(manager: Manager):
    result = await manager.handle_get_metrics("test", infix="power", limit=10)
    assert result == {"metrics": ["host.power"]}


async def test_infix_historic_unchanged(manager: Manager):
    result = await manager.handle_get_metrics(
        "test", infix="cpu", historic=True, limit=10
    )
    assert result == {"metrics": ["host.cpu.usage"]}


async def test_infix_without_historic_with_hidden_filter_unsupported(
    manager: Manager,
):
    with pytest.raises(NotImplementedError):
        await manager.handle_get_metrics("test", infix="cpu", hidden=False)
