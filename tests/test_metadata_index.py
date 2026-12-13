import os
import uuid

import pytest

from metricq_manager.manager import Manager
from metricq_manager.metadata_index import (
    MetadataIndex,
    filter_conditions,
    normalize_value,
    page,
    states_for,
)


@pytest.mark.parametrize(
    ("historic", "states"),
    [
        (True, ["historic"]),
        (False, ["live", "undecided"]),
        (None, ["historic", "live", "undecided"]),
    ],
)
def test_states_for(historic, states):
    assert states_for(historic) == states


def test_states_for_rejects_other_values():
    with pytest.raises(AttributeError):
        states_for("yes")


@pytest.mark.parametrize(
    ("value", "normalized"),
    [
        ("L1", "L1"),
        (7, "7"),
        (7.0, "7"),
        (0.5, "0.5"),
        (True, "true"),
        (False, "false"),
        (None, None),
        ([1], None),
        ({"a": 1}, None),
    ],
)
def test_normalize_value(value, normalized):
    assert normalize_value(value) == normalized


def test_filter_conditions():
    assert filter_conditions({"site": "a", "position": [3, "4", 3]}) == [
        ("position", ["3", "4"]),
        ("site", ["a"]),
    ]


def test_page():
    assert page(["a", "b", "c"], None, 1) == ["b", "c"]
    assert page(["a", "b", "c"], 1, 1) == ["b"]


# The following tests need a CouchDB, e.g.
# METRICQ_TEST_COUCHDB_URL=http://admin:admin@localhost:5984 pytest

COUCHDB_URL = os.environ.get("METRICQ_TEST_COUCHDB_URL")
requires_couchdb = pytest.mark.skipif(
    COUCHDB_URL is None, reason="METRICQ_TEST_COUCHDB_URL not set"
)

METADATA = {
    "a.cpu.power": {
        "historic": True,
        "site": "a",
        "room": "r1",
        "description": "CPU power of node a",
    },
    "a.gpu.power": {
        "historic": True,
        "site": "a",
        "room": "r2",
        "position": 3,
        "description": "GPU power of node a",
        "archived": "2026-01-01T00:00:00+00:00",
    },
    "b.cpu.power": {
        "historic": True,
        "site": "b",
        "room": "r1",
        "position": 3.0,
        "description": "CPU power of node b",
    },
    "b.fan.speed": {
        "historic": False,
        "site": "b",
        "description": "fan speed",
        "hidden": True,
    },
    "c.new.metric": {"site": "a", "description": "CPU temperature, undecided"},
}


@pytest.fixture
async def manager():
    from aiocouch import CouchDB

    async with CouchDB(COUCHDB_URL) as couch:
        suffix = uuid.uuid4().hex
        db = await couch.create(f"test_metadata_{suffix}")
        config = await couch.create(f"test_config_{suffix}")
        try:
            for token, metrics in {
                "db-dict": {"a.cpu.power": {}, "c.new.metric": {}},
                "db-list": ["b.cpu.power", {"name": "a.gpu.power", "input": "x"}],
            }.items():
                doc = await config.create(token)
                doc["metrics"] = metrics
                await doc.save()
            for name, data in METADATA.items():
                doc = await db.create(name)
                doc.update(data)
                await doc.save()
            manager = Manager.__new__(Manager)
            manager.couchdb_db_metadata = db
            manager.couchdb_db_config = config
            manager.metadata_index = MetadataIndex(
                db, Manager.FILTERABLE_FIELDS, Manager.SEARCHABLE_FIELDS
            )
            await manager.metadata_index.create_views()
            yield manager
        finally:
            await db.delete()
            await config.delete()


def names(result):
    return [metric["name"] for metric in result["metrics"]]


@requires_couchdb
async def test_resolve(manager):
    result = await manager.handle_metrics_resolve("test", filter={"site": "a"})
    assert names(result) == ["a.cpu.power", "a.gpu.power"]
    assert result["total"] == 2
    assert result["metrics"][0]["metadata"]["room"] == "r1"


@requires_couchdb
async def test_resolve_multiple_fields_and_lists(manager):
    result = await manager.handle_metrics_resolve(
        "test", filter={"site": ["a", "b"], "room": "r1"}
    )
    assert names(result) == ["a.cpu.power", "b.cpu.power"]


@requires_couchdb
async def test_resolve_numeric_values(manager):
    for value in ("3", 3):
        result = await manager.handle_metrics_resolve(
            "test", filter={"position": value}
        )
        assert names(result) == ["a.gpu.power", "b.cpu.power"]


@requires_couchdb
async def test_resolve_paging_keeps_total(manager):
    result = await manager.handle_metrics_resolve("test", limit=1, offset=1)
    assert names(result) == ["a.gpu.power"]
    assert result["total"] == 3


@requires_couchdb
async def test_resolve_without_limit(manager):
    result = await manager.handle_metrics_resolve("test", limit=None)
    assert result["total"] == len(result["metrics"]) == 3


@requires_couchdb
async def test_resolve_historic(manager):
    result = await manager.handle_metrics_resolve("test", historic=None)
    assert result["total"] == 5
    result = await manager.handle_metrics_resolve("test", historic=False)
    assert names(result) == ["b.fan.speed", "c.new.metric"]


@requires_couchdb
async def test_resolve_no_match(manager):
    result = await manager.handle_metrics_resolve("test", filter={"site": "x"})
    assert result == {"metrics": [], "total": 0}


@requires_couchdb
async def test_suggest(manager):
    result = await manager.handle_metrics_suggest("test", field="room")
    assert result == {
        "field": "room",
        "values": [{"value": "r1", "count": 2}, {"value": "r2", "count": 1}],
    }


@requires_couchdb
async def test_suggest_with_filter_and_historic(manager):
    result = await manager.handle_metrics_suggest(
        "test", field="site", filter={"room": "r1"}
    )
    assert result["values"] == [
        {"value": "a", "count": 1},
        {"value": "b", "count": 1},
    ] or result["values"] == [
        {"value": "b", "count": 1},
        {"value": "a", "count": 1},
    ]
    result = await manager.handle_metrics_suggest("test", field="site", historic=None)
    assert result["values"] == [
        {"value": "a", "count": 3},
        {"value": "b", "count": 2},
    ]


@requires_couchdb
async def test_search(manager):
    result = await manager.handle_metrics_search("test", query="power CPU")
    assert names(result) == ["a.cpu.power", "b.cpu.power"]
    assert result["total"] == 2
    assert result["metrics"][0]["matches"] == {"description": "CPU power of node a"}


@requires_couchdb
@pytest.mark.parametrize(
    ("query", "mode"),
    [("power cpu", "words"), ("cpu POWER", "phrase"), ("^cpu", "regex")],
)
async def test_search_is_case_insensitive(manager, query, mode):
    result = await manager.handle_metrics_search("test", query=query, mode=mode)
    assert names(result) == ["a.cpu.power", "b.cpu.power"]


@requires_couchdb
async def test_search_regex_can_be_case_sensitive(manager):
    result = await manager.handle_metrics_search(
        "test", query="(?-i:cpu)", mode="regex", historic=None
    )
    assert names(result) == []


@requires_couchdb
async def test_search_filter_paging_historic(manager):
    result = await manager.handle_metrics_search(
        "test", query="power", filter={"site": "a"}, limit=1
    )
    assert names(result) == ["a.cpu.power"]
    assert result["total"] == 2
    result = await manager.handle_metrics_search(
        "test", query="CPU", historic=None, limit=None
    )
    assert names(result) == ["a.cpu.power", "b.cpu.power", "c.new.metric"]


@requires_couchdb
async def test_states(manager):
    result = await manager.handle_metrics_resolve("test", states=["undecided"])
    assert names(result) == ["c.new.metric"]
    result = await manager.handle_metrics_resolve("test", states=["live", "historic"])
    assert result["total"] == 4
    with pytest.raises(AttributeError):
        await manager.handle_metrics_resolve("test", states=["unknown"])


@requires_couchdb
async def test_archived_and_hidden(manager):
    result = await manager.handle_metrics_resolve("test", archived=True)
    assert names(result) == ["a.gpu.power"]
    result = await manager.handle_metrics_resolve("test", archived=False)
    assert names(result) == ["a.cpu.power", "b.cpu.power"]
    result = await manager.handle_metrics_resolve("test", historic=None, hidden=True)
    assert names(result) == ["b.fan.speed"]
    result = await manager.handle_metrics_resolve(
        "test", historic=None, hidden=False, archived=False, filter={"site": "b"}
    )
    assert names(result) == ["b.cpu.power"]


@requires_couchdb
async def test_names_and_database(manager):
    result = await manager.handle_metrics_resolve(
        "test", historic=None, names=["c.new.metric", "b.cpu.power", "x.missing"]
    )
    assert names(result) == ["b.cpu.power", "c.new.metric"]
    result = await manager.handle_metrics_resolve(
        "test", historic=None, database="db-dict"
    )
    assert names(result) == ["a.cpu.power", "c.new.metric"]
    result = await manager.handle_metrics_resolve("test", database="db-list")
    assert names(result) == ["a.gpu.power", "b.cpu.power"]
    result = await manager.handle_metrics_resolve(
        "test", database="db-list", names=["b.cpu.power"]
    )
    assert names(result) == ["b.cpu.power"]
    with pytest.raises(AttributeError):
        await manager.handle_metrics_resolve("test", database="db-missing")


@requires_couchdb
async def test_suggest_and_search_with_scope(manager):
    result = await manager.handle_metrics_suggest("test", field="room", archived=False)
    assert result["values"] == [{"value": "r1", "count": 2}]
    result = await manager.handle_metrics_suggest(
        "test", field="site", historic=None, database="db-dict"
    )
    assert result["values"] == [{"value": "a", "count": 2}]
    result = await manager.handle_metrics_search(
        "test", query="power", archived=False, names=["b.cpu.power", "a.gpu.power"]
    )
    assert names(result) == ["b.cpu.power"]


@requires_couchdb
async def test_missing(manager):
    result = await manager.handle_metrics_resolve("test", missing=["position"])
    assert names(result) == ["a.cpu.power"]
    result = await manager.handle_metrics_resolve(
        "test", historic=None, missing=["room", "position"]
    )
    assert names(result) == ["b.fan.speed", "c.new.metric"]
    with pytest.raises(AttributeError):
        await manager.handle_metrics_resolve("test", missing=["unknown"])


@requires_couchdb
async def test_coverage(manager):
    result = await manager.handle_metrics_coverage(
        "test", fields=["room", "site", "position"]
    )
    assert result == {
        "total": 3,
        "fields": [
            {"field": "room", "count": 3, "values": 2},
            {"field": "site", "count": 3, "values": 2},
            {"field": "position", "count": 2, "values": 1},
        ],
    }
    result = await manager.handle_metrics_coverage(
        "test", fields=["room", "site"], historic=None, filter={"site": "b"}
    )
    assert result == {
        "total": 2,
        "fields": [
            {"field": "room", "count": 1, "values": 1},
            {"field": "site", "count": 2, "values": 1},
        ],
    }
    result = await manager.handle_metrics_coverage("test")
    assert result["total"] == 3 and len(result["fields"]) == len(
        Manager.SUGGESTABLE_FIELDS
    )
