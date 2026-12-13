# metricq
# Copyright (C) 2026 ZIH, Technische Universitaet Dresden, Federal Republic of Germany
#
# All rights reserved.
#
# This file is part of metricq.
#
# metricq is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# metricq is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with metricq.  If not, see <http://www.gnu.org/licenses/>.

"""Indexed lookups of metric metadata for metrics.resolve/suggest/search.

The design document ``taxonomy`` holds two views over the metadata database:

``fields``
    Per metric one row ``[state]``, one row ``[state, "_id", name]``, the
    flags ``[state, "_archived"]`` and ``[state, "_hidden"]`` if set, and one
    row per filterable field with a scalar value, keyed
    ``[state, field, value]``. Values are normalized to strings (see
    :func:`normalize_value`). The ``_count`` reduce yields value counts
    without reading documents.

``text``
    One row per metric that has any searchable text field, keyed ``state``,
    with the searchable fields as value. Text search scans these small rows
    instead of the documents.

``state`` is ``"historic"`` (``historic: true``), ``"live"``
(``historic: false``) or ``"undecided"`` (no ``historic`` field).
"""

import json
from collections import Counter
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from typing import (
    Any,
    AsyncIterator,
    Dict,
    Iterable,
    List,
    Optional,
    Pattern,
    Sequence,
    Set,
    Tuple,
)

from aiocouch.database import Database

DESIGN_DOC = "taxonomy"

STATES = ("historic", "live", "undecided")

# CouchDB's limit on the request body size is generous, but responses with
# full documents grow quickly. Fetch documents in chunks of this size.
DOCS_CHUNK_SIZE = 2000

_STATE_JS = (
    'var state = doc.historic === true ? "historic" '
    ': (doc.historic === false ? "live" : "undecided");'
)


def states_for(historic: Any, states: Any = None) -> List[str]:
    """Map the ``historic`` RPC argument to view states

    ``True`` selects historic metrics, ``False`` all metrics that are not
    historic (live-only and undecided), ``None`` all metrics. An explicit list
    of ``states`` takes precedence.
    """
    if states is not None:
        if (
            not isinstance(states, list)
            or not states
            or any(state not in STATES for state in states)
        ):
            raise AttributeError(
                '"states" must be a non-empty list of {}'.format(", ".join(STATES))
            )
        return [state for state in STATES if state in states]
    if historic is True:
        return ["historic"]
    if historic is False:
        return ["live", "undecided"]
    if historic is None:
        return list(STATES)
    raise AttributeError('"historic" must be true, false or null')


def normalize_value(value: Any) -> Optional[str]:
    """Normalize a scalar metadata value like the ``fields`` view does

    Returns ``None`` for values that are not indexed (null, lists, objects).
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        # JavaScript's String() prints integral numbers without a fraction
        return str(int(value)) if value.is_integer() else repr(value)
    if isinstance(value, str):
        return value
    return None


def filter_conditions(filter_: Dict[str, Any]) -> List[Tuple[str, List[str]]]:
    """Turn an RPC filter into (field, normalized values) conditions

    A list value matches any of its values, all fields must match.
    """
    conditions = []
    for field, value in sorted(filter_.items()):
        values = value if isinstance(value, list) else [value]
        normalized = sorted(
            {v for v in (normalize_value(value) for value in values) if v is not None}
        )
        conditions.append((field, normalized))
    return conditions


def fields_map_function(fields: Iterable[str]) -> str:
    return """function (doc) {{
  {state}
  emit([state], null);
  emit([state, "_id", doc._id], null);
  if (doc.archived) {{
    emit([state, "_archived"], null);
  }}
  if (doc.hidden) {{
    emit([state, "_hidden"], null);
  }}
  var fields = {fields};
  for (var i = 0; i < fields.length; i++) {{
    var value = doc[fields[i]];
    var type = typeof value;
    if (type === "string") {{
      emit([state, fields[i], value], null);
    }} else if (type === "number") {{
      emit([state, fields[i], String(value)], null);
    }} else if (type === "boolean") {{
      emit([state, fields[i], value ? "true" : "false"], null);
    }}
  }}
}}""".format(state=_STATE_JS, fields=json.dumps(sorted(fields)))


def text_map_function(fields: Iterable[str]) -> str:
    return """function (doc) {{
  {state}
  var fields = {fields};
  var text = {{}};
  var found = false;
  for (var i = 0; i < fields.length; i++) {{
    if (typeof doc[fields[i]] === "string") {{
      text[fields[i]] = doc[fields[i]];
      found = true;
    }}
  }}
  if (found) {{
    emit(state, text);
  }}
}}""".format(state=_STATE_JS, fields=json.dumps(sorted(fields)))


def optional_bool(value: Any, name: str) -> Optional[bool]:
    if value is None or isinstance(value, bool):
        return value
    raise AttributeError('"{}" must be true, false or null'.format(name))


@dataclass
class Scope:
    """The metrics an RPC works on

    ``names`` restricts the metrics to the given names (``None``: no
    restriction); ``archived`` and ``hidden`` select metrics with (``True``)
    or without (``False``) the flag; ``missing`` selects metrics without a
    value for each of these fields.
    """

    states: List[str]
    conditions: List[Tuple[str, List[str]]] = dataclass_field(default_factory=list)
    archived: Optional[bool] = None
    hidden: Optional[bool] = None
    names: Optional[Set[str]] = None
    missing: List[str] = dataclass_field(default_factory=list)

    @property
    def restricted(self) -> bool:
        return (
            bool(self.conditions)
            or self.names is not None
            or (self.archived is not None or self.hidden is not None)
            or bool(self.missing)
        )


def page(ids: Sequence[str], limit: Optional[int], offset: int) -> Sequence[str]:
    if limit is None:
        return ids[offset:]
    return ids[offset : offset + limit]


class MetadataIndex:
    def __init__(
        self,
        db: Database,
        filterable_fields: Iterable[str],
        searchable_fields: Iterable[str],
    ):
        self.db = db
        self.filterable_fields = sorted(filterable_fields)
        self.searchable_fields = sorted(searchable_fields)

    async def create_views(self) -> None:
        """Create or update the views; unchanged definitions are not rebuilt"""
        ddoc = await self.db.design_doc(DESIGN_DOC, exists_ok=True)
        await ddoc.create_view(
            "fields",
            map_function=fields_map_function(self.filterable_fields),
            reduce_function="_count",
            exists_ok=True,
        )
        await ddoc.create_view(
            "text",
            map_function=text_map_function(self.searchable_fields),
            exists_ok=True,
        )

    async def warm_up(self) -> None:
        """Query each view once, so that CouchDB builds the indexes now"""
        for view in ("fields", "text"):
            await self._view(view)._get(limit=0)

    def _view(self, name: str):
        return self.db.view(DESIGN_DOC, name)

    async def _post_rows(self, view: str, keys: List[Any], **params) -> List[Dict]:
        response = await self._view(view)._post(keys=keys, **params)
        return response["rows"]

    async def _count(self, keys: List[Any]) -> int:
        rows = await self._post_rows("fields", keys, reduce=True, group=True)
        return sum(row["value"] for row in rows)

    async def _ids(self, keys: List[Any]) -> Set[str]:
        rows = await self._post_rows("fields", keys, reduce=False)
        return {row["id"] for row in rows}

    async def _field_ids(self, states: List[str], field: str) -> Set[str]:
        """Names of the metrics that have a value for field"""
        ids: Set[str] = set()
        for state in states:
            response = await self._view("fields")._get(
                reduce=False,
                startkey=json.dumps([state, field]),
                endkey=json.dumps([state, field, {}]),
            )
            ids.update(row["id"] for row in response["rows"])
        return ids

    async def resolve_ids(self, scope: Scope) -> List[str]:
        """Sorted names of the metrics in the scope"""
        states = scope.states
        required: List[List[Any]] = [
            [[state, field, value] for state in states for value in values]
            for field, values in scope.conditions
        ]
        if scope.names is not None:
            required.append(
                [[state, "_id", name] for state in states for name in scope.names]
            )
        excluded: List[List[Any]] = []
        for flag, wanted in (("_archived", scope.archived), ("_hidden", scope.hidden)):
            keys = [[state, flag] for state in states]
            if wanted is True:
                required.append(keys)
            elif wanted is False:
                excluded.append(keys)
        if any(not keys for keys in required):
            return []

        if required:
            # intersect the smallest sets first, to transfer as few ids as possible
            counts = [await self._count(keys) for keys in required]
            if min(counts) == 0:
                return []
            ordered = [
                keys for _, keys in sorted(zip(counts, required), key=lambda x: x[0])
            ]
        else:
            ordered = [[[state] for state in states]]

        ids = await self._ids(ordered[0])
        for keys in ordered[1:]:
            if not ids:
                break
            ids &= await self._ids(keys)
        for keys in excluded:
            if not ids:
                break
            ids -= await self._ids(keys)
        for field in scope.missing:
            if not ids:
                break
            ids -= await self._field_ids(states, field)
        return sorted(ids)

    async def coverage(
        self, scope: Scope, fields: List[str], max_documents: int
    ) -> Dict[str, Any]:
        """Per field: how many metrics of the scope have a value, and how many
        distinct values there are"""
        counts: Dict[str, int] = {field: 0 for field in fields}
        distinct: Dict[str, Set[str]] = {field: set() for field in fields}
        if not scope.restricted:
            total = await self._count([[state] for state in scope.states])
            view = self._view("fields")
            for state in scope.states:
                for field in fields:
                    response = await view._get(
                        reduce=True,
                        group=True,
                        startkey=json.dumps([state, field]),
                        endkey=json.dumps([state, field, {}]),
                    )
                    for row in response["rows"]:
                        counts[field] += row["value"]
                        distinct[field].add(row["key"][2])
        else:
            ids = await self.resolve_ids(scope)
            if len(ids) > max_documents:
                raise AttributeError(
                    "coverage of more than {} filtered metrics is not supported".format(
                        max_documents
                    )
                )
            total = len(ids)
            async for _, metadata in self.documents(ids):
                for field in fields:
                    value = normalize_value(metadata.get(field))
                    if value is not None:
                        counts[field] += 1
                        distinct[field].add(value)
        return {
            "total": total,
            "fields": [
                {"field": field, "count": counts[field], "values": len(distinct[field])}
                for field in fields
            ],
        }

    async def suggest(
        self, scope: Scope, field: str, limit: Optional[int]
    ) -> List[Dict[str, Any]]:
        counts: Counter = Counter()
        view = self._view("fields")
        ranges = [
            {
                "startkey": json.dumps([state, field]),
                "endkey": json.dumps([state, field, {}]),
            }
            for state in scope.states
        ]
        if not scope.restricted:
            for range_ in ranges:
                response = await view._get(reduce=True, group=True, **range_)
                for row in response["rows"]:
                    counts[row["key"][2]] += row["value"]
        else:
            ids = set(await self.resolve_ids(scope))
            if ids:
                for range_ in ranges:
                    response = await view._get(reduce=False, **range_)
                    for row in response["rows"]:
                        if row["id"] in ids:
                            counts[row["key"][2]] += 1

        return [
            {"value": value, "count": count}
            for value, count in counts.most_common(limit)
        ]

    async def search_ids(
        self, scope: Scope, fields: List[str], regex: Pattern
    ) -> List[Tuple[str, Dict[str, str]]]:
        """Sorted (name, matches) of metrics whose text fields match ``regex``

        ``matches`` holds all requested fields the metric has, like before.
        """
        rows = await self._post_rows("text", list(scope.states), reduce=False)
        allowed: Optional[Set[str]] = None
        if scope.restricted:
            allowed = set(await self.resolve_ids(scope))

        found = []
        for row in rows:
            if allowed is not None and row["id"] not in allowed:
                continue
            text = row["value"]
            if any(
                field in text and regex.search(text[field]) is not None
                for field in fields
            ):
                found.append(
                    (
                        row["id"],
                        {field: text[field] for field in fields if field in text},
                    )
                )
        found.sort(key=lambda item: item[0])
        return found

    async def documents(self, ids: Sequence[str]) -> AsyncIterator[Tuple[str, Dict]]:
        """(name, metadata) for ``ids`` in the given order"""
        for start in range(0, len(ids), DOCS_CHUNK_SIZE):
            chunk = list(ids[start : start + DOCS_CHUNK_SIZE])
            docs = {doc.id: doc.json async for doc in self.db.docs(chunk)}
            for name in chunk:
                if name in docs:
                    yield name, docs[name]
