# metricq
# Copyright (C) 2018 ZIH, Technische Universitaet Dresden, Federal Republic of Germany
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

import asyncio
import datetime
import logging
import re
import time
from contextlib import suppress
from itertools import islice
from typing import Any, Dict, List, Optional, Tuple, TypedDict, Union

import aio_pika
import aiomonitor
import click
import click_completion
import click_log
from aiocouch import CouchDB, NotFoundError
from metricq import Agent, rpc_handler
from metricq.logging import get_logger
from yarl import URL

from .metadata_index import (
    MetadataIndex,
    Scope,
    filter_conditions,
    optional_bool,
    page,
    states_for,
)
from .queue_manager import DataQueueName, HreqQueueName, QueueManager

Metric = str
MetricList = Union[List[Metric], Dict[Metric, Dict[str, Any]]]


class MetricInputAlias(TypedDict, total=False):
    """A database can choose to subscribe to a metric on the network by an input alias."""

    input: Metric
    """The input alias, which might be different from the name history clients request.
    """
    name: Metric
    """Name of a metric under which to serve it to history clients."""


DbMetricBindings = List[Union[Metric, MetricInputAlias]]


logger = get_logger()

click_log.basic_config(logger)
logger.setLevel("INFO")
# Use this if we ever use threads
# logger.handlers[0].formatter = logging.Formatter(fmt='%(asctime)s %(threadName)-16s %(levelname)-8s %(message)s')
logger.handlers[0].formatter = logging.Formatter(
    fmt="%(asctime)s [%(levelname)-8s] [%(name)-20s] %(message)s"
)

click_completion.init()


class Manager(Agent):
    FILTERABLE_FIELDS = {
        "site",
        "room",
        "rack",
        "feed",
        "asset_type",
        "asset_id",
        "location_code",
        "scope",
        "metric_type",
        "circuit",
        "position",
        "phase",
        "source",
        "cluster",
        "system",
        "service",
        "team",
        "criticality",
        "description",
        "display_name",
    }

    SEARCHABLE_FIELDS = {
        "description",
        "display_name",
        "location_code",
        "asset_id",
    }

    SUGGESTABLE_FIELDS = FILTERABLE_FIELDS - {"description", "display_name"}

    def __init__(
        self,
        management_url,
        data_url,
        config_path,
        queue_ttl,
        couchdb_url,
        couchdb_user,
        couchdb_password,
    ):
        super().__init__("manager", management_url)

        self.management_queue_name = "management"
        self.management_queue = None

        self.queue_manager: Optional[QueueManager] = None

        # This is very similar to Agent.derive_address, but we also set the data_server_address for clients
        vhost_prefix = "vhost:"
        if data_url.startswith(vhost_prefix):  # vhost only
            # for the manager itself
            self.data_url = str(
                URL(self._management_url).with_path(data_url[len(vhost_prefix) :])
            )
            # for clients
            self.data_server_address = data_url
        else:
            # for the manager itself
            self.data_url = data_url
            # for clients
            self.data_server_address = str(
                URL(data_url).with_password(None).with_user(None)
            )

        self.data_exchange_name = "metricq.data"
        self.history_exchange_name = "metricq.history"

        self.config_path = config_path
        self.queue_ttl = queue_ttl

        self._couchdb_url = couchdb_url
        self._couchdb_user = couchdb_user
        self._couchdb_password = couchdb_password

        self.couchdb_db_config = None
        self.couchdb_db_metadata = None
        self.metadata_index: Optional[MetadataIndex] = None

        # TODO if this proves to be reliable, remove the option
        self._subscription_autodelete = True
        # TODO Make some config stuff
        self._expires_seconds = 3600

    async def fetch_metadata(self, metric_ids):
        return {
            doc.id: doc.data
            async for doc in self.couchdb_db_metadata.docs(metric_ids, create=True)
        }

    @classmethod
    def _validate_filter_keys(cls, filter_):
        unknown = sorted(set(filter_) - cls.FILTERABLE_FIELDS)
        if unknown:
            raise AttributeError(
                "unknown filter field(s): {}".format(", ".join(unknown))
            )

    @classmethod
    def _build_text_regex(cls, query, mode):
        if mode == "phrase":
            return re.escape(query)

        if mode == "words":
            words = [re.escape(word) for word in query.split() if word]
            if not words:
                raise AttributeError('"query" must contain at least one word')
            return "".join("(?=.*{})".format(word) for word in words) + ".*"

        if mode == "regex":
            try:
                re.compile(query)
            except re.error as error:
                raise AttributeError(
                    'invalid regex for "query": {}'.format(error)
                ) from error
            return query

        raise AttributeError('unsupported search mode "{}"'.format(mode))

    async def connect_couchdb(self):
        self.couchdb_client = CouchDB(
            self._couchdb_url,
            user=self._couchdb_user,
            password=self._couchdb_password,
        )

        self.couchdb_db_config = await self.couchdb_client.create(
            "config", exists_ok=True
        )
        self.couchdb_db_metadata = await self.couchdb_client.create(
            "metadata", exists_ok=True
        )

        index = await self.couchdb_db_metadata.design_doc("index", exists_ok=True)
        await index.create_view(
            "source",
            map_function="function (doc) { if(doc.source) { emit(doc.source, doc._id); } }",
            exists_ok=True,
        )

        await index.create_view(
            "historic",
            map_function="function (doc) { if(doc.historic) { emit(doc._id, null); } }",
            exists_ok=True,
        )

        await index.create_view(
            "not_hidden_and_historic",
            map_function="function (doc) { if(!doc.hidden && doc.historic) { emit(doc._id, null); } }",
            exists_ok=True,
        )

        components = await self.couchdb_db_metadata.design_doc(
            "components", exists_ok=True
        )
        await components.create_view(
            "historic",
            map_function="""function (doc) {
                if(doc.historic)
                {
                    var name = ''
                    var components = doc._id.split('.')
                    components.reverse()
                    components.forEach(function (key) {
                        if (name === '') {
                            name = key
                        } else {
                            name = key + '.' + name
                        }
                        emit(name, null)
                    })
                }
            }""",
            exists_ok=True,
        )
        await components.create_view(
            "all",
            map_function="""function (doc) {
                var name = ''
                var components = doc._id.split('.')
                components.reverse()
                components.forEach(function (key) {
                    if (name === '') {
                        name = key
                    } else {
                        name = key + '.' + name
                    }
                    emit(name, null)
                })
            }""",
            exists_ok=True,
        )

        await components.create_view(
            "not_hidden_and_historic",
            map_function="""function (doc) {
                if(!doc.hidden && doc.historic)
                {
                    var name = ''
                    var components = doc._id.split('.')
                    components.reverse()
                    components.forEach(function (key) {
                        if (name === '') {
                            name = key
                        } else {
                            name = key + '.' + name
                        }
                        emit(name, null)
                    })
                }
            }""",
            exists_ok=True,
        )

        self.metadata_index = MetadataIndex(
            self.couchdb_db_metadata, self.FILTERABLE_FIELDS, self.SEARCHABLE_FIELDS
        )
        await self.metadata_index.create_views()
        self._metadata_index_warm_up = asyncio.create_task(
            self._warm_up_metadata_index()
        )

    async def _warm_up_metadata_index(self):
        assert self.metadata_index is not None
        start = time.time()
        try:
            await self.metadata_index.warm_up()
        except Exception:
            logger.exception("Failed to build the metadata search index")
            return
        logger.info(
            "Metadata search index is ready (took {:.3f} seconds)", time.time() - start
        )

    async def connect(self):
        # First, connect to couchdb
        await self.connect_couchdb()

        # After that, we do the MetricQ connection stuff
        await super().connect()

        # TODO persistent?
        self.management_queue = await self._management_channel.declare_queue(
            self.management_queue_name, durable=True, robust=True
        )

        logger.info("creating rpc exchanges")
        self._management_exchange = await self._management_channel.declare_exchange(
            name=self._management_exchange_name,
            type=aio_pika.ExchangeType.TOPIC,
            durable=True,
        )
        self._management_broadcast_exchange = (
            await self._management_channel.declare_exchange(
                name=self._management_broadcast_exchange_name,
                type=aio_pika.ExchangeType.FANOUT,
                durable=True,
            )
        )

        await self.management_queue.bind(
            exchange=self._management_exchange, routing_key="#"
        )

        logger.info("establishing data connection to {}", self.data_url)
        data_connection = await self.make_connection(
            self.data_url, connection_name="data connection {}".format(self.token)
        )

        assert self.couchdb_db_config is not None
        self.queue_manager = QueueManager(
            data_connection=data_connection,
            config_db=self.couchdb_db_config,
        )

        # Declare the data and history exchanges
        await self.queue_manager.declare_exchanges()

        await self.rpc_consume([self.management_queue])

    async def stop(self, exception):
        await self.queue_manager.close()

        await super().stop(exception)

    async def read_config(self, token):
        return (await self.couchdb_db_config[token]).data

    async def rpc(self, function, to_token=None, **kwargs):
        if to_token:
            kwargs["exchange"] = self._management_channel.default_exchange
            kwargs["routing_key"] = "{}-rpc".format(to_token)
            kwargs["cleanup_on_response"] = True
        else:
            kwargs["exchange"] = self._management_broadcast_exchange
            kwargs["routing_key"] = function
            kwargs["cleanup_on_response"] = False

        await super().rpc(function=function, **kwargs)

    @rpc_handler("subscribe", "sink.subscribe")
    async def handle_subscribe(self, from_token, metadata=True, **body):
        # TODO figure out why auto-assigned queues cannot be used by the client
        metrics = body.get("metrics", [])

        logger.info("Subscribing {!r} to {} metric(s)...", from_token, len(metrics))

        queue = await self.queue_manager.sink_declare_data_queue(
            client_token=from_token,
            queue_name=body.get("dataQueue"),
            expires=body.get("expires"),
            bindinds=metrics,
        )

        logger.info(
            "Subscribed {!r} to {} metric(s) on {!r}", from_token, len(metrics), queue
        )

        metrics_metadata = await self.fetch_metadata(metrics) if metadata else metrics

        return {
            "dataServerAddress": self.data_server_address,
            "dataQueue": queue,
            "metrics": metrics_metadata,
        }

    @rpc_handler("unsubscribe", "sink.unsubscribe")
    async def handle_unsubscribe(self, from_token, **body):
        queue_name: str = body["dataQueue"]
        metrics: List[str] = body["metrics"]

        logger.debug(
            "Unsubscribing client {!r} from {} metric(s)", from_token, len(metrics)
        )

        await self.queue_manager.sink_unbind_metrics(
            client_token=from_token,
            queue_name=queue_name,
            metrics=metrics,
            publish_end_message=body.get("end", True),
        )

        metrics_metadata = await self.fetch_metadata(metrics)

        return {
            "dataServerAddress": self.data_server_address,
            "dataQueue": queue_name,
            "metrics": metrics_metadata,
        }

    @rpc_handler("release", "sink.release")
    async def handle_release(self, from_token, **body):
        queue_name = body["dataQueue"]
        if self._subscription_autodelete:
            logger.debug(
                "Ignoring request to release data queue of {!r} (queue {} is auto-delete)",
                queue_name,
                from_token,
            )
        else:
            if not (queue_name.startswith(from_token) and queue_name.endswith("-data")):
                raise ValueError("Invalid subscription queue name")

            logger.debug("Releasing data queue {} of {!r}", queue_name, from_token)

            await self.queue_manager.sink_delete_data_queue(queue_name)

    @rpc_handler("sink.register")
    async def handle_sink_register(self, from_token, **body):
        logger.info("Registering sink {!r}", from_token)
        response = {
            "dataServerAddress": self.data_server_address,
            "config": await self.read_config(from_token),
        }
        return response

    async def _source_register(self, from_token, **body):
        response = {
            "dataServerAddress": self.data_server_address,
            "dataExchange": self.queue_manager.data_exchange,
            "config": await self.read_config(from_token),
        }
        return response

    @rpc_handler("source.register")
    async def handle_source_register(self, from_token, **body):
        logger.info("Registering source {!r}", from_token)
        return await self._source_register(from_token=from_token, **body)

    def _get_queue_arguments_from_config(self, config):
        arguments = dict()
        try:
            arguments["x-message-ttl"] = int(1000 * config["message_ttl"])
        except KeyError:
            # No TTL set
            pass

        return arguments

    @rpc_handler("transformer.register")
    async def handle_transformer_register(self, from_token, **body):
        logger.info("Registering transformer {!r}", from_token)
        return await self._source_register(from_token=from_token, **body)

    @rpc_handler("transformer.subscribe")
    async def handle_transformer_subscribe(self, from_token, metrics, **body):
        logger.info("Subscribing {!r} to {} metric(s)...", from_token, len(metrics))
        data_queue = await self.queue_manager.transformer_declare_data_queue(
            transformer_token=from_token,
            bindinds=metrics,
        )

        return {
            "dataServerAddress": self.data_server_address,
            "dataQueue": data_queue,
            "metrics": await self.fetch_metadata(metrics),
        }

    @rpc_handler("source.metrics_list", "transformer.metrics_list")
    async def handle_source_metadata(self, from_token, **body):
        logger.warning(
            "Client {!r} called deprecated source.metrics_list or transformer.metrics_list",
            from_token,
        )
        await self.handle_source_declare_metrics(from_token, **body)

    @rpc_handler("source.declare_metrics", "transformer.declare_metrics")
    async def handle_source_declare_metrics(self, from_token, metrics=None, **body):
        if metrics is None:
            logger.warning("Client {!r} called declare_metrics without metrics")
            return

        # Convert metrics list to simple dict
        if isinstance(metrics, list):
            metrics = {metric: {} for metric in metrics}

        metrics_new = 0
        metrics_updated = 0

        update_date = (
            datetime.datetime.utcnow().replace(tzinfo=datetime.timezone.utc).isoformat()
        )

        def update_doc(doc, metadata, update_date):
            if "source" in metadata:
                logger.warning(
                    f"Ignoring reserved field 'source' for metadata for '{doc.id}' from '{from_token}'"
                )
                del metadata["source"]

            if "date" not in metadata:
                doc["date"] = update_date

            if "historic" in metadata:
                logger.warning(
                    f"Ignoring reserved metadata field 'historic' for '{doc.id}' from {from_token}"
                )
                del metadata["historic"]

            for key, value in metadata.items():
                if not key.startswith("_"):
                    doc[key] = value

        start = time.time()
        async with self.couchdb_db_metadata.update_docs(
            list(metrics.keys()), create=True
        ) as docs:
            async for doc in docs:
                if not doc.exists:
                    metrics_new += 1
                else:
                    metrics_updated += 1

                update_doc(doc, metrics[doc.id], update_date)

                source = doc.get("source")
                if source is not None and source != from_token:
                    logger.warning(
                        f"Changing source for metric '{doc.id}' from {source} to {from_token}"
                    )
                doc["source"] = from_token
        end = time.time()

        if len(docs.status) != len(metrics):
            logger.error(
                "Metadata update mismatch for {!r}: expected to update {} metric(s), have {}",
                from_token,
                len(metrics),
                len(docs.status),
            )
        error = False
        for s in docs.status:
            if "error" in s:
                error = True
                logger.error("Error updating metadata for {!r}: {}", from_token, s)

        logger.info(
            "Client {!r} declared {} metric(s): {} new, {} updated (took {:.3f} seconds)",
            from_token,
            len(metrics),
            metrics_new,
            metrics_updated,
            end - start,
        )

        if error:
            raise RuntimeError("metadata update failed")

    @rpc_handler("history.register")
    async def handle_history_register(self, from_token, **body):
        logger.debug(
            "attempting to declare queue history response queue for {}", from_token
        )
        history_queue = await self.queue_manager.history_declare_response_queue(
            history_token=from_token
        )
        logger.debug("declared queue {} for {}", history_queue, from_token)

        response = {
            "historyServerAddress": self.data_server_address,
            "dataServerAddress": self.data_server_address,
            "historyExchange": self.queue_manager.history_exchange,
            "historyQueue": history_queue,
        }

        with suppress(NotFoundError):
            response["config"] = await self.read_config(from_token)

        return response

    @rpc_handler("history.get_metric_list")
    async def handle_get_metric_list(self, from_token, **body):
        logger.warning("called deprecated history.get_metric_list by {}", from_token)
        metric_list = [key async for key in self.couchdb_db_metadata.akeys()]
        response = {"metric_list": metric_list}
        return response

    @staticmethod
    def _validate_paging(limit, offset=0):
        if limit is not None and (not isinstance(limit, int) or limit < 0):
            raise AttributeError('"limit" must be a non-negative integer or null')
        if not isinstance(offset, int) or offset < 0:
            raise AttributeError('"offset" must be a non-negative integer')

    async def _database_metrics(self, database: str) -> List[Metric]:
        """Names of the metrics in a database configuration"""
        try:
            config = await self.read_config(database)
        except NotFoundError:
            raise AttributeError('unknown database "{}"'.format(database))
        metrics = config.get("metrics", {})
        if isinstance(metrics, dict):
            return list(metrics)
        if isinstance(metrics, list):
            return self.parse_db_bindings(metrics)[1]
        raise AttributeError('database "{}" has no metric list'.format(database))

    async def _metadata_scope(
        self,
        filter_=None,
        historic=True,
        states=None,
        archived=None,
        hidden=None,
        names=None,
        database=None,
        missing=None,
    ) -> Scope:
        """The metrics selected by the common arguments of metrics.resolve,
        metrics.suggest and metrics.search"""
        if filter_ is None:
            filter_ = {}
        if not isinstance(filter_, dict):
            raise AttributeError('"filter" must be an object')
        self._validate_filter_keys(filter_)
        scope = Scope(
            states=states_for(historic, states),
            conditions=filter_conditions(filter_),
            archived=optional_bool(archived, "archived"),
            hidden=optional_bool(hidden, "hidden"),
        )
        if missing is not None:
            if not isinstance(missing, list) or not all(
                field in self.FILTERABLE_FIELDS for field in missing
            ):
                raise AttributeError('"missing" must be a list of filterable fields')
            scope.missing = list(missing)
        if names is not None:
            if not isinstance(names, list) or not all(
                isinstance(name, str) for name in names
            ):
                raise AttributeError('"names" must be a list of strings')
            scope.names = set(names)
        if database is not None:
            if not isinstance(database, str) or not database:
                raise AttributeError('"database" must be a non-empty string')
            in_database = set(await self._database_metrics(database))
            scope.names = (
                in_database if scope.names is None else scope.names & in_database
            )
        return scope

    @rpc_handler("metrics.resolve")
    async def handle_metrics_resolve(
        self,
        from_token,
        filter=None,
        limit=200,
        offset=0,
        historic=True,
        states=None,
        archived=None,
        hidden=None,
        names=None,
        database=None,
        missing=None,
        **body,
    ):
        self._validate_paging(limit, offset)
        scope = await self._metadata_scope(
            filter, historic, states, archived, hidden, names, database, missing
        )

        assert self.metadata_index is not None
        ids = await self.metadata_index.resolve_ids(scope)
        metrics = [
            {"name": name, "metadata": metadata}
            async for name, metadata in self.metadata_index.documents(
                page(ids, limit, offset)
            )
        ]
        return {"metrics": metrics, "total": len(ids)}

    @rpc_handler("metrics.suggest")
    async def handle_metrics_suggest(
        self,
        from_token,
        field=None,
        filter=None,
        limit=100,
        historic=True,
        states=None,
        archived=None,
        hidden=None,
        names=None,
        database=None,
        missing=None,
        **body,
    ):
        if not isinstance(field, str) or not field:
            raise AttributeError('"field" must be a non-empty string')
        if field not in self.SUGGESTABLE_FIELDS:
            raise AttributeError('field "{}" is not suggestable'.format(field))

        self._validate_paging(limit)
        scope = await self._metadata_scope(
            filter, historic, states, archived, hidden, names, database, missing
        )

        assert self.metadata_index is not None
        values = await self.metadata_index.suggest(scope, field, limit)
        return {"field": field, "values": values}

    COVERAGE_MAX_DOCUMENTS = 50000

    @rpc_handler("metrics.coverage")
    async def handle_metrics_coverage(
        self,
        from_token,
        fields=None,
        filter=None,
        historic=True,
        states=None,
        archived=None,
        hidden=None,
        names=None,
        database=None,
        missing=None,
        **body,
    ):
        """How many metrics have a value for each field, and how many distinct
        values there are. Without fields, the suggestable fields are counted.
        """
        if fields is None:
            fields = sorted(self.SUGGESTABLE_FIELDS)
        if not isinstance(fields, list) or not all(
            field in self.FILTERABLE_FIELDS for field in fields
        ):
            raise AttributeError('"fields" must be a list of filterable fields')
        scope = await self._metadata_scope(
            filter, historic, states, archived, hidden, names, database, missing
        )
        assert self.metadata_index is not None
        return await self.metadata_index.coverage(
            scope, fields, self.COVERAGE_MAX_DOCUMENTS
        )

    @rpc_handler("metrics.search")
    async def handle_metrics_search(
        self,
        from_token,
        query=None,
        fields=None,
        mode="words",
        filter=None,
        limit=50,
        offset=0,
        historic=True,
        states=None,
        archived=None,
        hidden=None,
        names=None,
        database=None,
        missing=None,
        **body,
    ):
        if not isinstance(query, str) or not query.strip():
            raise AttributeError('"query" must be a non-empty string')

        if fields is None:
            fields = ["description"]
        if not isinstance(fields, list) or not all(
            isinstance(field, str) for field in fields
        ):
            raise AttributeError('"fields" must be a list of strings')

        invalid_fields = sorted(set(fields) - self.SEARCHABLE_FIELDS)
        if invalid_fields:
            raise AttributeError(
                "unknown searchable field(s): {}".format(", ".join(invalid_fields))
            )

        self._validate_paging(limit, offset)
        scope = await self._metadata_scope(
            filter, historic, states, archived, hidden, names, database, missing
        )
        # case-insensitive in all modes; a regex can opt out with (?-i:...)
        regex = re.compile(self._build_text_regex(query, mode), re.IGNORECASE)

        assert self.metadata_index is not None
        found = await self.metadata_index.search_ids(scope, fields, regex)
        selected = page(found, limit, offset)
        documents = {
            name: metadata
            async for name, metadata in self.metadata_index.documents(
                [name for name, _ in selected]
            )
        }
        metrics = [
            {
                "name": name,
                "score": 1.0,
                "matches": matches,
                "metadata": documents[name],
            }
            for name, matches in selected
            if name in documents
        ]
        return {"metrics": metrics, "total": len(found)}

    @rpc_handler("get_metrics", "history.get_metrics")
    async def handle_get_metrics(
        self,
        from_token,
        format="array",
        historic=None,
        selector=None,
        prefix=None,
        infix=None,
        limit=None,
        hidden=None,
        **body,
    ):
        if format not in ("array", "object"):
            raise AttributeError("unknown format requested: {}".format(format))

        if infix is not None and prefix is not None:
            raise AttributeError('cannot get_metrics with both "prefix" and "infix"')

        selector_dict = dict()
        if selector is not None:
            if isinstance(selector, str):
                selector_dict["_id"] = {"$regex": selector}
            elif isinstance(selector, list):
                if len(selector) < 1:
                    raise ValueError("Empty selector list")
                if len(selector) == 1:
                    # That may possibly be faster.
                    selector_dict["_id"] = selector[0]
                else:
                    selector_dict["_id"] = {"$in": selector}
            else:
                raise TypeError(
                    "Invalid selector type: {}, supported: str, list", type(selector)
                )
        if historic is not None:
            if not isinstance(historic, bool):
                raise AttributeError(
                    'Invalid type for "historic" argument: should be bool, is {}'.format(
                        type(historic)
                    )
                )

        if hidden is not None:
            if not isinstance(hidden, bool):
                raise AttributeError(
                    'Invalid type for "hidden" argument: should be bool, is {}'.format(
                        type(hidden)
                    )
                )

        # TODO can this be unified without compromising performance?
        # Does this even perform well?
        # ALSO: Async :-[
        if selector_dict:
            if historic is not None:
                selector_dict["historic"] = historic
            if hidden is not None:
                selector_dict["hidden"] = hidden
            if prefix is not None or infix is not None:
                raise AttributeError(
                    'cannot get_metrics with both "selector" and "prefix" or "infix".'
                )
            aiter = self.couchdb_db_metadata.find(selector_dict, limit=limit)
            if format == "array":
                metrics = [doc["_id"] async for doc in aiter]
            elif format == "object":
                metrics = {doc["_id"]: doc.data async for doc in aiter}

        else:  # No selector dict, all *fix / historic filtering
            request_limit = limit
            if infix is None:
                request_prefix = prefix
                if historic is not None:
                    # return all historic metrics, both hidden and unhidden
                    if hidden is None:
                        endpoint = self.couchdb_db_metadata.view("index", "historic")
                    elif not hidden:
                        endpoint = self.couchdb_db_metadata.view(
                            "index", "not_hidden_and_historic"
                        )
                    else:
                        raise NotImplementedError("hidden lookup not yet supported")
                else:
                    endpoint = self.couchdb_db_metadata.all_docs
            else:
                request_prefix = infix
                # These views produce stupid duplicates thus we must filter ourselves and request more
                # to get enough results. We assume for no more than 6 infix segments on average
                if limit is not None:
                    request_limit = 6 * limit
                if historic is not None:
                    # return all historic metrics, both hidden and unhidden
                    if hidden is None:
                        endpoint = self.couchdb_db_metadata.view(
                            "components", "historic"
                        )
                    elif not hidden:
                        endpoint = self.couchdb_db_metadata.view(
                            "components", "not_hidden_and_historic"
                        )
                    else:
                        raise NotImplementedError("hidden lookup not yet supported")
                elif hidden is None:
                    # return all metrics, regardless of historic or hidden
                    endpoint = self.couchdb_db_metadata.view("components", "all")
                else:
                    raise NotImplementedError(
                        "non-historic infix lookup with hidden filter not yet supported"
                    )
            if format == "array":
                metrics = [
                    key
                    async for key in endpoint.ids(
                        prefix=request_prefix, limit=request_limit
                    )
                ]
                if request_limit != limit:
                    # Object of type islice is not JSON serializable m(
                    metrics = list(islice(sorted(set(metrics)), limit))
            elif format == "object":
                metrics = {
                    doc["_id"]: doc.data
                    async for doc in endpoint.docs(
                        prefix=request_prefix, limit=request_limit
                    )
                }
                if request_limit != limit:
                    metrics = dict(islice(sorted(metrics.items()), limit))

        return {"metrics": metrics}

    async def _mark_db_metrics(self, db_token, metric_names):
        """
        "UPDATE metadata SET historic=True WHERE _id in {metric_names}"
        in 38-33 beautiful lines of python code
        """
        start = time.time()
        async with self.couchdb_db_metadata.update_docs(
            metric_names, create=True
        ) as docs:
            async for doc in docs:
                doc["historic"] = True
        end = time.time()

        error = False
        for s in docs.status:
            if "error" in s:
                error = True
                logger.error("Error updating metadata for {!r}: {}", db_token, s)
        logger.info(
            "Updated historic metadata for {!r}: took {:.3f} seconds for {} metric(s)",
            db_token,
            end - start,
            len(metric_names),
        )
        if error:
            raise RuntimeError("metadata update failed")

    @rpc_handler("db.subscribe")
    async def handle_db_subscribe(self, from_token, metrics, metadata=True, **body):
        logger.info("Subscribing {!r} to {} metric(s)...", from_token, len(metrics))

        data_queue, hreq_queue, metrics = await self.db_subscribe(
            db_token=from_token, metrics=metrics, metadata=metadata
        )

        logger.info(
            "Successfully subscribed {!r} to {} metric(s)", from_token, len(metrics)
        )

        return {
            "dataServerAddress": self.data_server_address,
            "dataQueue": data_queue,
            "historyQueue": hreq_queue,
            "metrics": metrics,
        }

    @staticmethod
    def parse_db_bindings(
        bindings: DbMetricBindings,
    ) -> Tuple[List[Metric], List[Metric]]:
        data_bindings: List[Metric] = []
        history_bindings: List[Metric] = []

        for metric in bindings:
            # Each item in bindings is either a string or a dict.
            if isinstance(metric, str):
                # If it is a string, it is used for both history requests and new data
                data_bindings.append(metric)
                history_bindings.append(metric)
            else:
                # If it is a dictionay, the key "input" specifies an optional input alias.
                # If it does not exists, assume there is no alias and fall back to "name".
                metric_name = metric["name"]
                input_name = metric.get("input", metric_name)
                data_bindings.append(input_name)
                history_bindings.append(metric_name)

        return data_bindings, history_bindings

    async def db_subscribe(
        self,
        db_token: str,
        metrics: DbMetricBindings,
        metadata: bool,
    ) -> Tuple[DataQueueName, HreqQueueName, MetricList]:
        data_bindings, history_bindings = self.parse_db_bindings(bindings=metrics)

        assert self.queue_manager is not None
        data_queue, history_queue = await self.queue_manager.db_declare_queues(
            db_token=db_token,
            data_bindings=data_bindings,
            history_bindings=history_bindings,
        )

        # TODO unbind other metrics that are no longer relevant
        await self._mark_db_metrics(db_token, history_bindings)

        if metadata:
            metrics_metadata = await self.fetch_metadata(history_bindings)
        else:
            metrics_metadata = history_bindings

        return (data_queue, history_queue, metrics_metadata)

    @rpc_handler("db.register")
    async def handle_db_register(self, from_token, **body):
        logger.info("Registering database {!r}", from_token)
        config = await self.read_config(from_token)

        data_queue: DataQueueName
        history_queue: HreqQueueName

        data_queue, history_queue = await self.queue_manager.db_declare_queues(
            from_token
        )

        return {
            "dataServerAddress": self.data_server_address,
            "dataQueue": data_queue,
            "dataExchange": self.queue_manager.data_exchange,
            "historyQueue": history_queue,
            "config": config,
        }


@click.command()
@click.argument("rpc-url", default="amqp://localhost/")
@click.argument("data-url", default="amqp://localhost/")
@click.option("--queue-ttl", default=30 * 60 * 1000)
@click.option(
    "--config-path",
    default=".",
    type=click.Path(exists=True, file_okay=False, dir_okay=True),
)
@click.option("--monitor/--no-monitor", default=True)
@click.option("--couchdb-url", default="http://127.0.0.1:5984")
@click.option("--couchdb-user", default="admin")
@click.option("--couchdb-password", default="admin")
@click.option("--log-to-journal/--no-log-to-journal", default=False)
@click_log.simple_verbosity_option(logger)
def manager_cmd(
    rpc_url,
    data_url,
    config_path,
    queue_ttl,
    monitor,
    couchdb_url,
    couchdb_user,
    couchdb_password,
    log_to_journal,
):
    if log_to_journal:
        try:
            from systemd import journal

            logger.handlers[0] = journal.JournaldLogHandler()
        except ImportError:
            logger.error("Can't enable journal logger, systemd package not found!")

    manager = Manager(
        rpc_url,
        data_url,
        config_path,
        queue_ttl,
        couchdb_url,
        couchdb_user,
        couchdb_password,
    )
    if monitor:
        loop = asyncio.get_event_loop()
        with aiomonitor.start_monitor(loop=loop, locals={"manager": manager}):
            manager.run()
    else:
        manager.run()
