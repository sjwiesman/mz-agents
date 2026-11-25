"""Shared wiring for the Flink Agents scenarios.

The route from another team's table to an agent is the Flink CDC Postgres
connector (https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/connectors/flink-sources/postgres-cdc/):
a Flink SQL table over the replication slot, whose changelog carries inserts,
updates (as UPDATE_BEFORE and UPDATE_AFTER) and deletes. Flink Agents rejects
such a table: `from_table` accepts insert-only tables only
(https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/integrate_with_flink/).
So `changes` turns the changelog into an append stream of plain messages that
name the row kind, and the agent is fed those through `from_datastream`. The
retraction reaches the agent as data, and what to do about it is the author's.

Every message is a dict with a `kind`, and the agents are keyed by the entity
the scenario reasons about. A key's inputs are processed one at a time: a
second input waits until the first input's run, including every event it
triggered, has finished. That queue is what orders the feed and the cases.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from pyflink.common import Types
from pyflink.datastream import CheckpointingMode, DataStream, StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

from flink_agents.api.core_options import AgentConfigOptions
from flink_agents.api.execution_environment import AgentsExecutionEnvironment

# Row kinds Flink names in a changelog. UPDATE_BEFORE is the retraction half of
# an update and carries no new information for a keyed reader, so it is dropped.
OPS = {"INSERT": "+I", "UPDATE_AFTER": "+U", "DELETE": "-D"}


def environment(
    kafka: str | None = None,
) -> tuple[StreamExecutionEnvironment, StreamTableEnvironment, AgentsExecutionEnvironment]:
    """A streaming job with exactly-once checkpoints and, in production, the
    Kafka action state store, without which a recovered action calls its
    durable functions again (`operations/consistency/`)."""
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000, CheckpointingMode.EXACTLY_ONCE)
    t_env = StreamTableEnvironment.create(env)
    agents = AgentsExecutionEnvironment.get_execution_environment(env, t_env)
    if kafka:
        config = agents.get_config()
        config.set(AgentConfigOptions.ACTION_STATE_STORE_BACKEND, "kafka")
        config.set(AgentConfigOptions.KAFKA_BOOTSTRAP_SERVERS, kafka)
        config.set(AgentConfigOptions.KAFKA_ACTION_STATE_TOPIC, "agent-action-state")
    return env, t_env, agents


def cdc_table(t_env: StreamTableEnvironment, name: str, columns: str, key: str, pg: dict[str, str]) -> None:
    """Declare a Postgres table as a Flink CDC source. Needs logical
    replication, a publication and a replication user on the other team's
    database, and the flink-sql-connector-postgres-cdc jar on the job."""
    options = ", ".join(f"'{k}' = '{v}'" for k, v in pg.items())
    t_env.execute_sql(
        f"CREATE TABLE {name} ({columns}, PRIMARY KEY ({key}) NOT ENFORCED) WITH ("
        f"'connector' = 'postgres-cdc', 'table-name' = '{name}', 'slot.name' = 'flink_{name}', "
        f"'decoding.plugin.name' = 'pgoutput', {options})"
    )


def kafka_table(t_env: StreamTableEnvironment, name: str, columns: str, kafka: str, key: str | None = None) -> None:
    """An append topic of JSON records, or with `key` an upsert topic, where a
    later record for the key replaces the earlier one."""
    if key:
        t_env.execute_sql(
            f"CREATE TABLE {name} ({columns}, PRIMARY KEY ({key}) NOT ENFORCED) WITH ('connector' = 'upsert-kafka', "
            f"'topic' = '{name}', 'properties.bootstrap.servers' = '{kafka}', "
            f"'key.format' = 'json', 'value.format' = 'json')"
        )
        return
    t_env.execute_sql(
        f"CREATE TABLE {name} ({columns}) WITH ('connector' = 'kafka', 'topic' = '{name}', "
        f"'properties.bootstrap.servers' = '{kafka}', 'properties.group.id' = 'agents', "
        f"'scan.startup.mode' = 'group-offsets', 'format' = 'json')"
    )


def changes(t_env: StreamTableEnvironment, table: str, kind: str) -> DataStream:
    """The changelog of `table` as append-only messages: `{kind, op, **row}`."""
    stream = t_env.to_changelog_stream(t_env.from_path(table))
    return stream.filter(lambda r: r.get_row_kind().name in OPS).map(
        lambda r: {"kind": kind, "op": OPS[r.get_row_kind().name], **r.as_dict()},
        output_type=Types.PICKLED_BYTE_ARRAY(),
    )


def run(fn: Callable[..., Awaitable[Any]], *args: Any) -> Any:
    """Call one of the async service stubs from `ctx.durable_execute_async`,
    which takes a plain function."""
    return asyncio.run(fn(*args))
