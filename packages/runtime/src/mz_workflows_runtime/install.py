"""Indexed source adapters for application views."""

from psycopg import sql

from mz_workflows_contracts.values import definitions, only

from .registry import Deployed


def relation(name: str) -> sql.Identifier:
    parts = name.split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError("use schema.relation")
    return sql.Identifier(*parts)


def adapter(deployed: Deployed) -> sql.Composed:
    arms: list[sql.Composable] = []
    for v in deployed.views.values():
        source = sql.Literal(v.name)
        columns = [field.name for field in only(v.row.root, definitions(v.row), "record").fields]
        fields = sql.SQL(",").join(sql.SQL("{},{}").format(sql.Literal(k), sql.Identifier(k)) for k in columns)
        arms.append(
            sql.SQL("SELECT {}::text AS source, {}::text AS k, jsonb_build_object({})::text AS payload FROM {}").format(
                source, sql.Identifier(v.key_column), fields, relation(v.name)
            )
        )
        if v.readiness:
            arms.append(
                sql.SQL(
                    "SELECT {}::text,NULL::text,'blocked'::text FROM {} "
                    "HAVING count(*) <> 1 OR bool_and(ready) IS NOT TRUE"
                ).format(source, relation(v.readiness))
            )
    if not arms:
        raise ValueError("at least one input is required")
    # Even an empty application has a snapshot. The installed marker
    # distinguishes its closing progress from the initial lower frontier.
    arms.append(sql.SQL("SELECT ''::text,''::text,''::text FROM installed"))
    return sql.SQL("CREATE VIEW input_rows AS ") + sql.SQL(" UNION ALL ").join(arms)
