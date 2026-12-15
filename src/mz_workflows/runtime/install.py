"""Indexed source adapters for application views."""

from psycopg import sql

from mz_workflows.sdk.app import App


def relation(name: str) -> sql.Identifier:
    parts = name.split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError("use schema.relation")
    return sql.Identifier(*parts)


def adapter(app: App) -> sql.Composed:
    arms: list[sql.Composable] = []
    for v in app.views.values():
        source = sql.Literal(v.name)
        fields = sql.SQL(",").join(
            sql.SQL("{},{}").format(sql.Literal(k), sql.Identifier(k)) for k in v.model.model_fields
        )
        arms.append(
            sql.SQL("SELECT {}::text AS source, {}::text AS k, jsonb_build_object({})::text AS payload FROM {}").format(
                source, sql.Identifier(v.key), fields, relation(v.name)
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
