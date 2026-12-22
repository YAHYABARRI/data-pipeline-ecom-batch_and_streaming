from psycopg import sql


ORDER_COLUMNS = (
    "order_id", "source_id", "source_system", "ordered_at", "city", "historical_category",
    "order_status", "currency", "order_value", "observed_at", "carrier_source", "delivery_status",
    "due_at", "delivered_at", "is_late", "delivery_hours", "return_count", "return_reasons",
)
ORDER_DIMENSIONS = ("order_reference", "categories", "carrier", "is_simulated")
EVENT_COLUMNS = ("event_id", "order_id", "event_at", "previous_status", "delivery_status", "processed_at")

ORDER_DIMENSION_SQL = """
UPDATE dashboard_orders_stage
SET order_reference = source_id, carrier = carrier_source,
    categories = CASE WHEN historical_category IS NOT NULL THEN ARRAY[historical_category] ELSE '{}' END;

UPDATE dashboard_orders_stage AS stage
SET order_reference = o.order_reference,
    city = COALESCE(stage.city, c.city),
    is_simulated = COALESCE(o.idempotency_key ~ '^sim-[0-9a-f-]{36}$', false),
    categories = COALESCE(category.names, '{}'::text[]),
    carrier = (SELECT name FROM public.carriers WHERE carrier_id::text = stage.carrier_source)
FROM public.orders AS o
JOIN public.customers AS c ON c.customer_id = o.customer_id
LEFT JOIN LATERAL (
    SELECT array_agg(DISTINCT k.name::text ORDER BY k.name::text) AS names
    FROM public.order_items AS i
    JOIN public.products AS p ON p.product_id = i.product_id
    JOIN public.categories AS k ON k.category_id = p.category_id
    WHERE i.order_id = o.order_id
) AS category ON true
WHERE stage.source_system = 'operational' AND stage.source_id = o.order_id::text;
"""


def ensure_dashboard_schema(connection, schema):
    connection.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {0}.dashboard_orders (
            order_id text PRIMARY KEY, source_id text NOT NULL, source_system text NOT NULL,
            ordered_at timestamptz, city text, historical_category text, order_status text,
            currency text, order_value numeric(18,2), observed_at timestamptz, carrier_source text,
            delivery_status text, due_at timestamptz, delivered_at timestamptz, is_late boolean,
            delivery_hours double precision, return_count bigint NOT NULL, return_reasons text[] NOT NULL,
            order_reference text, categories text[] NOT NULL DEFAULT '{{}}', carrier text, is_simulated boolean
        );
        CREATE INDEX IF NOT EXISTS dashboard_orders_ordered_at ON {0}.dashboard_orders (ordered_at);
        CREATE INDEX IF NOT EXISTS dashboard_orders_delivery_due ON {0}.dashboard_orders (due_at)
            WHERE delivery_status IN ('PENDING','ASSIGNED','SHIPPED','OUT_FOR_DELIVERY');
        CREATE TABLE IF NOT EXISTS {0}.dashboard_delivery_events (
            event_id text PRIMARY KEY, order_id text, event_at timestamptz, previous_status text,
            delivery_status text, processed_at timestamptz
        );
        CREATE INDEX IF NOT EXISTS dashboard_delivery_events_time ON {0}.dashboard_delivery_events (event_at);
    """).format(sql.Identifier(schema)))


def publish_dashboard_table(connection, schema, table, frame):
    if frame is None:
        return 0
    orders = table == "dashboard_orders"
    source_columns = ORDER_COLUMNS if orders else EVENT_COLUMNS
    columns = source_columns + ORDER_DIMENSIONS if orders else source_columns
    target = sql.Identifier(schema, table)
    stage = sql.Identifier(f"{table}_stage")
    key = sql.Identifier(columns[0])
    identifiers = sql.SQL(", ").join(map(sql.Identifier, columns))
    connection.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP").format(stage, target))
    count = 0
    with connection.cursor() as cursor, cursor.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(
        stage, sql.SQL(", ").join(map(sql.Identifier, source_columns))
    )) as copy:
        for row in frame.select(*source_columns).toLocalIterator():
            copy.write_row(tuple(row))
            count += 1
    if orders:
        connection.execute(ORDER_DIMENSION_SQL)
    assignments = sql.SQL(", ").join(
        sql.SQL("{0} = excluded.{0}").format(sql.Identifier(column)) for column in columns[1:]
    )
    new_values, old_values = (
        sql.SQL(", ").join(sql.Identifier(alias, name) for name in columns[1:])
        for alias in ("excluded", "existing")
    )
    connection.execute(sql.SQL("""
        INSERT INTO {0} AS existing ({2}) SELECT {2} FROM {1}
        ON CONFLICT ({3}) DO UPDATE SET {4} WHERE ROW({5}) IS DISTINCT FROM ROW({6});
        DELETE FROM {0} AS existing WHERE NOT EXISTS (SELECT FROM {1} AS staged WHERE staged.{3} = existing.{3});
    """).format(target, stage, identifiers, key, assignments, new_values, old_values))
    return count
