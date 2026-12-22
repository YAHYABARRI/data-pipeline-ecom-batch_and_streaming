"""Generate the provisioned Grafana dashboard without build dependencies."""

import json
from pathlib import Path


SOURCE = {"type": "postgres", "uid": "ecommerce-postgres"}
TEAL, BLUE, PURPLE = "#2DD4BF", "#60A5FA", "#A78BFA"
GREEN, ORANGE, RED = "#4ADE80", "#FBBF24", "#FB7185"
ACTIVE = "delivery_status IN ('PENDING','ASSIGNED','SHIPPED','OUT_FOR_DELIVERY','IN_TRANSIT','DELAYED')"
COMPLETED = "delivery_status IN ('DELIVERED','FAILED','RETURNED')"
BOUNDS = "SELECT $__timeFrom()::timestamptz AS lo, $__timeTo()::timestamptz AS hi"
FILTER = """
('__all' IN (${source:sqlstring}) OR source_system IN (${source:sqlstring}))
AND currency = ${currency:sqlstring}
AND ('__all' IN (${category:sqlstring}) OR categories && ARRAY[${category:sqlstring}]::text[])
AND ('__all' IN (${city:sqlstring}) OR city IN (${city:sqlstring}))
AND ('__all' IN (${order_status:sqlstring}) OR order_status IN (${order_status:sqlstring}))
AND ('__all' IN (${carrier:sqlstring}) OR carrier IN (${carrier:sqlstring}))
AND ('__all' IN (${origin:sqlstring}) OR is_simulated::text IN (${origin:sqlstring}))
""".strip()
COHORT = f"SELECT * FROM analytics.dashboard_orders WHERE $__timeFilter(ordered_at) AND {FILTER}"
LIVE = f"SELECT * FROM analytics.dashboard_orders WHERE source_system = 'operational' AND {FILTER}"
LIVE_BOUNDS = f"""WITH b AS ({BOUNDS}), watermark AS (
    SELECT latest_success_at FROM analytics.pipeline_health WHERE component='analytics_sync'
), scope AS (
    SELECT greatest(lo, least(hi, latest_success_at) - interval '15 min') AS a,
           least(hi, latest_success_at) AS z
    FROM b CROSS JOIN watermark WHERE latest_success_at >= now() - interval '15 min'
), live AS ({LIVE})"""


def query(raw_sql, ref="A", fmt="table"):
    return {"refId": ref, "datasource": SOURCE, "editorMode": "code", "rawQuery": True,
            "format": fmt, "rawSql": raw_sql.strip()}


def field(unit="locale", color=TEAL, **extra):
    return {"unit": unit, "noValue": "No data", "color": {"mode": "fixed", "fixedColor": color}, **extra}


def thresholds(*steps):
    return {"mode": "absolute", "steps": [{"value": value, "color": color} for value, color in steps]}


def match(name, **properties):
    return {"matcher": {"id": "byName", "options": name},
            "properties": [{"id": key, "value": value} for key, value in properties.items()]}


class Dashboard:
    def __init__(self):
        self.panels = []
        self.y = 0

    def row(self, title):
        self.add(title, "row", 0, 24, 1)
        self.panels[-1].update({"collapsed": False, "panels": []})
        self.y += 1

    def add(self, title, typ, x, w, h, *, targets=None, options=None, defaults=None,
            overrides=None, description="", panel_id=None):
        panel = {"id": panel_id or 100 + len(self.panels), "title": title, "type": typ,
                 "gridPos": {"x": x, "y": self.y, "w": w, "h": h}}
        if typ != "row":
            panel.update({"pluginVersion": "11.5.2", "description": description,
                          "options": options or {}})
        if targets:
            panel.update({"datasource": SOURCE, "targets": targets,
                          "fieldConfig": {"defaults": defaults or field(), "overrides": overrides or []}})
        self.panels.append(panel)

    def line(self, title, x, w, sql, unit="locale", description="", lines=None, h=8, panel_id=None):
        conf = field(unit, **{"custom": {"drawStyle": "line", "lineInterpolation": "linear", "lineWidth": 2,
                      "fillOpacity": 12, "showPoints": "never", "spanNulls": False, "gradientMode": "opacity"}})
        if unit in ("percentunit", "locale", "suffix: h"):
            conf["min"] = 0
        self.add(title, "timeseries", x, w, h, targets=[query(sql, fmt="time_series")], defaults=conf,
                 overrides=[match(name, color={"mode": "fixed", "fixedColor": color}) for name, color in (lines or [])],
                 options={"tooltip": {"mode": "multi", "sort": "desc"}, "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True}},
                 description=description, panel_id=panel_id)

    def bars(self, title, x, w, sql, label, *, unit="locale", colors=None, horizontal=True, stacked=False, h=9, description=""):
        self.add(title, "barchart", x, w, h, targets=[query(sql)], defaults=field(unit),
                 overrides=[match(name, color={"mode": "fixed", "fixedColor": color}) for name, color in (colors or [])],
                 options={"orientation": "horizontal" if horizontal else "vertical", "xField": label,
                          "stacking": "normal" if stacked else "none", "showValue": "auto", "barWidth": .72,
                          "groupWidth": .74, "barRadius": .12, "tooltip": {"mode": "multi", "sort": "desc"},
                          "legend": {"displayMode": "list", "placement": "bottom", "showLegend": bool(colors)}},
                 description=description)

    def table(self, title, x, w, sql, *, h=8, overrides=None, description="", panel_id=None):
        self.add(title, "table", x, w, h, targets=[query(sql)], description=description,
                 options={"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
                 overrides=overrides, panel_id=panel_id)


def metric_queries(label, numerator, denominator):
    metric = "(SUM(n) / NULLIF(SUM(d), 0))::double precision" if denominator else "SUM(n)::double precision"
    rolling = ("(SUM(n) OVER w / NULLIF(SUM(d) OVER w, 0))::double precision" if denominator
               else "(SUM(n) OVER w)::double precision")
    denom = denominator or "NULL::numeric"
    common = f"""WITH b AS ({BOUNDS}), population AS (
    SELECT o.*, (o.ordered_at >= lo) AS current_period FROM analytics.dashboard_orders o CROSS JOIN b
    WHERE o.ordered_at >= lo - (hi-lo) AND o.ordered_at <= hi AND {FILTER}
)"""
    previous = common + f""", totals AS (
    SELECT current_period, {numerator} AS n, {denom} AS d FROM population GROUP BY 1
), value AS (SELECT current_period, {metric} AS v FROM totals GROUP BY 1)
SELECT (max(v) FILTER (WHERE current_period) - max(v) FILTER (WHERE NOT current_period))
       / NULLIF(ABS(max(v) FILTER (WHERE NOT current_period)), 0) AS "Δ previous period" FROM value"""
    series = common + f""", buckets AS (
    SELECT date_bin(make_interval(secs => greatest(60, ceil(extract(epoch FROM hi-lo)/50))), ordered_at, lo) AS time,
           {numerator} AS n, {denom} AS d FROM population CROSS JOIN b WHERE current_period GROUP BY 1
)
SELECT time, {rolling} AS "{label}" FROM buckets WINDOW w AS (ORDER BY time) ORDER BY time"""
    return [query(series, fmt="time_series"), query(previous, "B")]


ORDERS = "COUNT(*)::numeric"
VALUE = "SUM(order_value)::numeric"
DELIVERED = "COUNT(*) FILTER (WHERE delivery_status = 'DELIVERED')::numeric"
LATE = "COUNT(*) FILTER (WHERE delivery_status = 'DELIVERED' AND is_late)::numeric"
LATE_KNOWN = "COUNT(*) FILTER (WHERE delivery_status = 'DELIVERED' AND is_late IS NOT NULL)::numeric"
HOURS = "SUM(delivery_hours) FILTER (WHERE delivery_status = 'DELIVERED')::numeric"
HOURS_N = "COUNT(delivery_hours) FILTER (WHERE delivery_status = 'DELIVERED')::numeric"
RETURNED = "COUNT(*) FILTER (WHERE return_count > 0)::numeric"


def stat(d, title, col, targets, unit, color, description, *, style=None, decimals=None):
    settings = field(unit, color, **({"decimals": decimals} if decimals is not None else {}))
    if style:
        settings.update({"color": {"mode": "thresholds"}, "thresholds": style})
    d.add(title, "stat", col * 6, 6, 4, targets=targets, defaults=settings, description=description,
          overrides=[match("Δ previous period", unit="percentunit", decimals=1,
                           color={"mode": "fixed", "fixedColor": "text"})],
          options={"reduceOptions": {"values": False, "calcs": ["last"], "fields": ""},
                   "orientation": "horizontal", "textMode": "value_and_name", "colorMode": "value",
                   "graphMode": "area", "justifyMode": "auto", "wideLayout": True,
                   "text": {"titleSize": 11, "valueSize": 24}})


def variable(name, label, statement=None, *, options=None, all_value=True, current=None):
    def entry(value):
        return {"text": value[0], "value": value[1], "selected": value[1] == current}
    base = {"name": name, "label": label, "hide": 0, "multi": False, "skipUrlSync": False,
            "includeAll": all_value, "current": {"text": current or "All", "value": current or "$__all", "selected": True}}
    if all_value:
        # Grafana passes a custom All value through without SQL interpolation.
        base["allValue"] = "'__all'"
    if statement:
        return {**base, "type": "query", "datasource": SOURCE, "definition": statement, "query": statement,
                "refresh": 1, "sort": 1, "options": []}
    return {**base, "type": "custom", "query": ",".join(f"{label} : {value}" for label, value in options),
            "options": ([entry(("All", "$__all"))] if all_value else []) + [entry(option) for option in options]}


def predictive_panels(d):
    d.row("Predictive Delivery Analytics")
    d.add("Model scope", "text", 0, 24, 3, options={
        "mode": "markdown",
        "content": "**Experimental scores** · Historical validation only. The app promises seven days on every order. "
                   "Risk bands use the full historical validation cohort. Operational ranking remains unverified.",
    })
    d.y += 3
    scope = f"""WITH orders AS (
    SELECT o.*, p.model_version, p.risk_level, p.delay_probability, p.prediction_timestamp,
           p.promised_at, p.amount, p.prediction_status
    FROM ({COHORT}) o LEFT JOIN analytics.delivery_predictions p USING(order_id)
    WHERE o.source_system='operational'
)"""
    cards = [
        ("Total Scored Orders", "count(delay_probability)", "locale", TEAL),
        ("High Risk Orders", "count(*) FILTER (WHERE risk_level='HIGH')", "locale", RED),
        ("Average Delay Probability", "avg(delay_probability)", "percentunit", BLUE),
        ("Prediction Coverage", "count(delay_probability)::float / nullif(count(*),0)", "percentunit", PURPLE),
        ("Model Version", "(array_agg(model_version ORDER BY prediction_timestamp DESC NULLS LAST))[1]", "string", BLUE),
        ("Last Prediction Time", "extract(epoch FROM max(prediction_timestamp))*1000", "dateTimeAsLocal", TEAL),
    ]
    for i, (title, expression, unit, color) in enumerate(cards):
        d.add(title, "stat", i * 4, 4, 4,
              targets=[query(f'{scope} SELECT {expression} AS "Value" FROM orders HAVING count(*) > 0')],
              defaults=field(unit, color, decimals=1 if unit == "percentunit" else 0),
              options={"reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": "/^Value$/"},
                       "textMode": "value", "graphMode": "none", "colorMode": "value", "justifyMode": "center"},
              description="Operational orders by creation date. Coverage includes unscored orders. Version is the latest used in this selection. Historical validation only.")
    d.y += 4
    levels = [("LOW", GREEN), ("MEDIUM", ORANGE), ("HIGH", RED)]
    counts = ", ".join(f"""count(*) FILTER (WHERE risk_level='{label}') AS "{label}" """ for label, _ in levels)
    d.bars("Risk Level Distribution", 0, 10, f"""{scope}
SELECT 'Scored' AS "Orders", {counts} FROM orders WHERE delay_probability IS NOT NULL GROUP BY 1""",
           "Orders", colors=levels, stacked=True, h=8)
    d.line("Predicted Delay Risk Over Time", 10, 14, f"""{scope}
SELECT $__timeGroupAlias(ordered_at,$__interval), avg(delay_probability) AS "Predicted risk"
FROM orders WHERE delay_probability IS NOT NULL GROUP BY 1 ORDER BY 1""",
           "percentunit", lines=[("Predicted risk", BLUE)],
           description="Average initial probability by order creation time. Calculated after Silver and Gold publication.")
    d.panels[-1]["fieldConfig"]["defaults"]["custom"]["showPoints"] = "always"
    d.y += 8
    d.bars("High Risk Orders by City", 0, 12, f"""{scope}
SELECT city AS "City", count(*) AS "HIGH" FROM orders WHERE risk_level='HIGH' AND city IS NOT NULL
GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 10""", "City", colors=[("HIGH", RED)], h=8)
    d.bars("High Risk Orders by Product Category", 12, 12, f"""{scope}
SELECT category AS "Category", count(*) AS "HIGH" FROM orders CROSS JOIN LATERAL unnest(categories) category
WHERE risk_level='HIGH' AND ('__all' IN (${{category:sqlstring}}) OR category IN (${{category:sqlstring}}))
GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 10""", "Category", colors=[("HIGH", RED)], h=8,
           description="An order may appear once in each of its categories.")
    d.y += 8
    d.table("Predicted vs Observed Delays", 0, 14, f"""{scope}
SELECT model_version AS "Version", CASE WHEN is_simulated THEN 'Simulated' WHEN NOT is_simulated
       THEN 'Non-simulated' ELSE 'Unknown' END AS "Origin", count(*) AS "Delivered",
       avg(delay_probability) AS "Predicted", avg((delivered_at>promised_at)::int) AS "Observed",
       avg(power(delay_probability - (delivered_at>promised_at)::int,2)) AS "Brier"
FROM orders WHERE delivery_status='DELIVERED' AND delivered_at>prediction_timestamp
GROUP BY 1,2 ORDER BY 1 DESC,2""", h=7,
            overrides=[match("Predicted", unit="percentunit", decimals=1),
                       match("Observed", unit="percentunit", decimals=1), match("Brier", decimals=3)],
            description="Only scores computed before actual delivery. Observed delay is measured against the original promise.")
    d.table("Model Monitoring", 14, 10, """
SELECT m.label AS "Check", m.result AS "Latest result"
FROM analytics.pipeline_health h CROSS JOIN LATERAL (VALUES
  (1,'Model artifact',CASE WHEN checked_at < now()-interval '15 min' THEN 'Stale' ELSE status END),
  (2,'Last scoring run',details->>'last_scoring_status'),
  (3,'Pending',details->>'pending'),
  (4,'Missing creation events',details->>'missing_snapshot'),
  (5,'Missing feature values',details->>'missing_values'),
  (6,'Incompatible inputs',details->>'incompatible'),
  (7,'Unknown categories',details->>'unknown_category'),
  (8,'Unknown cities',details->>'unknown_city'),
  (9,'Last check (UTC)',to_char(checked_at AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI'))
) m(position,label,result) WHERE h.component='delivery_model' ORDER BY m.position""", h=7,
            description="Global monitoring checks. Categories are descriptive only. A missing CDC insert prevents scoring.")
    d.y += 7
    mapping = {name: {"text": name, "color": color, "index": i} for i, (name, color) in enumerate(levels)}
    d.table("Orders Requiring Attention", 0, 24, f"""{scope}
SELECT source_id AS "Order ID", city AS "City", array_to_string(categories, ', ') AS "Product Category",
       amount AS "Order Amount (USD)", promised_at AS "Promised Delivery Time",
       delay_probability AS "Delay Probability", risk_level AS "Risk Level", prediction_timestamp AS "Prediction Time"
FROM orders WHERE {ACTIVE} AND delay_probability IS NOT NULL
ORDER BY delay_probability DESC, promised_at, order_id LIMIT 100""",
            overrides=[match("Delay Probability", unit="percentunit", decimals=2),
                       match("Order Amount (USD)", decimals=2),
                       match("Risk Level", mappings=[{"type": "value", "options": mapping}],
                             **{"custom.cellOptions": {"type": "color-text"}})],
            description="Active deliveries ranked by their initial score. The application uses a fixed seven-day promise. Operational ranking is unvalidated.")
    d.y += 8



def make_dashboard():
    d = Dashboard()
    d.row("Executive Overview")
    low_good = thresholds((None, GREEN), (.10, ORANGE), (.15, RED))
    metrics = [
        ("Total Orders", "Orders", ORDERS, None, "locale", TEAL, "Unique order IDs in the selected order-date cohort. Includes cancelled orders."),
        ("Total Order Value · $currency", "Order value", VALUE, None, "locale", BLUE, "Gross order amount in the selected currency, including cancelled orders. Accounting revenue and refunds are unavailable."),
        ("Delivered Orders", "Delivered", DELIVERED, None, "locale", GREEN, "Orders whose latest delivery is marked delivered."),
        ("Active Deliveries", "Active", f"COUNT(*) FILTER (WHERE {ACTIVE})::numeric", None, "locale", PURPLE, "Latest active delivery status among orders created in the selected period."),
        ("Late Delivery Rate", "Late rate", LATE, LATE_KNOWN, "percentunit", ORANGE, "Late delivered orders divided by delivered orders with a known timeliness flag."),
        ("Average Delivery Time", "Mean", HOURS, HOURS_N, "suffix: h", BLUE, "Mean elapsed hours for delivered orders with known durations. Historical data is recorded in whole days."),
        ("Return Rate", "Return rate", RETURNED, ORDERS, "percentunit", PURPLE, "Orders with one or more return requests divided by orders in the selected order-date cohort."),
    ]
    for index, (title, label, n, denom, unit, color, desc) in enumerate(metrics):
        if index == 4:
            d.y += 4
        stat(d, title, index % 4, metric_queries(label, n, denom), unit, color, desc,
             style=low_good if index == 4 else None, decimals=2 if index == 1 else 0 if index in (0, 2, 3) else 1)
    stat(d, "Orders Per Minute", 3, [query(LIVE_BOUNDS + """
SELECT count(live.order_id)*60.0/extract(epoch FROM z-a) AS "Orders/min"
FROM scope LEFT JOIN live ON ordered_at >= a AND ordered_at < z
WHERE a < z AND EXISTS (SELECT FROM live) GROUP BY a,z"""), query(LIVE_BOUNDS + """
SELECT (count(*) FILTER (WHERE ordered_at >= a AND ordered_at < z) -
        count(*) FILTER (WHERE ordered_at >= a-(z-a) AND ordered_at < a))::numeric /
       NULLIF(count(*) FILTER (WHERE ordered_at >= a-(z-a) AND ordered_at < a),0) AS "Δ previous period"
FROM scope CROSS JOIN live WHERE a < z""", "B")], "locale", TEAL,
         "Operational orders per elapsed minute, over up to 15 minutes ending at the last successful publication. Comparison uses the preceding window of equal length.", decimals=2)
    d.y += 4

    d.row("Business Analytics")
    d.line("Orders Over Time", 0, 12, f"SELECT $__timeGroupAlias(ordered_at,$__interval), COUNT(*) AS \"Orders\" FROM ({COHORT}) o GROUP BY 1 ORDER BY 1", description="Order creation date in UTC. Period follows the dashboard time picker.")
    d.line("Order Value Over Time · $currency", 12, 12,
           f"SELECT $__timeGroupAlias(ordered_at,$__interval), SUM(order_value)::double precision AS \"Order value\" FROM ({COHORT}) o GROUP BY 1 ORDER BY 1",
           description="Gross order value in the selected currency.", lines=[("Order value", BLUE)])
    d.y += 8
    d.bars("Orders by Product Category", 0, 8, f"""SELECT category AS "Category", count(*) AS "Orders"
FROM ({COHORT}) o CROSS JOIN LATERAL unnest(categories) category
WHERE '__all' IN (${{category:sqlstring}}) OR category IN (${{category:sqlstring}})
GROUP BY category ORDER BY count(*) DESC, category LIMIT 10""", "Category",
           description="A multi-category order contributes once per category. Categories do not add up to total orders.")
    d.bars("Orders by City", 8, 8, f'''SELECT city AS "City", COUNT(*) AS "Orders" FROM ({COHORT}) o WHERE city IS NOT NULL GROUP BY city ORDER BY count(*) DESC, city LIMIT 10''', "City")
    d.add("Order Status Distribution", "piechart", 16, 8, 9, targets=[query(f'''SELECT order_status AS "Status", COUNT(*) AS "Orders" FROM ({COHORT}) o WHERE order_status IS NOT NULL GROUP BY order_status ORDER BY count(*) DESC, order_status''')],
          defaults={**field(), "color": {"mode": "palette-classic"}},
          options={"pieType": "donut", "displayLabels": ["percent"],
                   "reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": "/^Orders$/", "limit": 20},
                   "tooltip": {"mode": "single"}, "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True}},
          description="Order status is captured by the operational application. Historical records contain a delivery status.")
    d.y += 9

    d.row("Delivery Performance")
    d.add("Delivery Success Rate", "stat", 0, 6, 7,
          targets=metric_queries("Success rate", DELIVERED, f"COUNT(*) FILTER (WHERE {COMPLETED})::numeric"),
          defaults=field("percentunit", **{"color": {"mode": "thresholds"}, "thresholds": thresholds((None, RED), (.85, ORANGE), (.95, GREEN)), "decimals": 1}),
          overrides=[match("Δ previous period", decimals=1, color={"mode":"fixed","fixedColor":"text"})],
          options={"reduceOptions": {"values": False, "calcs": ["last"], "fields": ""}, "textMode": "value_and_name", "colorMode": "value", "graphMode": "area"},
          description="Delivered divided by delivered, failed and returned deliveries. In-progress and cancelled deliveries are outside the denominator.")
    d.bars("On-Time vs Late Deliveries", 6, 9, f'''SELECT 'Delivered' AS "Outcome", COUNT(*) FILTER (WHERE NOT is_late) AS "On time", COUNT(*) FILTER (WHERE is_late) AS "Late" FROM ({COHORT}) o WHERE delivery_status='DELIVERED' AND is_late IS NOT NULL GROUP BY 1''', "Outcome",
           colors=[("On time", GREEN), ("Late", ORANGE)], stacked=True, h=7,
           description="Delivered orders with a verified timing flag.")
    d.line("Average Delivery Time Over Time", 15, 9,
           f'''SELECT $__timeGroupAlias(ordered_at,$__interval), AVG(delivery_hours) AS "Average" FROM ({COHORT}) o WHERE delivery_status='DELIVERED' AND delivery_hours IS NOT NULL GROUP BY 1 ORDER BY 1''', "suffix: h", h=7,
           description="Mean elapsed delivery time grouped by order creation date.")
    d.y += 7
    d.table("Carrier Performance Comparison", 0, 12, f'''SELECT carrier AS "Carrier", count(*) AS "Deliveries",
COUNT(*) FILTER (WHERE delivery_status='DELIVERED') AS "Delivered",
(COUNT(*) FILTER (WHERE delivery_status='DELIVERED' AND is_late))::float / NULLIF(COUNT(*) FILTER (WHERE delivery_status='DELIVERED' AND is_late IS NOT NULL),0) AS "Late rate",
AVG(delivery_hours) FILTER (WHERE delivery_status='DELIVERED') AS "Average hours"
FROM ({COHORT}) o WHERE carrier IS NOT NULL GROUP BY carrier ORDER BY count(*) DESC, carrier LIMIT 15''',
            overrides=[match("Late rate", unit="percentunit", decimals=1, thresholds=low_good, custom={"cellOptions":{"type":"color-text"}}), match("Average hours", unit="suffix: h", decimals=1)])
    d.bars("Active Deliveries by Status", 12, 12, f'''SELECT delivery_status AS "Status", COUNT(*) AS "Active" FROM ({COHORT}) o WHERE {ACTIVE} GROUP BY delivery_status ORDER BY count(*) DESC, delivery_status''', "Status", h=8, colors=[("Active", ORANGE)])
    d.y += 8
    d.table("Overdue Deliveries", 0, 24, f'''SELECT order_reference AS "Order", city AS "City", carrier AS "Carrier", delivery_status AS "Status",
due_at AS "Promised at", extract(epoch FROM now()-due_at)/3600 AS "Hours overdue"
FROM ({COHORT}) o WHERE source_system='operational' AND {ACTIVE} AND due_at < now()
ORDER BY due_at, order_id LIMIT 100''', h=7, panel_id=40,
            overrides=[match("Hours overdue", unit="suffix: h", decimals=1, thresholds=thresholds((None, ORANGE), (24, RED)), custom={"cellOptions":{"type":"color-text"}})],
            description="Operational deliveries still active after their promised deadline. The selected period applies to order creation.")
    d.y += 7

    d.row("Real-Time Streaming · Published Snapshots")
    d.line("Orders Per Minute", 0, 15, LIVE_BOUNDS + '''
SELECT minute AS time, COUNT(live.order_id)::double precision AS "Orders/min"
FROM scope CROSS JOIN LATERAL generate_series(date_trunc('minute',a), date_trunc('minute',z) - interval '1 minute', interval '1 minute') minute
LEFT JOIN live ON live.ordered_at >= greatest(a,minute) AND live.ordered_at < minute + interval '1 minute'
WHERE EXISTS (SELECT FROM live) AND minute >= a GROUP BY minute ORDER BY minute''', h=7,
           description="Completed minute buckets before the most recent successful publication, capped at the last 15 minutes. Zero indicates an observed empty minute.")
    d.table("Publication & Latency", 15, 9, f'''WITH live AS ({LIVE}), lag AS (
 SELECT percentile_cont(.5) WITHIN GROUP (ORDER BY extract(epoch FROM e.processed_at-e.event_at)) AS seconds
 FROM analytics.dashboard_delivery_events e JOIN live USING(order_id)
 WHERE $__timeFilter(e.event_at) AND e.processed_at >= e.event_at
)
SELECT checked_at AS "Last publication", extract(epoch FROM now()-checked_at) AS "Age since publication", seconds AS "Median delivery CDC latency",
       coalesce((SELECT (details->>'schedule_minutes')::int FROM analytics.pipeline_health WHERE component='alert_config'),5) AS "Scheduled interval (min)"
FROM analytics.pipeline_health CROSS JOIN lag WHERE component='analytics_sync' AND status='healthy' ''', h=7,
            overrides=[match("Age since publication", unit="s", decimals=0), match("Median delivery CDC latency", unit="s", decimals=1)],
            description="Grafana refreshes every 30 seconds. Airflow is configured to schedule Gold synchronization every five minutes by default. Actual publication depends on job completion. Latency covers PostgreSQL delivery event time to Spark processing.")
    d.y += 7
    d.line("Incoming Orders Over Time", 0, 12, f'''SELECT $__timeGroupAlias(ordered_at,$__interval), count(*) AS "Incoming orders" FROM ({COHORT}) o WHERE source_system='operational' GROUP BY 1 ORDER BY 1''', h=8,
           description="Operational order creation over the whole selected period, published through Gold.")
    d.line("Delivery Status Updates", 12, 12, f'''WITH live AS ({LIVE})
SELECT $__timeGroupAlias(e.event_at,$__interval), e.delivery_status AS metric, count(*) AS value
FROM analytics.dashboard_delivery_events e JOIN live USING (order_id)
WHERE $__timeFilter(e.event_at) AND e.delivery_status IS NOT NULL AND e.delivery_status IS DISTINCT FROM e.previous_status
GROUP BY 1,2 ORDER BY 1,2''', h=8,
           description="Unique operational delivery transition events by event time. Order dimensions use the latest published record.")
    d.y += 8
    d.table("Latest Order Events", 0, 24, f'''SELECT observed_at AS "Observed at", order_reference AS "Order", order_status AS "Latest order status",
  delivery_status AS "Latest delivery", city AS "City", is_simulated AS "Simulated"
FROM ({LIVE}) o WHERE $__timeFilter(observed_at) ORDER BY observed_at DESC NULLS LAST, order_id LIMIT 25''', h=7,
            description="Latest observed CDC update for each operational order. A single order appears once, including after a replay.")
    d.y += 7

    d.row("Returns Analysis")
    stat(d, "Total Returns", 0, metric_queries("Return requests", "SUM(return_count)::numeric", None), "locale", PURPLE,
         "Return requests for orders created in the selected period, including historical requests without a request timestamp.", decimals=0)
    stat(d, "Return Rate", 1, metric_queries("Return rate", RETURNED, ORDERS), "percentunit", PURPLE,
         "Share of orders with at least one return request. Multiple requests on an order count once in this rate.", decimals=1)
    d.line("Returns Over Time", 12, 12, f'''SELECT $__timeGroupAlias(ordered_at,$__interval), SUM(return_count) AS "Return requests" FROM ({COHORT}) o GROUP BY 1 ORDER BY 1''', h=8,
           description="Grouped by order creation date. Historical return request timestamps are unavailable.", lines=[("Return requests", PURPLE)])
    d.bars("Return Reasons", 0, 12, f'''SELECT reason AS "Reason", COUNT(*) AS "Requests" FROM ({COHORT}) o CROSS JOIN LATERAL unnest(return_reasons) reason WHERE reason <> '' GROUP BY reason ORDER BY count(*) DESC, reason LIMIT 12''', "Reason", h=8, colors=[("Requests", PURPLE)],
           description="Only recorded reasons are grouped. A request without a reason still contributes to the total.")
    d.y += 8
    d.bars("Returns by Product Category", 0, 24, f'''SELECT category AS "Category", SUM(o.return_count) AS "Requests" FROM ({COHORT}) o CROSS JOIN LATERAL unnest(categories) category WHERE return_count > 0 AND ('__all' IN (${{category:sqlstring}}) OR category IN (${{category:sqlstring}})) GROUP BY category ORDER BY sum(o.return_count) DESC, category LIMIT 12''', "Category", h=7, colors=[("Requests", PURPLE)],
           description="Return requests attributed to the order’s categories. One request may appear in multiple categories because return items are unavailable.")
    d.y += 7

    predictive_panels(d)
    d.row("Data Pipeline Health")
    health_colors = {"Healthy": GREEN, "Active": GREEN, "Passed": GREEN, "Idle": ORANGE,
                     "Stale": ORANGE, "Unknown": "#A7B3C5", "Unavailable": RED, "Failed": RED}
    health_mappings = {label: {"text": label, "color": color, "index": index}
                       for index, (label, color) in enumerate(health_colors.items())}
    d.table("Service Checks & Freshness", 0, 24, '''WITH components(position,component,label) AS (VALUES
 (1,'postgres','PostgreSQL'),(2,'debezium','Debezium'),(3,'kafka','Kafka'),(4,'spark_streaming_status','Spark Structured Streaming'),
 (5,'minio','MinIO'),(6,'airflow','Airflow'),(7,'data_quality','Data Quality'),(8,'analytics_sync','Data Freshness'),(9,'reconciliation','Reconciliation'))
SELECT c.label AS "Component", CASE WHEN h.checked_at IS NULL THEN 'Unknown' WHEN h.checked_at < now()-interval '15 minutes' THEN 'Stale'
ELSE initcap(replace(h.status,'_',' ')) END AS "Status", h.checked_at AS "Checked at", extract(epoch FROM now()-h.checked_at) AS "Age",
CASE WHEN c.component IN ('data_quality','reconciliation') THEN h.data_quality_failures END AS "Reported failures"
FROM components c LEFT JOIN analytics.pipeline_health h USING(component) ORDER BY position''', h=9, panel_id=41,
            overrides=[match("Age", unit="s", decimals=0, thresholds=thresholds((None, GREEN), (600, ORANGE), (900, RED)), custom={"cellOptions":{"type":"color-text"}}),
                       match("Status", mappings=[{"type":"value","options": health_mappings}], custom={"cellOptions":{"type":"color-text"}})],
            description="Latest checks published by Airflow. A check older than 15 minutes is stale. Unknown means there is no verified status. Independent of business filters.")

    variables = [
        variable("source", "Data source", options=[("Historical","historical"),("Operational","operational")]),
        variable("currency", "Currency", "SELECT currency FROM analytics.dashboard_orders WHERE currency IS NOT NULL UNION SELECT 'USD' ORDER BY 1", all_value=False, current="USD"),
        variable("category", "Product category", "SELECT DISTINCT unnest(categories) AS category FROM analytics.dashboard_orders ORDER BY 1"),
        variable("city", "City", "SELECT DISTINCT city FROM analytics.dashboard_orders WHERE city IS NOT NULL ORDER BY city"),
        variable("order_status", "Order status", "SELECT DISTINCT order_status FROM analytics.dashboard_orders WHERE order_status IS NOT NULL ORDER BY order_status"),
        variable("carrier", "Carrier", "SELECT DISTINCT carrier FROM analytics.dashboard_orders WHERE carrier IS NOT NULL ORDER BY carrier"),
        variable("origin", "Origin", options=[("Simulated","true"),("Non-simulated operational","false")]),
    ]
    return {"id": None, "uid": "ecommerce-delivery-analytics", "title": "E-commerce Delivery Analytics",
            "description": "Order cohorts, delivery performance and CDC health from PostgreSQL Analytics. Monetary amounts represent gross order value.",
            "tags": ["e-commerce", "delivery", "lakehouse"], "timezone": "utc", "editable": False,
            "schemaVersion": 40, "version": 2, "style": "dark", "graphTooltip": 1, "refresh": "30s",
            "time": {"from": "now-90d", "to": "now"}, "timepicker": {"refresh_intervals": ["30s", "1m", "5m", "15m"]},
            "templating": {"list": variables}, "panels": d.panels, "annotations": {"list": []}}


if __name__ == "__main__":
    output = Path(__file__).resolve().parents[1] / "grafana/dashboards/ecommerce_analytics.json"
    output.write_text(json.dumps(make_dashboard(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
