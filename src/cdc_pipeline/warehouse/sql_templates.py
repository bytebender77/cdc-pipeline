"""SQL shared by both warehouses (docs/INTERFACES.md §4.16).

A template names tables as `{table_name}` and parameters as `@name`. It must never contain `@` or
braces inside a string literal. The monitoring and housekeeping templates are at the end.
"""

from __future__ import annotations

import re
from collections.abc import Callable

from cdc_pipeline.warehouse.schema import TABLES

_PARAM = re.compile(r"@([A-Za-z_]\w*)")


def render(template: str, qualify: Callable[[str], str]) -> str:
    """Replace every `{table}`; any other placeholder raises KeyError."""
    return template.format_map({name: qualify(name) for name in TABLES})


def param_names(sql: str) -> set[str]:
    return set(_PARAM.findall(sql))


def select_batch_rows(table: str) -> str:
    """For the raw, staging and quarantine tables: one batch in Kafka order."""
    return (
        f"SELECT * FROM {{{table}}} WHERE batch_id = @batch_id "
        "ORDER BY kafka_topic, kafka_partition, kafka_offset"
    )


# Point-in-time keys (DESIGN §10.2): the dimension version valid when the order was placed.
# They also re-point a fact whose key is no longer the right version, so late data heals itself.
RESOLVE_CUSTOMER_SK = """
UPDATE {fact_orders} AS f
SET customer_sk = d.customer_sk
FROM {dim_customer_scd2} AS d
WHERE d.customer_id = f.customer_id
  AND d.valid_from <= f.order_placed_at
  AND f.order_placed_at < d.valid_to
  AND (f.customer_sk IS NULL OR f.customer_sk <> d.customer_sk)
"""

RESOLVE_PRODUCT_SK = """
UPDATE {fact_orders} AS f
SET product_sk = p.product_sk,
    unit_price = p.price,
    order_amount = f.quantity * p.price
FROM {dim_product_scd2} AS p
WHERE p.product_id = f.product_id
  AND p.valid_from <= f.order_placed_at
  AND f.order_placed_at < p.valid_to
  AND (f.product_sk IS NULL OR f.product_sk <> p.product_sk
       OR f.order_amount IS NULL OR f.order_amount <> f.quantity * p.price)
"""

# Runs inside the publish transaction; the status filter makes a second run change nothing.
MARK_PUBLISHED = """
UPDATE {batch_metadata}
SET status = 'PUBLISHED', published_at = @now, updated_at = @now,
    events_applied = @events_applied, events_noop = @events_noop
WHERE batch_id = @batch_id AND status = 'AUDITED'
"""

# Full rebuild of the mart (DESIGN §10.3). Column order is that of the mart table.
MART_REVENUE_SELECT = """
SELECT
  CAST(f.order_placed_at AS DATE),
  COALESCE(c.tier, 'unknown'),
  COUNT(*),
  SUM(f.quantity),
  COALESCE(SUM(f.order_amount), 0),
  SUM(CASE WHEN f.order_amount IS NULL THEN 1 ELSE 0 END),
  @built_at,
  @batch_id
FROM {fact_orders} AS f
LEFT JOIN {dim_customer_scd2} AS c ON c.customer_sk = f.customer_sk
WHERE f.is_deleted = FALSE
  AND f.status IN ('paid', 'shipped')
GROUP BY 1, 2
"""

AUDIT_RECONCILIATION = """
SELECT
  (SELECT COUNT(*) FROM {raw_cdc_events} WHERE batch_id = @batch_id) AS raw_count,
  (SELECT COUNT(*) FROM {stg_customers} WHERE batch_id = @batch_id)
  + (SELECT COUNT(*) FROM {stg_products} WHERE batch_id = @batch_id)
  + (SELECT COUNT(*) FROM {stg_orders} WHERE batch_id = @batch_id) AS staged_count,
  (SELECT COUNT(*) FROM {quarantine_events} WHERE batch_id = @batch_id) AS quarantined_count
"""

AUDIT_DUPLICATE_OFFSETS = """
SELECT COUNT(*) AS violations FROM (
  SELECT kafka_topic, kafka_partition, kafka_offset FROM (
    SELECT kafka_topic, kafka_partition, kafka_offset
    FROM {stg_customers} WHERE batch_id = @batch_id
    UNION ALL
    SELECT kafka_topic, kafka_partition, kafka_offset
    FROM {stg_products} WHERE batch_id = @batch_id
    UNION ALL
    SELECT kafka_topic, kafka_partition, kafka_offset
    FROM {stg_orders} WHERE batch_id = @batch_id
    UNION ALL
    SELECT kafka_topic, kafka_partition, kafka_offset
    FROM {quarantine_events} WHERE batch_id = @batch_id
  ) AS u
  GROUP BY kafka_topic, kafka_partition, kafka_offset
  HAVING COUNT(*) > 1
) AS d
"""

AUDIT_ORPHAN_ORDERS = """
SELECT COUNT(*) AS violations
FROM {stg_orders} AS o
WHERE o.batch_id = @batch_id
  AND o.source_op <> 'd'
  AND (
    (NOT EXISTS (SELECT 1 FROM {dim_customer_scd2} AS c WHERE c.customer_id = o.customer_id)
     AND NOT EXISTS (SELECT 1 FROM {stg_customers} AS sc
                     WHERE sc.batch_id = @batch_id AND sc.customer_id = o.customer_id))
    OR
    (NOT EXISTS (SELECT 1 FROM {dim_product_scd2} AS p WHERE p.product_id = o.product_id)
     AND NOT EXISTS (SELECT 1 FROM {stg_products} AS sp
                     WHERE sp.batch_id = @batch_id AND sp.product_id = o.product_id))
  )
"""

# Monitoring (DESIGN §8.3). @cutoff is now minus UNRESOLVED_KEY_GRACE_MINUTES.
MONITOR_UNRESOLVED_KEYS = """
SELECT COUNT(*) AS violations FROM {fact_orders}
WHERE is_deleted = FALSE
  AND (customer_sk IS NULL OR product_sk IS NULL)
  AND order_placed_at < @cutoff
"""

# @since is now minus 24 hours.
MONITOR_QUARANTINE_24H = """
SELECT COALESCE(SUM(events_staged), 0) AS staged,
       COALESCE(SUM(events_quarantined), 0) AS quarantined
FROM {batch_metadata}
WHERE status = 'COMMITTED' AND started_at >= @since
"""

# `{stg_table}` is replaced by the purge code with `{stg_customers}` and so on before render.
# @cutoff is now minus the retention. Only batches that are over are purged.
PURGE_STAGING_TEMPLATE = """
DELETE FROM {stg_table}
WHERE staged_at < @cutoff
  AND batch_id IN (SELECT batch_id FROM {batch_metadata}
                   WHERE status IN ('COMMITTED', 'BLOCKED', 'ABANDONED'))
"""
