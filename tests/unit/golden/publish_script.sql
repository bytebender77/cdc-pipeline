BEGIN
  BEGIN TRANSACTION;
  DELETE FROM `proj.ds.dim_customer_scd2` WHERE customer_sk IN (SELECT customer_sk FROM `proj.ds._chg_dim_customer_scd2_b_20261209T101500_3fa9c2`);
  INSERT INTO `proj.ds.dim_customer_scd2` (customer_sk, customer_id, name, email, city, tier, source_updated_at, valid_from, valid_to, is_current, is_deleted, row_hash, source_lsn, source_op, created_batch_id, closed_batch_id, loaded_at) SELECT customer_sk, customer_id, name, email, city, tier, source_updated_at, valid_from, valid_to, is_current, is_deleted, row_hash, source_lsn, source_op, created_batch_id, closed_batch_id, loaded_at FROM `proj.ds._chg_dim_customer_scd2_b_20261209T101500_3fa9c2`;
  DELETE FROM `proj.ds.dim_product_scd2` WHERE product_sk IN (SELECT product_sk FROM `proj.ds._chg_dim_product_scd2_b_20261209T101500_3fa9c2`);
  INSERT INTO `proj.ds.dim_product_scd2` (product_sk, product_id, name, category, price, source_updated_at, valid_from, valid_to, is_current, is_deleted, row_hash, source_lsn, source_op, created_batch_id, closed_batch_id, loaded_at) SELECT product_sk, product_id, name, category, price, source_updated_at, valid_from, valid_to, is_current, is_deleted, row_hash, source_lsn, source_op, created_batch_id, closed_batch_id, loaded_at FROM `proj.ds._chg_dim_product_scd2_b_20261209T101500_3fa9c2`;
  DELETE FROM `proj.ds.fact_orders` WHERE order_id IN (SELECT order_id FROM `proj.ds._chg_fact_orders_b_20261209T101500_3fa9c2`);
  INSERT INTO `proj.ds.fact_orders` (order_id, customer_id, product_id, customer_sk, product_sk, quantity, status, unit_price, order_amount, order_placed_at, order_updated_at, is_deleted, source_lsn, source_op, batch_id, loaded_at) SELECT order_id, customer_id, product_id, customer_sk, product_sk, quantity, status, unit_price, order_amount, order_placed_at, order_updated_at, is_deleted, source_lsn, source_op, batch_id, loaded_at FROM `proj.ds._chg_fact_orders_b_20261209T101500_3fa9c2`;
  DELETE FROM `proj.ds.mart_revenue_by_tier_daily` WHERE TRUE;
  INSERT INTO `proj.ds.mart_revenue_by_tier_daily` (order_date, customer_tier, orders_count, units_sold, revenue, orders_missing_price, built_at, batch_id) SELECT order_date, customer_tier, orders_count, units_sold, revenue, orders_missing_price, built_at, batch_id FROM `proj.ds._chg_mart_revenue_by_tier_daily_b_20261209T101500_3fa9c2`;
  UPDATE `proj.ds.fact_orders` AS f
SET customer_sk = d.customer_sk
FROM `proj.ds.dim_customer_scd2` AS d
WHERE d.customer_id = f.customer_id
  AND d.valid_from <= f.order_placed_at
  AND f.order_placed_at < d.valid_to
  AND (f.customer_sk IS NULL OR f.customer_sk <> d.customer_sk);
  UPDATE `proj.ds.fact_orders` AS f
SET product_sk = p.product_sk,
    unit_price = p.price,
    order_amount = f.quantity * p.price
FROM `proj.ds.dim_product_scd2` AS p
WHERE p.product_id = f.product_id
  AND p.valid_from <= f.order_placed_at
  AND f.order_placed_at < p.valid_to
  AND (f.product_sk IS NULL OR f.product_sk <> p.product_sk
       OR f.order_amount IS NULL OR f.order_amount <> f.quantity * p.price);
  UPDATE `proj.ds.batch_metadata`
SET status = 'PUBLISHED', published_at = @now, updated_at = @now,
    events_applied = @events_applied, events_noop = @events_noop
WHERE batch_id = @batch_id AND status = 'AUDITED';
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM `proj.ds.batch_metadata` WHERE batch_id = @batch_id AND status <> 'PUBLISHED')) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P0_batch_marked';
  END IF;
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM (
  SELECT customer_id FROM `proj.ds.dim_customer_scd2`
  GROUP BY customer_id
  HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
) AS x)) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P1_customer';
  END IF;
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM (
  SELECT product_id FROM `proj.ds.dim_product_scd2`
  GROUP BY product_id
  HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
) AS x)) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P1_product';
  END IF;
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM (
  SELECT valid_from, valid_to, is_current,
         LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from, source_lsn) AS next_from
  FROM `proj.ds.dim_customer_scd2`
) AS x
WHERE valid_from > valid_to
   OR (next_from IS NULL AND (valid_to <> TIMESTAMP '9999-12-31 00:00:00' OR NOT is_current))
   OR (next_from IS NOT NULL AND (valid_to <> next_from OR is_current)))) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P2_customer';
  END IF;
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM (
  SELECT valid_from, valid_to, is_current,
         LEAD(valid_from) OVER (PARTITION BY product_id ORDER BY valid_from, source_lsn) AS next_from
  FROM `proj.ds.dim_product_scd2`
) AS x
WHERE valid_from > valid_to
   OR (next_from IS NULL AND (valid_to <> TIMESTAMP '9999-12-31 00:00:00' OR NOT is_current))
   OR (next_from IS NOT NULL AND (valid_to <> next_from OR is_current)))) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P2_product';
  END IF;
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM (
  SELECT customer_sk FROM `proj.ds.dim_customer_scd2` GROUP BY customer_sk HAVING COUNT(*) > 1
) AS x)) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P3_customer';
  END IF;
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM (
  SELECT product_sk FROM `proj.ds.dim_product_scd2` GROUP BY product_sk HAVING COUNT(*) > 1
) AS x)) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P3_product';
  END IF;
  IF (SELECT violations FROM (SELECT COUNT(*) AS violations FROM (
  SELECT order_id FROM `proj.ds.fact_orders` GROUP BY order_id HAVING COUNT(*) > 1
) AS x)) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P3_orders';
  END IF;
  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
