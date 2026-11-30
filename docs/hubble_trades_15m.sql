-- Hubble (BigQuery public dataset crypto-stellar.crypto_stellar) → 15-minute trade
-- aggregations in the exact Horizon 30 format, for pairs Horizon no longer has history for.
--
-- Reproduces stellar-horizon v30.0.1 trade aggregation:
--   * canonical orientation: base = the pair's base asset; trades selling the counter asset are
--     reversed (volumes swapped, offer price n/d inverted)
--   * price = offer price for orderbook trades, bought/sold for liquidity pool trades
--   * pool trades with rounding_slippage >= 1000 bps are excluded;
--   * bucket = floor(ms/900000)*900000; open/close by (history_operation_id, order);
--     high/low by exact n/d with the later trade winning ties;
--   * volumes are integer stroops (Hubble stores float amounts, hence ROUND(x*1e7)).
-- Validated bucket-by-bucket against Horizon on the 2025-10-18..2026-11 overlap:
--   MTLRECT-EURMTL 4351/4351 identical, MTL-EURMTL 11561/11565 (the 4 = tie-break, fixed below).
--
-- Usage (needs gcloud auth + a GCP project; the free 1 TiB/month covers it easily — ~5 GB):
--   bq query --use_legacy_sql=false --format=json --max_rows=1000000 \\
--     "$(cat docs/hubble_trades_15m.sql)" > rows.json
--   mtlhistory trades-import --file rows.json --source hubble
--
-- Asset ids come from crypto_stellar.history_assets (asset_issuer = <issuer>):
--   MTL      -5891889145369770466   MTLRECT 5830850237915112249   EURMTL -5923547919326588642
--   Filter by asset ids: clustering prunes the scan 100x compared to asset codes.
-- The range ends at 2025-11-01: later months are covered by Horizon (identical by validation).

 WITH trades AS (
   SELECT history_operation_id, `order`,
     DIV(UNIX_MILLIS(closed_at), 900000) * 900000 AS bucket,
     IF(selling_asset_id IN (-5891889145369770466, 5830850237915112249), selling_asset_id, buying_asset_id) AS pair_base_id,
     (selling_asset_id IN (-5891889145369770466, 5830850237915112249)) AS base_sold,
     CAST(ROUND(selling_amount * 1e7) AS INT64) AS sell_s,
     CAST(ROUND(buying_amount * 1e7) AS INT64) AS buy_s,
     price_n, price_d
   FROM `crypto-stellar.crypto_stellar.history_trades`
   WHERE ledger_closed_at >= '2021-07-01' AND ledger_closed_at < '2025-11-01'
     AND ((selling_asset_id IN (-5891889145369770466, 5830850237915112249) AND buying_asset_id = -5923547919326588642)
       OR (selling_asset_id = -5923547919326588642 AND buying_asset_id IN (-5891889145369770466, 5830850237915112249)))
     AND COALESCE(rounding_slippage, 0) < 1000
 ), oriented AS (
   SELECT bucket, pair_base_id, history_operation_id, `order`,
     IF(base_sold, sell_s, buy_s) AS base_s, IF(base_sold, buy_s, sell_s) AS counter_s,
     IF(base_sold, price_n, price_d) AS n, IF(base_sold, price_d, price_n) AS d
   FROM trades
 ), priced AS (
   SELECT *, CAST(n AS BIGNUMERIC) / CAST(d AS BIGNUMERIC) AS price FROM oriented
 )
 SELECT CASE pair_base_id WHEN -5891889145369770466 THEN 'MTL-EURMTL' ELSE 'MTLRECT-EURMTL' END AS pair,
   CAST(bucket AS STRING) AS bucket,
   CAST(COUNT(*) AS STRING) AS trade_count,
   CAST(SUM(base_s) AS STRING) AS base_volume,
   CAST(SUM(counter_s) AS STRING) AS counter_volume,
   CAST(ARRAY_AGG(n ORDER BY price DESC, history_operation_id DESC, `order` DESC LIMIT 1)[OFFSET(0)] AS STRING) AS high_n,
   CAST(ARRAY_AGG(d ORDER BY price DESC, history_operation_id DESC, `order` DESC LIMIT 1)[OFFSET(0)] AS STRING) AS high_d,
   CAST(ARRAY_AGG(n ORDER BY price ASC, history_operation_id DESC, `order` DESC LIMIT 1)[OFFSET(0)] AS STRING) AS low_n,
   CAST(ARRAY_AGG(d ORDER BY price ASC, history_operation_id DESC, `order` DESC LIMIT 1)[OFFSET(0)] AS STRING) AS low_d,
   CAST(ARRAY_AGG(n ORDER BY history_operation_id ASC, `order` ASC LIMIT 1)[OFFSET(0)] AS STRING) AS open_n,
   CAST(ARRAY_AGG(d ORDER BY history_operation_id ASC, `order` ASC LIMIT 1)[OFFSET(0)] AS STRING) AS open_d,
   CAST(ARRAY_AGG(n ORDER BY history_operation_id DESC, `order` DESC LIMIT 1)[OFFSET(0)] AS STRING) AS close_n,
   CAST(ARRAY_AGG(d ORDER BY history_operation_id DESC, `order` DESC LIMIT 1)[OFFSET(0)] AS STRING) AS close_d
 FROM priced GROUP BY pair_base_id, bucket ORDER BY pair_base_id, bucket
