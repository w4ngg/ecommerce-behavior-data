"""Spark-only analysis of event quality, observed journeys and retention.

All large intermediate tables stay in local Parquet. Returned DataFrames are
aggregates for the notebook's bounded Pandas collector. No R2 writes occur here.
"""

from datetime import date, timedelta
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.eda.silver_inputs import coverage_gaps

ANALYSIS_DEFINITIONS = {
    "ordered_funnel": {
        "unit": "one first-view anchor per (user_id, user_session, product_id)",
        "sequence": "view_at < cart_after_view_at < purchase_after_cart_at < view_at + H",
        "coverage": "continuous selected input from anchor-H through anchor+H",
        "exclusions": [
            "null session",
            "observed multi-user session",
            "incomplete context",
            "ambiguous stage timestamp ties",
        ],
    },
    "cart_outcome": {
        "unit": "one first-cart anchor per (user_id, user_session, product_id)",
        "outcome": "same-key valid purchase strictly after cart and before cart+H",
        "no_purchase_label": "no observed purchase within H; actual basket state is unknown",
    },
    "purchase_context": {
        "unit": "valid purchase events, grouped by timestamp and weighted back to event count",
        "past_window": "[purchase-H, purchase), same user/session/product",
        "interpretation": "absence of observed preceding actions does not identify a Buy Now feature",
    },
    "intent": {
        "population": "Historical Buyers with >=1 valid purchase in [T0-90d,T0)",
        "features": "view/cart/purchase activity in [T0-7d,T0)",
        "outcomes": "separately observed [T0,T0+h), only with complete coverage",
        "interpretation": "segment associations; incremental predictive value needs model ablation",
    },
    "first_observed": {
        "meaning": "first event or purchase visible inside the selected input window",
        "limitations": [
            "not account registration",
            "not verified first-ever purchase",
            "numeric ID bands do not encode known age",
        ],
    },
    "price_association": {
        "unit": "first eligible cart per (user_id, product_id) in the selected input window",
        "population": "positive unambiguous cart price; no observed same-user/product purchase/remove before landmark in any session",
        "feature": "latest complete post-cart hourly median view/cart quote before landmark, relative to cart anchor price",
        "outcome": "same-user/product purchase in any session from landmark through cart+H exclusive",
        "limitations": [
            "quote exposure to the user is unknown",
            "basket state is unknown",
            "observational association, not causal elasticity",
        ],
    },
}


def materialize(spark: SparkSession, frame: DataFrame, root: Path, name: str) -> DataFrame:
    print(f"[EDA BUILD] {name}", flush=True)
    path = root / name
    frame.write.mode("overwrite").parquet(str(path))
    result = spark.read.parquet(str(path))
    result.createOrReplaceTempView(name)
    return result


def register_coverage(spark: SparkSession, plans: list[dict]) -> None:
    intervals = sorted((plan["start"], plan["end"]) for plan in plans)
    merged = []
    for left, right in intervals:
        if merged and left <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(right, merged[-1][1]))
        else:
            merged.append((left, right))
    spark.createDataFrame(merged, "coverage_start DATE, coverage_end DATE").createOrReplaceTempView(
        "eda_coverage_segments"
    )


def price_bucket_sql(column: str) -> str:
    return f"""CASE WHEN {column} IS NULL OR {column} <= 0 THEN 'unknown_or_nonpositive'
        WHEN {column} < 50 THEN '<50' WHEN {column} < 100 THEN '50-100'
        WHEN {column} < 250 THEN '100-250' WHEN {column} < 500 THEN '250-500'
        WHEN {column} < 1000 THEN '500-1000' ELSE '1000+' END"""


def edge_case_tables(spark: SparkSession) -> dict[str, DataFrame]:
    return {
        "price_edge_cases_by_event": spark.sql("""
            SELECT event_type, COUNT(*) AS event_count,
                   COUNT_IF(price = 0) AS zero_price_events,
                   COUNT_IF(price < 0) AS negative_price_events,
                   COUNT_IF(price IS NULL) AS null_or_unparsed_price_events,
                   COUNT_IF(price = 0 AND is_valid_purchase) AS invalid_flag_zero_price
            FROM silver_events GROUP BY event_type ORDER BY event_type
        """),
        "zero_price_by_day": spark.sql("""
            SELECT event_date, event_type, COUNT(*) AS zero_price_events,
                   APPROX_COUNT_DISTINCT(product_id) AS approx_products
            FROM silver_events WHERE price = 0
            GROUP BY event_date, event_type ORDER BY event_date, event_type
        """),
        "null_sessions_by_event": spark.sql("""
            SELECT event_type, COUNT(*) AS event_count,
                   COUNT_IF(user_session IS NULL) AS null_session_events,
                   COUNT_IF(user_session IS NULL AND is_valid_purchase) AS null_session_purchases
            FROM silver_events GROUP BY event_type ORDER BY event_type
        """),
        "zero_price_purchase_user_impact": spark.sql("""
            WITH users AS (
                SELECT user_id, COUNT_IF(event_type = 'purchase' AND price = 0) AS zero_price_purchases,
                       COUNT_IF(is_valid_purchase) AS positive_price_purchases
                FROM silver_events GROUP BY user_id
            )
            SELECT COUNT_IF(zero_price_purchases > 0) AS users_with_zero_price_purchase,
                   COUNT_IF(zero_price_purchases > 0 AND positive_price_purchases = 0) AS zero_price_only_purchase_users,
                   COUNT_IF(zero_price_purchases > 0 AND positive_price_purchases > 0) AS users_with_both_purchase_types
            FROM users
        """),
        "category_code_mapping_diagnostic": spark.sql("""
            WITH mappings AS (
                SELECT category_id, COUNT(DISTINCT category_code) AS known_codes,
                       COUNT(*) AS events, COUNT_IF(category_code IS NULL) AS missing_code_events
                FROM silver_events GROUP BY category_id
            )
            SELECT CASE WHEN category_id IS NULL THEN 'missing_category_id'
                        WHEN known_codes = 0 THEN 'no_known_code'
                        WHEN known_codes = 1 THEN 'one_observed_code' ELSE 'multiple_observed_codes' END AS mapping_status,
                   COUNT(*) AS category_id_groups, SUM(events) AS event_count,
                   SUM(missing_code_events) AS missing_code_events
            FROM mappings GROUP BY 1
        """),
        "product_id_bands_diagnostic": spark.sql("""
            SELECT CASE WHEN product_id BETWEEN 98000000 AND 100000000 THEN '98M-100M'
                        WHEN product_id BETWEEN 1000000 AND 62000000 THEN '1M-62M'
                        ELSE 'other' END AS product_id_band,
                   event_type, COUNT(*) AS event_count,
                   APPROX_COUNT_DISTINCT(product_id) AS approx_products,
                   COUNT_IF(category_code IS NULL) AS missing_category_events,
                   COUNT_IF(brand IS NULL) AS missing_brand_events,
                   MIN(event_time) AS first_observed_at, MAX(event_time) AS last_observed_at,
                   CAST(SUM(CASE WHEN is_valid_purchase THEN price ELSE 0 END) AS DOUBLE) AS purchase_value
            FROM silver_events GROUP BY 1, event_type ORDER BY product_id_band, event_type
        """),
        "high_product_id_categories": spark.sql("""
            SELECT category_id, COALESCE(category_code, '(unknown)') AS category_code,
                   COALESCE(brand, '(unknown)') AS brand, COUNT(*) AS event_count
            FROM silver_events WHERE product_id BETWEEN 98000000 AND 100000000
            GROUP BY category_id, category_code, brand ORDER BY event_count DESC LIMIT 50
        """),
        "product_id_band_by_day": spark.sql("""
            SELECT event_date,
                   CASE WHEN product_id BETWEEN 98000000 AND 100000000 THEN '98M-100M'
                        WHEN product_id BETWEEN 1000000 AND 62000000 THEN '1M-62M'
                        ELSE 'other' END AS product_id_band,
                   COUNT(*) AS event_count, COUNT_IF(is_valid_purchase) AS purchase_events
            FROM silver_events GROUP BY event_date, 2 ORDER BY event_date, product_id_band
        """),
        "user_id_bands_diagnostic_not_age": spark.sql("""
            SELECT CASE WHEN user_id < 511000000 THEN 'below_511M'
                        WHEN user_id <= 580000000 THEN '511M-580M' ELSE 'above_580M' END AS id_band,
                   COUNT(*) AS event_count, APPROX_COUNT_DISTINCT(user_id) AS approx_users,
                   COUNT_IF(is_valid_purchase) AS purchase_events,
                   CAST(SUM(CASE WHEN is_valid_purchase THEN price ELSE 0 END) AS DOUBLE) AS purchase_value
            FROM silver_events GROUP BY 1 ORDER BY id_band
        """),
        "event_type_logging_coverage": spark.sql("""
            SELECT _eda_month AS month, event_type, COUNT(*) AS event_count
            FROM silver_events GROUP BY _eda_month, event_type ORDER BY month, event_type
        """),
    }


def build_session_tables(spark: SparkSession, root: Path) -> dict[str, DataFrame]:
    materialize(
        spark,
        spark.sql("""
        SELECT user_session, COUNT(DISTINCT user_id) AS observed_user_ids,
               COUNT(*) AS event_count, MIN(event_time) AS first_event_at,
               MAX(event_time) AS last_event_at
        FROM silver_events WHERE user_session IS NOT NULL GROUP BY user_session
    """),
        root,
        "eda_session_identity",
    )
    materialize(
        spark,
        spark.sql("""
        SELECT user_id, user_session, product_id, MIN(event_time) AS first_event_at,
               MIN(event_time) FILTER (WHERE event_type = 'view') AS first_view_at,
               MIN(event_time) FILTER (WHERE event_type = 'cart') AS first_cart_at,
               MIN_BY(NAMED_STRUCT('category_id', category_id, 'category_code', category_code,
                                   'brand', brand), NAMED_STRUCT('at', event_time,
                                   'category_id', category_id, 'category_code', category_code, 'brand', brand))
                   FILTER (WHERE event_type = 'view') AS view_attributes,
               MIN_BY(NAMED_STRUCT('category_id', category_id, 'category_code', category_code,
                                   'brand', brand), NAMED_STRUCT('at', event_time,
                                   'category_id', category_id, 'category_code', category_code, 'brand', brand))
                   FILTER (WHERE event_type = 'cart') AS cart_attributes,
               COUNT(*) AS event_count
        FROM silver_events WHERE user_session IS NOT NULL
        GROUP BY user_id, user_session, product_id
    """),
        root,
        "eda_session_products",
    )
    return {
        "session_identity_quality": spark.sql("""
            SELECT COUNT(*) AS observed_session_ids,
                   COUNT_IF(observed_user_ids > 1) AS multi_user_sessions,
                   SUM(CASE WHEN observed_user_ids > 1 THEN event_count ELSE 0 END) AS events_in_multi_user_sessions,
                   AVG(CAST(event_count AS DOUBLE)) AS mean_events_per_session,
                   PERCENTILE_APPROX(event_count, ARRAY(0.5D, 0.9D, 0.99D), 10000) AS approx_session_events_quantiles,
                   COUNT_IF(UNIX_TIMESTAMP(last_event_at) - UNIX_TIMESTAMP(first_event_at) > 86400) AS sessions_spanning_over_24h
            FROM eda_session_identity
        """),
        "session_user_count_distribution": spark.sql("""
            SELECT CASE WHEN observed_user_ids = 1 THEN '1'
                        WHEN observed_user_ids = 2 THEN '2' ELSE '3+' END AS user_id_count_bucket,
                   COUNT(*) AS observed_session_ids, SUM(event_count) AS event_count
            FROM eda_session_identity GROUP BY 1 ORDER BY user_id_count_bucket
        """),
    }


def build_journeys(spark: SparkSession, root: Path, horizon_hours: int) -> None:
    if not isinstance(horizon_hours, int) or not 1 <= horizon_hours <= 168:
        raise ValueError("FUNNEL_HORIZON_HOURS must be an integer between 1 and 168")
    for kind in ("view", "cart"):
        materialize(
            spark,
            spark.sql(f"""
            SELECT s.*, i.observed_user_ids,
                   c.coverage_start IS NOT NULL AS complete_context
            FROM eda_session_products s JOIN eda_session_identity i USING (user_session)
            LEFT JOIN eda_coverage_segments c
              ON s.first_{kind}_at >= CAST(c.coverage_start AS TIMESTAMP) + INTERVAL {horizon_hours} HOURS
             AND s.first_{kind}_at + INTERVAL {horizon_hours} HOURS <= CAST(c.coverage_end AS TIMESTAMP)
            WHERE s.first_{kind}_at IS NOT NULL
        """),
            root,
            f"eda_{kind}_anchors_all",
        )
    # One row per observed session-product; ordered stages are matched explicitly.
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.user_id, a.user_session, a.product_id,
               MIN(e.event_time) FILTER (WHERE e.event_type = 'cart' AND e.event_time > a.first_view_at) AS cart_after_view_at,
               MIN(e.event_time) FILTER (WHERE e.is_valid_purchase AND e.event_time > a.first_view_at) AS purchase_after_view_at,
               MAX(CASE WHEN e.event_type = 'cart' AND e.event_time = a.first_view_at THEN 1 ELSE 0 END) AS view_cart_tie,
               MAX(CASE WHEN e.is_valid_purchase AND e.event_time = a.first_view_at THEN 1 ELSE 0 END) AS view_purchase_tie
        FROM eda_view_anchors_all a LEFT JOIN silver_events e
          ON a.user_id = e.user_id AND a.user_session = e.user_session AND a.product_id = e.product_id
         AND e.event_time >= a.first_view_at
         AND e.event_time < a.first_view_at + INTERVAL {horizon_hours} HOURS
         AND (e.event_type = 'cart' OR e.is_valid_purchase)
        WHERE a.complete_context AND a.observed_user_ids = 1
        GROUP BY a.user_id, a.user_session, a.product_id
    """),
        root,
        "eda_view_actions",
    )
    materialize(
        spark,
        spark.sql(f"""
        SELECT v.user_id, v.user_session, v.product_id,
               MIN(e.event_time) FILTER (WHERE e.event_time > v.cart_after_view_at) AS purchase_after_cart_at,
               MAX(CASE WHEN e.event_time = v.cart_after_view_at THEN 1 ELSE 0 END) AS cart_purchase_tie
        FROM eda_view_actions v JOIN eda_view_anchors_all a
          USING (user_id, user_session, product_id)
        LEFT JOIN silver_events e
          ON v.user_id = e.user_id AND v.user_session = e.user_session AND v.product_id = e.product_id
         AND e.is_valid_purchase AND e.event_time >= v.cart_after_view_at
         AND e.event_time < a.first_view_at + INTERVAL {horizon_hours} HOURS
        GROUP BY v.user_id, v.user_session, v.product_id
    """),
        root,
        "eda_view_cart_purchases",
    )
    materialize(
        spark,
        spark.sql("""
        SELECT a.*, v.cart_after_view_at, v.purchase_after_view_at,
               p.purchase_after_cart_at, v.view_cart_tie, v.view_purchase_tie, p.cart_purchase_tie,
               CASE WHEN a.observed_user_ids <> 1 THEN 'multi_user_session'
                    WHEN NOT a.complete_context THEN 'incomplete_context'
                    WHEN v.view_cart_tie = 1 OR v.view_purchase_tie = 1 OR p.cart_purchase_tie = 1 THEN 'same_timestamp_ambiguous'
                    ELSE 'eligible' END AS eligibility
        FROM eda_view_anchors_all a
        LEFT JOIN eda_view_actions v USING (user_id, user_session, product_id)
        LEFT JOIN eda_view_cart_purchases p USING (user_id, user_session, product_id)
    """),
        root,
        "eda_view_funnel",
    )
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.user_id, a.user_session, a.product_id,
               MIN(e.event_time) FILTER (WHERE e.is_valid_purchase AND e.event_time > a.first_cart_at) AS purchase_after_cart_at,
               MAX(CASE WHEN e.is_valid_purchase AND e.event_time = a.first_cart_at THEN 1 ELSE 0 END) AS cart_purchase_tie,
               MIN(e.event_time) FILTER (WHERE e.event_type = 'remove_from_cart' AND e.event_time > a.first_cart_at) AS observed_remove_at,
               MIN(e.price) FILTER (WHERE e.event_type = 'cart' AND e.event_time = a.first_cart_at) AS cart_price_min,
               MAX(e.price) FILTER (WHERE e.event_type = 'cart' AND e.event_time = a.first_cart_at) AS cart_price_max,
               COUNT_IF(e.event_type = 'cart' AND e.event_time = a.first_cart_at AND e.price IS NULL) AS null_cart_price_events
        FROM eda_cart_anchors_all a LEFT JOIN silver_events e
          ON a.user_id = e.user_id AND a.user_session = e.user_session AND a.product_id = e.product_id
         AND e.event_time >= a.first_cart_at
         AND e.event_time < a.first_cart_at + INTERVAL {horizon_hours} HOURS
         AND (e.event_type IN ('cart', 'remove_from_cart') OR e.is_valid_purchase)
        WHERE a.complete_context AND a.observed_user_ids = 1
        GROUP BY a.user_id, a.user_session, a.product_id
    """),
        root,
        "eda_cart_actions",
    )
    materialize(
        spark,
        spark.sql("""
        SELECT a.*, b.purchase_after_cart_at, b.observed_remove_at, b.cart_purchase_tie,
               CASE WHEN b.cart_price_min = b.cart_price_max AND b.null_cart_price_events = 0
                    THEN CAST(b.cart_price_min AS DOUBLE) END AS cart_price_at_anchor,
               CASE WHEN a.observed_user_ids <> 1 THEN 'multi_user_session'
                    WHEN NOT a.complete_context THEN 'incomplete_context'
                    WHEN b.cart_purchase_tie = 1 THEN 'same_timestamp_ambiguous'
                    ELSE 'eligible' END AS eligibility
        FROM eda_cart_anchors_all a
        LEFT JOIN eda_cart_actions b USING (user_id, user_session, product_id)
    """),
        root,
        "eda_cart_funnel",
    )


def journey_tables(spark: SparkSession) -> dict[str, DataFrame]:
    tables = {}
    tables["journey_eligibility"] = spark.sql("""
        SELECT 'view_anchor' AS anchor, eligibility, COUNT(*) AS session_product_keys
        FROM eda_view_funnel GROUP BY eligibility
        UNION ALL
        SELECT 'cart_anchor' AS anchor, eligibility, COUNT(*) AS session_product_keys
        FROM eda_cart_funnel GROUP BY eligibility
    """)
    for name, dimension in {
        "overall": "'all'",
        "category": "COALESCE(view_attributes.category_code, '(unknown)')",
        "brand_missing": "CASE WHEN view_attributes.brand IS NULL THEN 'brand_unknown' ELSE 'brand_known' END",
        "entry_hour": "CAST(HOUR(first_view_at) AS STRING)",
        "entry_weekday": "CAST(DAYOFWEEK(first_view_at) AS STRING)",
    }.items():
        tables[f"ordered_funnel_by_{name}"] = spark.sql(f"""
            SELECT {dimension} AS dimension_value, COUNT(*) AS eligible_view_keys,
                   COUNT_IF(cart_after_view_at IS NOT NULL) AS cart_after_view_keys,
                   COUNT_IF(purchase_after_cart_at IS NOT NULL) AS ordered_purchase_keys,
                   COUNT_IF(purchase_after_view_at IS NOT NULL) AS any_purchase_after_view_keys,
                   COUNT_IF(cart_after_view_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS view_to_cart_rate,
                   COUNT_IF(purchase_after_cart_at IS NOT NULL) /
                       NULLIF(CAST(COUNT_IF(cart_after_view_at IS NOT NULL) AS DOUBLE), 0) AS cart_to_purchase_rate,
                   COUNT_IF(purchase_after_cart_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS full_chain_rate,
                   COUNT_IF(purchase_after_view_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS any_purchase_after_view_rate
            FROM eda_view_funnel WHERE eligibility = 'eligible'
            GROUP BY 1 ORDER BY eligible_view_keys DESC LIMIT 200
        """)
    tables["cart_outcomes_by_anchor_price"] = spark.sql(f"""
        SELECT {price_bucket_sql("cart_price_at_anchor")} AS cart_price_bucket,
               COUNT(*) AS eligible_cart_keys,
               COUNT_IF(purchase_after_cart_at IS NOT NULL) AS converted_cart_keys,
               COUNT_IF(purchase_after_cart_at IS NULL) AS no_observed_purchase_keys,
               COUNT_IF(observed_remove_at IS NOT NULL) AS keys_with_observed_remove,
               COUNT_IF(purchase_after_cart_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS cart_to_purchase_rate
        FROM eda_cart_funnel WHERE eligibility = 'eligible' GROUP BY 1
    """)
    tables["cart_price_by_category"] = spark.sql(f"""
        SELECT COALESCE(cart_attributes.category_code, '(unknown)') AS category_code,
               {price_bucket_sql("cart_price_at_anchor")} AS cart_price_bucket,
               COUNT(*) AS eligible_cart_keys,
               COUNT_IF(purchase_after_cart_at IS NOT NULL) AS converted_cart_keys,
               COUNT_IF(purchase_after_cart_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS cart_to_purchase_rate
        FROM eda_cart_funnel WHERE eligibility = 'eligible'
        GROUP BY 1, 2 ORDER BY eligible_cart_keys DESC LIMIT 500
    """)
    for dimension in ("category_code", "brand"):
        tables[f"traffic_value_by_{dimension}"] = spark.sql(f"""
            SELECT COALESCE({dimension}, '(unknown)') AS dimension_value,
                   COUNT_IF(event_type = 'view') AS view_events,
                   COUNT_IF(is_valid_purchase) AS purchase_events,
                   CAST(SUM(CASE WHEN is_valid_purchase THEN price ELSE 0 END) AS DOUBLE) AS purchase_value,
                   CAST(SUM(CASE WHEN is_valid_purchase THEN price ELSE 0 END) AS DOUBLE) /
                       NULLIF(COUNT_IF(event_type = 'view'), 0) AS purchase_value_per_view,
                   COUNT_IF(event_type = 'view') / CAST(SUM(COUNT_IF(event_type = 'view')) OVER () AS DOUBLE) AS view_share,
                   CAST(SUM(CASE WHEN is_valid_purchase THEN price ELSE 0 END) AS DOUBLE) /
                       NULLIF(CAST(SUM(SUM(CASE WHEN is_valid_purchase THEN price ELSE 0 END)) OVER () AS DOUBLE), 0) AS purchase_value_share
            FROM silver_events GROUP BY {dimension} ORDER BY purchase_value DESC LIMIT 100
        """)
    return tables


def direct_purchase_tables(
    spark: SparkSession, root: Path, horizon_hours: int
) -> dict[str, DataFrame]:
    # One tick per timestamp makes strict-before ordering explicit and avoids a
    # potentially quadratic purchase-to-view range join on high-activity keys.
    materialize(
        spark,
        spark.sql(f"""
        WITH ticks AS (
            SELECT user_id, user_session, product_id, event_time,
                   COUNT_IF(is_valid_purchase) AS purchase_event_weight,
                   MAX(CASE WHEN event_type = 'view' THEN event_time END) AS view_at_tick,
                   MAX(CASE WHEN event_type = 'cart' THEN event_time END) AS cart_at_tick
            FROM silver_events
            WHERE user_session IS NOT NULL AND (event_type IN ('view', 'cart') OR is_valid_purchase)
            GROUP BY user_id, user_session, product_id, event_time
        ), history AS (
            SELECT *,
                   MAX(view_at_tick) OVER (
                       PARTITION BY user_id, user_session, product_id ORDER BY event_time
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                   ) AS last_prior_view_at,
                   MAX(cart_at_tick) OVER (
                       PARTITION BY user_id, user_session, product_id ORDER BY event_time
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                   ) AS last_prior_cart_at
            FROM ticks
        )
        SELECT p.user_id, p.user_session, p.product_id, p.event_time AS purchase_at,
               p.purchase_event_weight, i.observed_user_ids,
               c.coverage_start IS NOT NULL AS complete_past_context,
               COALESCE(p.last_prior_view_at >= p.event_time - INTERVAL {horizon_hours} HOURS, FALSE) AS prior_view,
               COALESCE(p.last_prior_cart_at >= p.event_time - INTERVAL {horizon_hours} HOURS, FALSE) AS prior_cart,
               p.view_at_tick IS NOT NULL OR p.cart_at_tick IS NOT NULL AS same_timestamp_action
        FROM history p JOIN eda_session_identity i USING (user_session)
        LEFT JOIN eda_coverage_segments c
          ON p.event_time >= CAST(c.coverage_start AS TIMESTAMP) + INTERVAL {horizon_hours} HOURS
         AND p.event_time < CAST(c.coverage_end AS TIMESTAMP)
        WHERE p.purchase_event_weight > 0
    """),
        root,
        "eda_purchase_context_anchors",
    )
    return {
        "purchase_observed_context": spark.sql("""
        WITH classified AS (
            SELECT purchase_event_weight,
                   CASE WHEN observed_user_ids <> 1 THEN 'excluded_multi_user_session'
                        WHEN NOT complete_past_context THEN 'excluded_incomplete_past_context'
                        WHEN prior_view AND prior_cart THEN 'prior_view_and_cart'
                        WHEN same_timestamp_action THEN 'same_timestamp_ambiguous'
                        WHEN prior_view THEN 'prior_view_only'
                        WHEN prior_cart THEN 'prior_cart_only'
                        ELSE 'no_observed_prior_view_or_cart' END AS context_status
            FROM eda_purchase_context_anchors
        )
        SELECT context_status, SUM(purchase_event_weight) AS purchase_events,
               SUM(purchase_event_weight) / CAST(SUM(SUM(purchase_event_weight)) OVER () AS DOUBLE) AS share_of_nonnull_session_purchase_events,
               CASE WHEN context_status NOT LIKE 'excluded_%' AND context_status <> 'same_timestamp_ambiguous'
                    THEN SUM(purchase_event_weight) / NULLIF(CAST(SUM(SUM(
                        CASE WHEN context_status NOT LIKE 'excluded_%' AND context_status <> 'same_timestamp_ambiguous'
                             THEN purchase_event_weight ELSE 0 END
                    )) OVER () AS DOUBLE), 0) END AS share_of_eligible_unambiguous_purchase_events
        FROM classified GROUP BY context_status ORDER BY purchase_events DESC
    """)
    }


def consideration_tables(
    spark: SparkSession, root: Path, horizon_hours: int, feature_minutes: int
) -> dict[str, DataFrame]:
    if not isinstance(feature_minutes, int) or not 1 <= feature_minutes < horizon_hours * 60:
        raise ValueError(
            "CONSIDERATION_MINUTES must be positive and shorter than the outcome horizon"
        )
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.user_id, a.user_session, a.product_id,
               COUNT_IF(e.event_type = 'view') AS same_product_views_before_cart
        FROM eda_cart_funnel a LEFT JOIN silver_events e
          ON a.user_id = e.user_id AND a.user_session = e.user_session AND a.product_id = e.product_id
         AND e.event_type = 'view'
         AND e.event_time >= a.first_cart_at - INTERVAL {horizon_hours} HOURS
         AND e.event_time < a.first_cart_at
        WHERE a.eligibility = 'eligible'
        GROUP BY a.user_id, a.user_session, a.product_id
    """),
        root,
        "eda_pre_cart_product_views",
    )
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.user_id, a.user_session, a.product_id,
               COUNT(DISTINCT e.brand) AS known_brands_viewed_before_cart
        FROM eda_cart_funnel a LEFT JOIN silver_events e
          ON a.user_id = e.user_id AND a.user_session = e.user_session
         AND a.cart_attributes.category_id = e.category_id AND e.event_type = 'view'
         AND e.event_time >= a.first_cart_at - INTERVAL {horizon_hours} HOURS
         AND e.event_time < a.first_cart_at
        WHERE a.eligibility = 'eligible' AND a.cart_attributes.category_id IS NOT NULL
        GROUP BY a.user_id, a.user_session, a.product_id
    """),
        root,
        "eda_pre_cart_brands",
    )
    # A fixed landmark keeps feature observations strictly before the outcome window.
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.user_id, a.user_session, a.product_id,
               COUNT(*) AS same_product_views_in_feature_window
        FROM eda_view_funnel a JOIN silver_events e
          ON a.user_id = e.user_id AND a.user_session = e.user_session AND a.product_id = e.product_id
         AND e.event_type = 'view' AND e.event_time >= a.first_view_at
         AND e.event_time < a.first_view_at + INTERVAL {feature_minutes} MINUTES
        WHERE a.eligibility = 'eligible'
          AND (a.purchase_after_view_at IS NULL OR a.purchase_after_view_at >= a.first_view_at + INTERVAL {feature_minutes} MINUTES)
        GROUP BY a.user_id, a.user_session, a.product_id
    """),
        root,
        "eda_landmark_view_counts",
    )
    return {
        "consideration_before_cart_by_outcome": spark.sql("""
            SELECT CASE WHEN a.purchase_after_cart_at IS NOT NULL THEN 'purchase_observed' ELSE 'no_purchase_observed' END AS outcome,
                   COUNT(*) AS eligible_cart_keys,
                   AVG(CAST(v.same_product_views_before_cart AS DOUBLE)) AS mean_same_product_views_before_cart,
                   PERCENTILE_APPROX(v.same_product_views_before_cart, 0.5D, 10000) AS approx_median_views_before_cart,
                   COUNT(b.known_brands_viewed_before_cart) AS keys_with_known_category,
                   AVG(CAST(b.known_brands_viewed_before_cart AS DOUBLE)) AS mean_known_brands_in_category_before_cart
            FROM eda_cart_funnel a JOIN eda_pre_cart_product_views v USING (user_id, user_session, product_id)
            LEFT JOIN eda_pre_cart_brands b USING (user_id, user_session, product_id)
            WHERE a.eligibility = 'eligible' GROUP BY 1
        """),
        "fixed_landmark_view_depth_outcomes": spark.sql("""
            SELECT CASE WHEN v.same_product_views_in_feature_window = 1 THEN '1'
                        WHEN v.same_product_views_in_feature_window <= 3 THEN '2-3'
                        WHEN v.same_product_views_in_feature_window <= 9 THEN '4-9' ELSE '10+' END AS view_depth_bucket,
                   COUNT(*) AS eligible_landmark_keys,
                   COUNT_IF(a.purchase_after_view_at IS NOT NULL) AS subsequent_purchase_keys,
                   COUNT_IF(a.purchase_after_view_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS subsequent_purchase_rate
            FROM eda_landmark_view_counts v JOIN eda_view_funnel a USING (user_id, user_session, product_id)
            GROUP BY 1
        """),
    }


def build_first_observed_profiles(spark: SparkSession, root: Path) -> dict[str, DataFrame]:
    materialize(
        spark,
        spark.sql("""
        WITH first_times AS (
            SELECT user_id, MIN(event_time) AS first_purchase_at
            FROM silver_events WHERE is_valid_purchase GROUP BY user_id
        )
        SELECT f.user_id, f.first_purchase_at,
               COUNT(*) AS purchase_events_at_first_timestamp,
               CASE WHEN COUNT(category_code) = 0 THEN '(unknown)'
                    WHEN COUNT(DISTINCT category_code) = 1 AND COUNT(category_code) = COUNT(*)
                    THEN MIN(category_code) ELSE '(multiple_or_missing_categories)' END AS first_observed_category,
               CASE WHEN MIN(price) = MAX(price) THEN CAST(MIN(price) AS DOUBLE) END AS first_observed_event_price,
               CAST(SUM(price) AS DOUBLE) AS value_at_first_observed_purchase_timestamp
        FROM first_times f JOIN silver_events e
          ON f.user_id = e.user_id AND f.first_purchase_at = e.event_time AND e.is_valid_purchase
        GROUP BY f.user_id, f.first_purchase_at
    """),
        root,
        "eda_first_purchase_profiles",
    )
    return {
        "first_observed_purchase_profile_quality": spark.sql("""
            SELECT COUNT(*) AS observed_buyers,
                   COUNT_IF(purchase_events_at_first_timestamp > 1) AS buyers_with_multiple_first_timestamp_events,
                   COUNT_IF(first_observed_event_price IS NULL) AS buyers_with_ambiguous_first_event_price,
                   COUNT_IF(first_observed_category = '(unknown)') AS buyers_with_unknown_first_category,
                   COUNT_IF(first_observed_category = '(multiple_or_missing_categories)') AS buyers_with_mixed_first_categories
            FROM eda_first_purchase_profiles
        """),
        "observed_first_seen_distribution": spark.sql("""
            SELECT TO_DATE(first_event_observed_in_window) AS first_seen_date,
                   COUNT(*) AS observed_users, COUNT_IF(purchase_event_count > 0) AS observed_buyers
            FROM customer_activity GROUP BY 1 ORDER BY first_seen_date
        """),
    }


def lifecycle_tables(
    spark, root, plans, snapshots, horizons
) -> tuple[dict[str, DataFrame], list[dict]]:
    if not horizons or any(
        not isinstance(value, int) or not 1 <= value <= 90 for value in horizons
    ):
        raise ValueError("LIFECYCLE_HORIZONS must contain integer horizons from 1 to 90 days")
    collected = {
        "intent_outcomes": [],
        "first_observed_category_outcomes": [],
        "first_observed_price_outcomes": [],
        "observed_tenure_outcomes": [],
        "user_id_band_outcomes_not_age": [],
    }
    statuses = []
    for snapshot in sorted(set(snapshots)):
        t0 = date.fromisoformat(snapshot)
        snapshot = t0.isoformat()
        left = t0 - timedelta(days=90)
        week = t0 - timedelta(days=7)
        history_gaps = coverage_gaps(plans, left, t0)
        if history_gaps:
            for horizon in sorted(set(horizons)):
                statuses.append(
                    {
                        "snapshot_date": snapshot,
                        "horizon_days": horizon,
                        "status": "SKIPPED_HISTORY_COVERAGE",
                        "missing_days": len(history_gaps),
                    }
                )
            continue
        materialize(
            spark,
            spark.sql(f"""
            WITH historical AS (
                SELECT user_id, COUNT(*) AS hist_purchase_count_90d
                FROM silver_events WHERE is_valid_purchase
                  AND event_time >= TIMESTAMP '{left.isoformat()} 00:00:00'
                  AND event_time < TIMESTAMP '{snapshot} 00:00:00'
                GROUP BY user_id
            ), recent AS (
                SELECT user_id, COUNT(*) AS events_7d,
                       COUNT_IF(event_type = 'view') AS views_7d,
                       COUNT_IF(event_type = 'cart') AS carts_7d,
                       COUNT_IF(is_valid_purchase) AS purchases_7d
                FROM silver_events
                WHERE event_time >= TIMESTAMP '{week.isoformat()} 00:00:00'
                  AND event_time < TIMESTAMP '{snapshot} 00:00:00'
                GROUP BY user_id
            )
            SELECT h.*, f.first_observed_category, f.first_observed_event_price,
                   c.first_event_observed_in_window,
                   CASE WHEN COALESCE(r.purchases_7d, 0) > 0 THEN 'purchased_last_7d'
                        WHEN COALESCE(r.carts_7d, 0) > 0 THEN 'cart_no_purchase_last_7d'
                        WHEN COALESCE(r.views_7d, 0) > 0 THEN 'view_only_no_purchase_last_7d'
                        WHEN COALESCE(r.events_7d, 0) = 0 THEN 'inactive_last_7d'
                        ELSE 'other_events_only_last_7d' END AS recent_intent,
                   CASE WHEN h.hist_purchase_count_90d = 1 THEN '1'
                        WHEN h.hist_purchase_count_90d <= 3 THEN '2-3' ELSE '4+' END AS historical_frequency
            FROM historical h LEFT JOIN recent r USING (user_id)
            LEFT JOIN eda_first_purchase_profiles f USING (user_id)
            LEFT JOIN customer_activity c USING (user_id)
        """),
            root,
            "eda_lifecycle_history",
        )
        for horizon in sorted(set(horizons)):
            right = t0 + timedelta(days=horizon)
            gaps = coverage_gaps(plans, left, right)
            if gaps:
                statuses.append(
                    {
                        "snapshot_date": snapshot,
                        "horizon_days": horizon,
                        "status": "SKIPPED_FUTURE_COVERAGE",
                        "missing_days": len(gaps),
                    }
                )
                continue
            target = f"eda_lifecycle_{snapshot.replace('-', '')}_{horizon}d"
            materialize(
                spark,
                spark.sql(f"""
                WITH future AS (
                    SELECT e.user_id, MIN(e.event_time) AS next_purchase_at,
                           CAST(SUM(e.price) AS DOUBLE) AS future_purchase_value
                    FROM silver_events e JOIN eda_lifecycle_history h ON e.user_id = h.user_id
                    WHERE e.is_valid_purchase
                      AND e.event_time >= TIMESTAMP '{snapshot} 00:00:00'
                      AND e.event_time < TIMESTAMP '{right.isoformat()} 00:00:00'
                    GROUP BY e.user_id
                )
                SELECT h.*, f.next_purchase_at,
                       COALESCE(f.future_purchase_value, 0.0D) AS future_purchase_value
                FROM eda_lifecycle_history h LEFT JOIN future f USING (user_id)
            """),
                root,
                target,
            )
            dimensions = {
                "intent_outcomes": "recent_intent AS segment, historical_frequency",
                "first_observed_category_outcomes": "COALESCE(first_observed_category, '(unknown)') AS segment",
                "first_observed_price_outcomes": f"{price_bucket_sql('first_observed_event_price')} AS segment",
                "observed_tenure_outcomes": f"""CASE WHEN DATEDIFF(DATE '{snapshot}', TO_DATE(first_event_observed_in_window)) < 30 THEN '<30_observed_days'
                    WHEN DATEDIFF(DATE '{snapshot}', TO_DATE(first_event_observed_in_window)) < 90 THEN '30-89_observed_days'
                    ELSE '90+_observed_days' END AS segment""",
                "user_id_band_outcomes_not_age": "CASE WHEN user_id < 511000000 THEN 'below_511M' WHEN user_id <= 580000000 THEN '511M-580M' ELSE 'above_580M' END AS segment",
            }
            for name, dimension in dimensions.items():
                group_by = "1, 2, 3, 4" if name == "intent_outcomes" else "1, 2, 3"
                result = spark.sql(f"""
                    SELECT '{snapshot}' AS snapshot_date, {horizon} AS horizon_days,
                           {dimension}, COUNT(*) AS historical_buyers,
                           COUNT_IF(next_purchase_at IS NOT NULL) AS repurchased_buyers,
                           COUNT_IF(next_purchase_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS repurchase_rate,
                           AVG(future_purchase_value) AS mean_future_purchase_value
                    FROM {target} GROUP BY {group_by}
                """)
                collected[name].append(result)
            statuses.append(
                {
                    "snapshot_date": snapshot,
                    "horizon_days": horizon,
                    "status": "COMPLETED",
                    "missing_days": 0,
                }
            )
    tables = {
        name: reduce(lambda left, right: left.unionByName(right), frames)
        for name, frames in collected.items()
        if frames
    }
    return tables, statuses


def price_association_tables(
    spark, root, horizon_hours, landmark_hours, drop_fraction, min_group_size
):
    """Observed post-cart quote changes; landmark associations, never elasticity."""
    if not isinstance(landmark_hours, int) or not 1 <= landmark_hours < horizon_hours:
        raise ValueError(
            "PRICE_LANDMARK_HOURS must be positive and shorter than FUNNEL_HORIZON_HOURS"
        )
    if not 0 < drop_fraction < 1 or not isinstance(min_group_size, int) or min_group_size < 2:
        raise ValueError("Check PRICE_DROP_FRACTION and PRICE_MIN_GROUP_SIZE")
    # Keep one user-product anchor so one returning purchase is not attributed to
    # overlapping cart anchors in several sessions. Follow-up may cross sessions.
    materialize(
        spark,
        spark.sql("""
        WITH ranked AS (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY user_id, product_id ORDER BY first_cart_at, user_session
            ) AS anchor_rank
            FROM eda_cart_funnel WHERE eligibility = 'eligible'
        )
        SELECT user_id, user_session, product_id, first_cart_at, cart_price_at_anchor
        FROM ranked WHERE anchor_rank = 1
    """),
        root,
        "eda_price_cart_anchors",
    )
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.user_id, a.product_id,
               MIN(e.event_time) FILTER (WHERE e.is_valid_purchase AND e.event_time > a.first_cart_at) AS purchase_after_cart_at,
               MAX(CASE WHEN e.is_valid_purchase AND e.event_time = a.first_cart_at THEN 1 ELSE 0 END) AS cart_purchase_tie,
               MIN(e.event_time) FILTER (WHERE e.event_type = 'remove_from_cart' AND e.event_time > a.first_cart_at) AS observed_remove_at
        FROM eda_price_cart_anchors a LEFT JOIN silver_events e
          ON a.user_id = e.user_id AND a.product_id = e.product_id
         AND e.event_time >= a.first_cart_at
         AND e.event_time < a.first_cart_at + INTERVAL {horizon_hours} HOURS
         AND (e.is_valid_purchase OR e.event_type = 'remove_from_cart')
        GROUP BY a.user_id, a.product_id
    """),
        root,
        "eda_price_cross_session_followup",
    )
    materialize(
        spark,
        spark.sql("""
        SELECT a.*, f.purchase_after_cart_at, f.observed_remove_at, f.cart_purchase_tie
        FROM eda_price_cart_anchors a JOIN eda_price_cross_session_followup f
          USING (user_id, product_id)
    """),
        root,
        "eda_price_cart_population",
    )
    materialize(
        spark,
        spark.sql("""
        SELECT product_id, DATE_TRUNC('HOUR', event_time) AS quote_hour,
               PERCENTILE_APPROX(CAST(price AS DOUBLE), 0.5D, 10000) AS median_observed_quote,
               COUNT(*) AS quote_events, CAST(MIN(price) AS DOUBLE) AS min_quote,
               CAST(MAX(price) AS DOUBLE) AS max_quote
        FROM silver_events WHERE event_type IN ('view', 'cart') AND price > 0
        GROUP BY product_id, DATE_TRUNC('HOUR', event_time)
    """),
        root,
        "eda_product_hour_quotes",
    )
    materialize(
        spark,
        spark.sql(f"""
        SELECT * FROM eda_price_cart_population WHERE cart_price_at_anchor > 0 AND cart_purchase_tie = 0
          AND (purchase_after_cart_at IS NULL OR purchase_after_cart_at >= first_cart_at + INTERVAL {landmark_hours} HOURS)
          AND (observed_remove_at IS NULL OR observed_remove_at >= first_cart_at + INTERVAL {landmark_hours} HOURS)
    """),
        root,
        "eda_price_landmark_carts",
    )
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.user_id, a.user_session, a.product_id,
               MAX_BY(q.median_observed_quote, q.quote_hour) AS quote_before_landmark,
               MAX(q.quote_hour) AS last_complete_quote_hour,
               SUM(q.quote_events) AS observed_quote_events_in_context
        FROM eda_price_landmark_carts a LEFT JOIN eda_product_hour_quotes q
          ON a.product_id = q.product_id AND q.quote_hour >= a.first_cart_at
         AND q.quote_hour + INTERVAL 1 HOUR <= a.first_cart_at + INTERVAL {landmark_hours} HOURS
        GROUP BY a.user_id, a.user_session, a.product_id
    """),
        root,
        "eda_price_landmark_quotes",
    )
    materialize(
        spark,
        spark.sql(f"""
        SELECT a.*, q.quote_before_landmark,
               (q.quote_before_landmark - a.cart_price_at_anchor) / a.cart_price_at_anchor AS observed_price_change_fraction,
               CASE WHEN q.quote_before_landmark IS NULL THEN 'no_observed_quote'
                    WHEN q.quote_before_landmark <= a.cart_price_at_anchor * (1 - {float(drop_fraction)}) THEN 'observed_drop'
                    WHEN q.quote_before_landmark >= a.cart_price_at_anchor * (1 + {float(drop_fraction)}) THEN 'observed_rise'
                    ELSE 'within_threshold' END AS quote_change_group
        FROM eda_price_landmark_carts a LEFT JOIN eda_price_landmark_quotes q
          USING (user_id, user_session, product_id)
    """),
        root,
        "eda_price_landmark_analysis",
    )
    materialize(
        spark,
        spark.sql("""
        SELECT product_id, TO_DATE(first_cart_at) AS cart_date,
               COUNT_IF(quote_change_group = 'observed_drop') AS n_drop,
               COUNT_IF(quote_change_group = 'within_threshold') AS n_reference,
               COUNT_IF(quote_change_group = 'observed_drop' AND purchase_after_cart_at IS NOT NULL) AS bought_drop,
               COUNT_IF(quote_change_group = 'within_threshold' AND purchase_after_cart_at IS NOT NULL) AS bought_reference
        FROM eda_price_landmark_analysis GROUP BY product_id, TO_DATE(first_cart_at)
    """),
        root,
        "eda_price_product_day_strata",
    )
    return {
        "price_landmark_population": spark.sql(f"""
            SELECT COUNT(*) AS eligible_user_product_anchors_before_landmark_filter,
                   COUNT_IF(cart_price_at_anchor IS NULL OR cart_price_at_anchor <= 0) AS unknown_or_nonpositive_cart_price,
                   COUNT_IF(cart_purchase_tie = 1) AS cross_session_cart_purchase_timestamp_ties,
                   COUNT_IF(purchase_after_cart_at < first_cart_at + INTERVAL {landmark_hours} HOURS) AS already_purchased_before_landmark,
                   COUNT_IF(observed_remove_at < first_cart_at + INTERVAL {landmark_hours} HOURS) AS observed_remove_before_landmark
            FROM eda_price_cart_population
        """),
        "price_quote_change_association": spark.sql("""
            SELECT quote_change_group, COUNT(*) AS landmark_user_product_anchors,
                   COUNT_IF(purchase_after_cart_at IS NOT NULL) AS subsequent_purchase_anchors,
                   COUNT_IF(purchase_after_cart_at IS NOT NULL) / CAST(COUNT(*) AS DOUBLE) AS subsequent_purchase_rate,
                   AVG(observed_price_change_fraction) AS mean_observed_quote_change_fraction
            FROM eda_price_landmark_analysis GROUP BY quote_change_group
        """),
        "price_change_within_product_day_association": spark.sql(f"""
            SELECT COUNT(*) AS comparable_product_day_strata,
                   SUM(n_drop) AS drop_user_product_anchors, SUM(n_reference) AS reference_user_product_anchors,
                   SUM((bought_drop / CAST(n_drop AS DOUBLE) - bought_reference / CAST(n_reference AS DOUBLE))
                       * LEAST(n_drop, n_reference)) / NULLIF(SUM(LEAST(n_drop, n_reference)), 0) AS weighted_rate_difference_association
            FROM eda_price_product_day_strata
            WHERE n_drop >= {min_group_size} AND n_reference >= {min_group_size}
        """),
    }
