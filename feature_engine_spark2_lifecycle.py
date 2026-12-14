#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Metadata-driven Feature Engine for Spark 2.x / Hive / Parquet.

Design:
  ORACLE METADATA CONTROL PLANE
        |
        +--> FEATURE_METADATA         <-- feature logic + lifecycle/version
        |
        +--> FEATURE_EXECUTION_GROUP  <-- source, entity key, date, target
        |
        +--> ONE METADATA SNAPSHOT loaded at engine startup
                |
                +--> execution groups
                |       |
                |       +--> one source scan per group
                |       +--> one aggregation per entity
                |       +--> idempotent HDFS staging output
                |
                +--> final assembler
                        |
                        +--> full outer join by entity key
                        +--> derived features
                        +--> direct write to target partition path
                        +--> ALTER TABLE ADD PARTITION

Hive/Presto are used for data consumption; Hive metadata tables are NOT used
for the feature catalog. Oracle is the single metadata source of truth.

Compatible with Python 2.7 syntax and Spark 2.x APIs.
"""

from __future__ import print_function

import argparse
import datetime
import hashlib
import json
import os
import re
import sys
import time
import traceback

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from pyspark import StorageLevel


# ----------------------------------------------------------------------
# CONFIGURATION
# ----------------------------------------------------------------------

DEFAULT_ORACLE_METADATA_TABLE = "FEATURE_METADATA"
DEFAULT_ORACLE_GROUP_TABLE = "FEATURE_EXECUTION_GROUP"
DEFAULT_ORACLE_DRIVER = "oracle.jdbc.driver.OracleDriver"
DEFAULT_STAGE_ROOT = "hdfs:///user/daasuser/FlareData/export/feature_engine/staging"
DEFAULT_ORACLE_PASSWORD_ENV = "FEATURE_ENGINE_ORACLE_PASSWORD"

SUPPORTED_FEATURE_STATUSES = set(["ACTIVE", "DEPRECATED", "RETIRED"])

SUPPORTED_FEATURE_TYPES = set([
    # Generic aggregations
    "SUM_LOOKBACK",
    "AVG_LOOKBACK",
    "MIN_LOOKBACK",
    "MAX_LOOKBACK",
    "COUNT_LOOKBACK",
    "COUNT_DISTINCT_LOOKBACK",
    "COLLECT_SET_LOOKBACK",
    "COLLECT_SET_ALL_LOOKBACK",
    "APPROX_COUNT_DISTINCT_LOOKBACK",
    "STDDEV_LOOKBACK",
    "VARIANCE_LOOKBACK",
    "RANGE_LOOKBACK",
    "COEFF_VAR_LOOKBACK",

    # Recency / frequency / activity
    "ACTIVE_DAYS_LOOKBACK",
    "ACTIVITY_RATE_LOOKBACK",
    "INACTIVE_DAYS_LOOKBACK",
    "CONSECUTIVE_UNREACHABLE_DAYS",
    "FLAG_ACTIVE_IN_PERIOD",
    "LAST_ACTIVITY_DATE",
    "FIRST_ACTIVITY_DATE",
    "DAYS_SINCE_LAST_ACTIVITY",

    # Trend / momentum
    "SLOPE_LOOKBACK",
    "RECENT_VS_PRIOR_RATIO",
    "RECENT_VS_PRIOR_DISTINCT_RATIO",
    "FIRST_VALUE_LOOKBACK",
    "LAST_VALUE_LOOKBACK",
    "CHANGE_LOOKBACK",
    "GROWTH_LOOKBACK",
    "LOOKBACK_FLAG",
    "THRESHOLD_FLAG",

    # Telecom categorical behavior
    "TOP_VALUE_LOOKBACK",
    "TOP_VALUE_SHARE_LOOKBACK",
    "CATEGORY_ENTROPY_LOOKBACK",
    "BUCKET",

    # Features computed from previously produced columns
    "DERIVED_EXPRESSION"
])

SPECIAL_GROUP_FEATURE_TYPES = set([
    "CONSECUTIVE_UNREACHABLE_DAYS",
    "COLLECT_SET_LOOKBACK",
    "COLLECT_SET_ALL_LOOKBACK",
    "TOP_VALUE_LOOKBACK",
    "TOP_VALUE_SHARE_LOOKBACK",
    "CATEGORY_ENTROPY_LOOKBACK"
    ,"BUCKET"
])

ORDERED_VALUE_FEATURE_TYPES = set([
    "FIRST_VALUE_LOOKBACK",
    "LAST_VALUE_LOOKBACK",
    "CHANGE_LOOKBACK",
    "GROWTH_LOOKBACK"
])



# ----------------------------------------------------------------------
# DATE HELPERS
# ----------------------------------------------------------------------

def parse_yyyymmdd(value):
    return datetime.datetime.strptime(str(value), "%Y%m%d").date()


def format_yyyymmdd(value):
    return int(value.strftime("%Y%m%d"))


def subtract_days(process_date, days):
    dt = parse_yyyymmdd(process_date)
    return format_yyyymmdd(dt - datetime.timedelta(days=int(days)))


def process_date_iso(process_date):
    return parse_yyyymmdd(process_date).strftime("%Y-%m-%d")


# ----------------------------------------------------------------------
# SPARK
# ----------------------------------------------------------------------

def build_spark_session(app_name):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .enableHiveSupport()
        .getOrCreate()
    )

    # We write partition directories directly, so Hive dynamic partition mode
    # is not required for the main target write. Keeping these settings does
    # no harm and also helps if some environments use insertInto elsewhere.
    spark.conf.set("hive.exec.dynamic.partition", "true")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")

    # Spark 2 / Hive compatibility.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    return spark


# ----------------------------------------------------------------------
# METADATA
# ----------------------------------------------------------------------

def validate_identifier(identifier, name):
    """Validate an Oracle table/schema identifier before embedding it in SQL."""
    if identifier is None or str(identifier).strip() == "":
        raise ValueError("{0} is required".format(name))
    value = str(identifier).strip()
    if not re.match(r"^[A-Za-z0-9_$#.]+$", value):
        raise ValueError(
            "Invalid Oracle identifier for {0}: {1}".format(name, value)
        )
    return value

def normalize_metadata_row(row):
    raw = row.asDict(recursive=True)

    normalized = {}

    for key, value in raw.items():
        normalized[str(key).lower()] = value

    return normalized

def load_oracle_metadata_snapshot(
    spark,
    oracle_url,
    oracle_user,
    oracle_password,
    oracle_metadata_table,
    oracle_group_table,
    oracle_driver,
    entity_cd,
    process_date,
    target_table=None
):
    """
    Load ONE immutable metadata snapshot from Oracle at engine startup.

    Oracle is the metadata control plane. The query joins FEATURE_METADATA and
    FEATURE_EXECUTION_GROUP once, filters features effective for process_date,
    and returns the complete runtime catalog to the Spark driver. No Hive
    metadata tables are used by the feature engine.

    The returned metadata_snapshot_id is an MD5 hash of the resolved metadata
    rows. It is written to the execution log so a feature snapshot can be
    traced back to the exact metadata catalog used by the run.
    """
    oracle_metadata_table = validate_identifier(
        oracle_metadata_table, "oracle_metadata_table"
    )
    oracle_group_table = validate_identifier(
        oracle_group_table, "oracle_group_table"
    )
    oracle_driver = str(oracle_driver).strip()

    entity_escaped = str(entity_cd).replace("'", "''")
    process_date = int(process_date)

    target_filter = ""
    if target_table:
        target_escaped = str(target_table).replace("'", "''")
        target_filter = (
            "AND (UPPER(f.feature_type) = 'DERIVED_EXPRESSION' "
            "OR LOWER(g.target_table) = LOWER('{0}'))"
        ).format(target_escaped)

    query = """
        SELECT
            f.feature_cd,
            f.feature_name,
            f.entity_cd,
            f.execution_group_cd,
            f.feature_type,
            f.value_expression,
            f.condition_expression,
            f.category_expression,
            f.lookback_days,
            f.feature_param_1,
            f.feature_param_2,
            f.output_column,
            f.execution_order,
            f.feature_status,
            f.effective_start_dt,
            f.effective_end_dt,
            f.feature_version,
            f.column_order,

            g.entity_key,
            g.source_table,
            g.source_date_col,
            g.target_table,
            g.target_path,
            g.execution_order AS group_execution_order,
            g.is_active AS group_is_active

        FROM {metadata_table} f
        LEFT JOIN {group_table} g
          ON UPPER(f.execution_group_cd) = UPPER(g.execution_group_cd)
         AND UPPER(f.entity_cd) = UPPER(g.entity_cd)
        WHERE UPPER(f.entity_cd) = UPPER('{entity_cd}')
          AND UPPER(f.feature_status) IN ('ACTIVE', 'DEPRECATED', 'RETIRED')
          AND NVL(f.effective_start_dt, 19000101) <= {process_date}
          AND NVL(f.effective_end_dt, 99991231) >= {process_date}
          AND (
                UPPER(f.feature_type) = 'DERIVED_EXPRESSION'
                OR NVL(g.is_active, 0) = 1
              )
          {target_filter}
        ORDER BY
            NVL(g.execution_order, 999999),
            f.execution_order,
            f.feature_cd,
            NVL(f.feature_version, 1)
    """.format(
        metadata_table=oracle_metadata_table,
        group_table=oracle_group_table,
        entity_cd=entity_escaped,
        process_date=process_date,
        target_filter=target_filter
    )

    # Spark JDBC supports a parenthesized query through dbtable. The alias is
    # mandatory for Oracle/Spark JDBC subqueries.
    dbtable = "({0}) feature_metadata_snapshot".format(query)

    print("[METADATA] Loading feature catalog from Oracle")
    print("[METADATA] entity_cd={0}, process_date={1}".format(
        entity_cd, process_date
    ))

    jdbc_df = (
        spark.read
        .format("jdbc")
        .option("url", oracle_url)
        .option("dbtable", dbtable)
        .option("user", oracle_user)
        .option("password", oracle_password)
        .option("driver", oracle_driver)
        .option("fetchsize", "1000")
        .load()
    )

    rows = jdbc_df.collect()
    print("[DEBUG] Oracle metadata rows returned: {0}".format(len(rows)))

    metadata = []
    for row in rows:
        d = normalize_metadata_row(row)

        if d.get("feature_type"):
            d["feature_type"] = str(d["feature_type"]).upper()
        if d.get("feature_status"):
            d["feature_status"] = str(d["feature_status"]).upper()
        if d.get("execution_group_cd"):
            d["execution_group_cd"] = str(d["execution_group_cd"]).upper()

        metadata.append(d)

    # Serialize only resolved metadata. This creates a deterministic snapshot
    # identifier independent of Oracle row-return order.
    snapshot_rows = []
    for m in sorted(
        metadata,
        key=lambda x: (
            str(x.get("feature_cd") or ""),
            int(x.get("feature_version") or 1),
            str(x.get("execution_group_cd") or "")
        )
    ):
        snapshot_rows.append({
            k: m.get(k) for k in sorted(m.keys())
        })

    snapshot_payload = json.dumps(
        snapshot_rows,
        sort_keys=True,
        default=str
    )
    metadata_snapshot_id = hashlib.md5(
        snapshot_payload.encode("utf-8")
    ).hexdigest()

    if not metadata:
        print("[METADATA] No eligible features for this process date")
        return [], metadata_snapshot_id

    validate_metadata(metadata, process_date)

    print("[METADATA] eligible_features={0}".format(len(metadata)))
    print("[METADATA] snapshot_id={0}".format(metadata_snapshot_id))

    return metadata, metadata_snapshot_id


def load_metadata(
    spark,
    oracle_url,
    oracle_user,
    oracle_password,
    oracle_metadata_table,
    oracle_group_table,
    oracle_driver,
    entity_cd,
    process_date,
    target_table=None
):
    return load_oracle_metadata_snapshot(
        spark=spark,
        oracle_url=oracle_url,
        oracle_user=oracle_user,
        oracle_password=oracle_password,
        oracle_metadata_table=oracle_metadata_table,
        oracle_group_table=oracle_group_table,
        oracle_driver=oracle_driver,
        entity_cd=entity_cd,
        process_date=process_date,
        target_table=target_table
    )

def validate_metadata(metadata, process_date):
    entity_keys = set()
    target_tables = set()
    target_paths = set()
    output_columns = set()
    base_group_codes = set()

    for m in metadata:
        feature_type = m.get("feature_type")
        feature_cd = m.get("feature_cd")
        feature_status = (m.get("feature_status") or "").upper()
        feature_version = int(m.get("feature_version") or 1)
        effective_start_dt = m.get("effective_start_dt")
        effective_end_dt = m.get("effective_end_dt")

        if feature_status not in SUPPORTED_FEATURE_STATUSES:
            raise ValueError(
                "Unsupported feature_status {0} for feature {1}".format(
                    feature_status,
                    feature_cd
                )
            )

        if feature_version < 1:
            raise ValueError(
                "feature_version must be >= 1 for feature {0}".format(
                    feature_cd
                )
            )

        if (
            effective_start_dt is not None
            and effective_end_dt is not None
            and int(effective_start_dt) > int(effective_end_dt)
        ):
            raise ValueError(
                "effective_start_dt cannot be after effective_end_dt for "
                "feature {0}".format(feature_cd)
            )

        if feature_status == "RETIRED" and effective_end_dt is None:
            raise ValueError(
                "RETIRED feature {0} must have effective_end_dt so that "
                "historical reruns remain deterministic".format(feature_cd)
            )

        if feature_type not in SUPPORTED_FEATURE_TYPES:
            raise ValueError(
                "Unsupported feature_type {0} for feature {1}".format(
                    feature_type,
                    feature_cd
                )
            )

        output_column = m.get("output_column")
        if not output_column:
            raise ValueError(
                "output_column is required for feature {0}".format(feature_cd)
            )

        if output_column.lower() in output_columns:
            raise ValueError(
                "Duplicate output_column eligible on process_date {0}: {1}. "
                "This usually means two feature versions have overlapping "
                "effective-date ranges.".format(
                    process_date,
                    output_column
                )
            )
        output_columns.add(output_column.lower())

        if feature_type == "DERIVED_EXPRESSION":
            # Derived features are calculated after all base groups have been
            # assembled. They therefore do not require a physical source.
            continue

        if not m.get("execution_group_cd"):
            raise ValueError(
                "execution_group_cd is required for base feature {0}".format(
                    feature_cd
                )
            )

        if m.get("group_is_active") != 1:
            raise ValueError(
                "Execution group {0} is missing or inactive for feature {1}".format(
                    m.get("execution_group_cd"),
                    feature_cd
                )
            )

        required_group_fields = [
            "entity_key",
            "source_table",
            "source_date_col",
            "target_table",
            "target_path"
        ]

        for field_name in required_group_fields:
            if not m.get(field_name):
                raise ValueError(
                    "{0} must be defined in FEATURE_EXECUTION_GROUP for "
                    "group {1} (feature {2})".format(
                        field_name,
                        m.get("execution_group_cd"),
                        feature_cd
                    )
                )

        base_group_codes.add(m.get("execution_group_cd"))
        entity_keys.add(m.get("entity_key"))
        target_tables.add(m.get("target_table"))
        target_paths.add(m.get("target_path"))

    if not base_group_codes:
        raise ValueError("At least one active base execution group is required")

    if len(entity_keys) != 1:
        raise ValueError(
            "All active execution groups for one entity matrix must use the "
            "same entity_key. Found: {0}".format(sorted(list(entity_keys)))
        )

    if len(target_tables) != 1:
        raise ValueError(
            "All active execution groups for one entity matrix must use the "
            "same target_table. Found: {0}".format(
                sorted(list(target_tables))
            )
        )

    if len(target_paths) != 1:
        raise ValueError(
            "All active execution groups for one entity matrix must use the "
            "same target_path. Found: {0}".format(
                sorted(list(target_paths))
            )
        )


def split_metadata(metadata):
    base_features = []
    derived_features = []

    for m in metadata:
        if m["feature_type"] == "DERIVED_EXPRESSION":
            derived_features.append(m)
        else:
            base_features.append(m)

    return base_features, derived_features


def group_base_features(base_features):
    groups = {}

    for m in base_features:
        group_cd = m["execution_group_cd"]

        # Physical execution properties are owned by FEATURE_EXECUTION_GROUP.
        # They are repeated here only because load_metadata joined the two
        # metadata tables for runtime convenience.
        if group_cd not in groups:
            groups[group_cd] = {
                "group_cd": group_cd,
                "entity_key": m["entity_key"],
                "source_table": m["source_table"],
                "source_date_col": m["source_date_col"],
                "target_table": m["target_table"],
                "target_path": m["target_path"],
                "execution_order": int(m.get("group_execution_order") or 0),
                "features": []
            }

        groups[group_cd]["features"].append(m)

    return groups


# ----------------------------------------------------------------------
# COLUMN / EXPRESSION HELPERS
# ----------------------------------------------------------------------

def sql_expr_or_default(expression, default_expression):
    if expression is None:
        return F.expr(default_expression)

    expression = str(expression).strip()
    if expression == "":
        return F.expr(default_expression)

    return F.expr(expression)


def build_condition(feature, process_date):
    date_col = F.col(feature["source_date_col"])

    lookback_days = feature.get("lookback_days")
    if lookback_days is None:
        lookback_days = 0

    start_dt = subtract_days(process_date, int(lookback_days) - 1) \
        if int(lookback_days) > 0 else int(process_date)

    date_condition = (
        (date_col >= F.lit(int(start_dt))) &
        (date_col <= F.lit(int(process_date)))
    )

    extra_condition = feature.get("condition_expression")
    if extra_condition is not None and str(extra_condition).strip() != "":
        date_condition = date_condition & F.expr(str(extra_condition))

    return date_condition


def source_date_as_date(source_date_col):
    # Converts an INT/string YYYYMMDD column into Spark DateType.
    return F.to_date(
        F.from_unixtime(
            F.unix_timestamp(
                F.col(source_date_col).cast("string"),
                "yyyyMMdd"
            )
        )
    )


def date_int_column_to_date(column):
    return F.to_date(
        F.from_unixtime(
            F.unix_timestamp(
                column.cast("string"),
                "yyyyMMdd"
            )
        )
    )


def cast_output(column, output_data_type):
    if output_data_type is None:
        return column

    output_data_type = str(output_data_type).strip()
    if output_data_type == "":
        return column

    return column.cast(output_data_type)


# ----------------------------------------------------------------------
# FEATURE BUILDERS
# ----------------------------------------------------------------------

def require_value_expression(feature):
    expression = feature.get("value_expression")
    if expression is None or str(expression).strip() == "":
        raise ValueError(
            "value_expression is required for {0}".format(
                feature["feature_cd"]
            )
        )
    return F.expr(str(expression))


def feature_window_start(feature, process_date):
    lookback_days = int(feature.get("lookback_days") or 1)
    return subtract_days(process_date, lookback_days - 1)


def safe_divide(numerator, denominator):
    return F.when(
        denominator.isNotNull() & (denominator != F.lit(0)),
        numerator / denominator
    ).otherwise(F.lit(None).cast("double"))


def build_slope_expression(feature, process_date, condition, value_col):
    """
    Ordinary least-squares slope of y=value_expression against elapsed day x.

    IMPORTANT: For telecom usage/revenue trends this template should normally
    point to an entity-day pre-aggregated source (one row per entity/date).
    If the source has many event rows per entity/date, the slope is event-
    weighted rather than the slope of daily totals.
    """
    start_dt = feature_window_start(feature, process_date)
    start_date_col = F.to_date(F.lit(parse_yyyymmdd(start_dt).isoformat()))
    x_col = (
        F.datediff(
            source_date_as_date(feature["source_date_col"]),
            start_date_col
        ).cast("double") + F.lit(1.0)
    )

    x = F.when(condition, x_col)
    y = F.when(condition, value_col.cast("double"))

    n = F.sum(F.when(condition & value_col.isNotNull(), F.lit(1.0)).otherwise(F.lit(0.0)))
    sum_x = F.sum(F.when(condition & value_col.isNotNull(), x_col).otherwise(F.lit(0.0)))
    sum_y = F.sum(F.when(condition & value_col.isNotNull(), value_col.cast("double")).otherwise(F.lit(0.0)))
    sum_xy = F.sum(F.when(condition & value_col.isNotNull(), x_col * value_col.cast("double")).otherwise(F.lit(0.0)))
    sum_x2 = F.sum(F.when(condition & value_col.isNotNull(), x_col * x_col).otherwise(F.lit(0.0)))

    numerator = (n * sum_xy) - (sum_x * sum_y)
    denominator = (n * sum_x2) - (sum_x * sum_x)

    return safe_divide(numerator, denominator)


def build_ordered_value_aggregate(feature, process_date, value_col, first):
    """Select a value from the earliest or latest qualifying date."""
    condition = build_condition(feature, process_date)
    date_col = date_int_column_to_date(
        F.col(feature["source_date_col"])
    )
    ordered_value = F.when(
        condition & value_col.isNotNull(),
        F.struct(
            date_col.alias("__date"),
            value_col.alias("__value")
        )
    )

    if first:
        selected = F.min(ordered_value)
    else:
        selected = F.max(ordered_value)

    return selected.getField("__value")


def build_recent_vs_prior_ratio(feature, process_date, value_col):
    """
    Ratio of recent-period sum to the immediately preceding period sum.

    feature_param_1 = number of recent days
    feature_param_2 = number of prior days (defaults to feature_param_1)

    Example: 7 / 7 compares last 7 days with preceding 7 days.
    """
    recent_days = int(feature.get("feature_param_1") or 7)
    prior_days = int(feature.get("feature_param_2") or recent_days)

    process_dt = parse_yyyymmdd(process_date)
    recent_start = format_yyyymmdd(
        process_dt - datetime.timedelta(days=recent_days - 1)
    )
    prior_end = format_yyyymmdd(
        process_dt - datetime.timedelta(days=recent_days)
    )
    prior_start = format_yyyymmdd(
        process_dt - datetime.timedelta(days=recent_days + prior_days - 1)
    )

    date_col = F.col(feature["source_date_col"])
    base_extra = feature.get("condition_expression")

    recent_condition = (
        (date_col >= F.lit(int(recent_start))) &
        (date_col <= F.lit(int(process_date)))
    )
    prior_condition = (
        (date_col >= F.lit(int(prior_start))) &
        (date_col <= F.lit(int(prior_end)))
    )

    if base_extra is not None and str(base_extra).strip() != "":
        extra = F.expr(str(base_extra))
        recent_condition = recent_condition & extra
        prior_condition = prior_condition & extra

    recent_sum = F.sum(
        F.when(recent_condition, value_col.cast("double")).otherwise(F.lit(0.0))
    )
    prior_sum = F.sum(
        F.when(prior_condition, value_col.cast("double")).otherwise(F.lit(0.0))
    )

    return safe_divide(recent_sum, prior_sum)


def build_recent_vs_prior_distinct_ratio(feature, process_date, value_col):
    """
    Ratio of recent-period distinct count to the immediately preceding period
    distinct count.

    feature_param_1 = number of recent days
    feature_param_2 = number of prior days (defaults to feature_param_1)
    """
    recent_days = int(feature.get("feature_param_1") or 7)
    prior_days = int(feature.get("feature_param_2") or recent_days)

    process_dt = parse_yyyymmdd(process_date)
    recent_start = format_yyyymmdd(
        process_dt - datetime.timedelta(days=recent_days - 1)
    )
    prior_end = format_yyyymmdd(
        process_dt - datetime.timedelta(days=recent_days)
    )
    prior_start = format_yyyymmdd(
        process_dt - datetime.timedelta(days=recent_days + prior_days - 1)
    )

    date_col = F.col(feature["source_date_col"])
    base_extra = feature.get("condition_expression")

    recent_condition = (
        (date_col >= F.lit(int(recent_start))) &
        (date_col <= F.lit(int(process_date)))
    )
    prior_condition = (
        (date_col >= F.lit(int(prior_start))) &
        (date_col <= F.lit(int(prior_end)))
    )

    if base_extra is not None and str(base_extra).strip() != "":
        extra = F.expr(str(base_extra))
        recent_condition = recent_condition & extra
        prior_condition = prior_condition & extra

    recent_distinct = F.countDistinct(
        F.when(recent_condition, value_col)
    )
    prior_distinct = F.countDistinct(
        F.when(prior_condition, value_col)
    )

    return safe_divide(recent_distinct, prior_distinct)


def build_aggregate_expression(feature, process_date):
    feature_type = feature["feature_type"]
    output_column = feature["output_column"]
    condition = build_condition(feature, process_date)
    value_expression = feature.get("value_expression")

    value_types = (
        "SUM_LOOKBACK",
        "AVG_LOOKBACK",
        "MIN_LOOKBACK",
        "MAX_LOOKBACK",
        "COUNT_DISTINCT_LOOKBACK",
        "APPROX_COUNT_DISTINCT_LOOKBACK",
        "STDDEV_LOOKBACK",
        "VARIANCE_LOOKBACK",
        "RANGE_LOOKBACK",
        "COEFF_VAR_LOOKBACK",
        "SLOPE_LOOKBACK",
        "RECENT_VS_PRIOR_RATIO",
        "RECENT_VS_PRIOR_DISTINCT_RATIO",
        "FIRST_VALUE_LOOKBACK",
        "LAST_VALUE_LOOKBACK",
        "CHANGE_LOOKBACK",
        "GROWTH_LOOKBACK",
        "LOOKBACK_FLAG",
        "THRESHOLD_FLAG"
    )

    if feature_type in value_types:
        value_col = require_value_expression(feature)
    elif feature_type == "COUNT_LOOKBACK":
        value_col = F.lit(1)

    if feature_type == "SUM_LOOKBACK":
        expr_col = F.sum(
            F.when(condition, value_col).otherwise(F.lit(0))
        )

    elif feature_type == "AVG_LOOKBACK":
        expr_col = F.avg(F.when(condition, value_col))

    elif feature_type == "MIN_LOOKBACK":
        expr_col = F.min(F.when(condition, value_col))

    elif feature_type == "MAX_LOOKBACK":
        expr_col = F.max(F.when(condition, value_col))

    elif feature_type == "COUNT_LOOKBACK":
        expr_col = F.sum(
            F.when(condition, F.lit(1)).otherwise(F.lit(0))
        )

    elif feature_type == "COUNT_DISTINCT_LOOKBACK":
        expr_col = F.countDistinct(F.when(condition, value_col))

    elif feature_type == "APPROX_COUNT_DISTINCT_LOOKBACK":
        rsd_raw = feature.get("feature_param_1")
        try:
            rsd = float(rsd_raw) if rsd_raw is not None else 0.05
        except (TypeError, ValueError):
            raise ValueError(
                "feature_param_1 must be a numeric rsd for feature {0}".format(
                    feature["feature_cd"]
                )
            )

        if rsd <= 0.0 or rsd > 0.39:
            raise ValueError(
                "feature_param_1 rsd must be > 0 and <= 0.39 for feature {0}".format(
                    feature["feature_cd"]
                )
            )

        expr_col = F.approx_count_distinct(
            F.when(condition, value_col),
            rsd
        )

    elif feature_type == "STDDEV_LOOKBACK":
        expr_col = F.stddev_samp(F.when(condition, value_col.cast("double")))

    elif feature_type == "VARIANCE_LOOKBACK":
        expr_col = F.var_samp(F.when(condition, value_col.cast("double")))

    elif feature_type == "RANGE_LOOKBACK":
        filtered_value = F.when(condition, value_col.cast("double"))
        expr_col = F.max(filtered_value) - F.min(filtered_value)

    elif feature_type == "COEFF_VAR_LOOKBACK":
        filtered_value = F.when(condition, value_col.cast("double"))
        avg_value = F.avg(filtered_value)
        std_value = F.stddev_samp(filtered_value)
        expr_col = safe_divide(std_value, F.abs(avg_value))

    elif feature_type == "ACTIVE_DAYS_LOOKBACK":
        expr_col = F.countDistinct(
            F.when(condition, F.col(feature["source_date_col"]))
        )

    elif feature_type == "ACTIVITY_RATE_LOOKBACK":
        active_days = F.countDistinct(
            F.when(condition, F.col(feature["source_date_col"]))
        ).cast("double")
        lookback_days = float(int(feature.get("lookback_days") or 1))
        expr_col = active_days / F.lit(lookback_days)

    elif feature_type == "INACTIVE_DAYS_LOOKBACK":
        active_days = F.countDistinct(
            F.when(condition, F.col(feature["source_date_col"]))
        )
        lookback_days = int(feature.get("lookback_days") or 1)
        expr_col = F.lit(lookback_days) - active_days

    elif feature_type == "FLAG_ACTIVE_IN_PERIOD":
        expr_col = F.max(
            F.when(condition, F.lit(1)).otherwise(F.lit(0))
        )

    elif feature_type == "LAST_ACTIVITY_DATE":
        expr_col = F.max(
            F.when(condition, F.col(feature["source_date_col"]))
        )

    elif feature_type == "FIRST_ACTIVITY_DATE":
        expr_col = F.min(
            F.when(condition, F.col(feature["source_date_col"]))
        )

    elif feature_type == "DAYS_SINCE_LAST_ACTIVITY":
        last_date_int = F.max(
            F.when(condition, F.col(feature["source_date_col"]))
        )
        last_date = date_int_column_to_date(last_date_int)
        process_date_col = F.to_date(F.lit(process_date_iso(process_date)))
        expr_col = F.datediff(process_date_col, last_date)

    elif feature_type == "SLOPE_LOOKBACK":
        expr_col = build_slope_expression(
            feature,
            process_date,
            condition,
            value_col
        )

    elif feature_type == "RECENT_VS_PRIOR_RATIO":
        expr_col = build_recent_vs_prior_ratio(
            feature,
            process_date,
            value_col
        )

    elif feature_type == "RECENT_VS_PRIOR_DISTINCT_RATIO":
        expr_col = build_recent_vs_prior_distinct_ratio(
            feature,
            process_date,
            value_col
        )

    elif feature_type == "FIRST_VALUE_LOOKBACK":
        expr_col = build_ordered_value_aggregate(
            feature, process_date, value_col, True
        )

    elif feature_type == "LAST_VALUE_LOOKBACK":
        expr_col = build_ordered_value_aggregate(
            feature, process_date, value_col, False
        )

    elif feature_type == "CHANGE_LOOKBACK":
        first_value = build_ordered_value_aggregate(
            feature, process_date, value_col, True
        )
        last_value = build_ordered_value_aggregate(
            feature, process_date, value_col, False
        )
        expr_col = last_value.cast("double") - first_value.cast("double")

    elif feature_type == "GROWTH_LOOKBACK":
        first_value = build_ordered_value_aggregate(
            feature, process_date, value_col, True
        )
        last_value = build_ordered_value_aggregate(
            feature, process_date, value_col, False
        )
        delta = last_value.cast("double") - first_value.cast("double")
        expr_col = safe_divide(delta, F.abs(first_value.cast("double")))

    elif feature_type == "LOOKBACK_FLAG":
        expr_col = F.max(F.when(condition, F.lit(1)).otherwise(F.lit(0)))

    elif feature_type == "THRESHOLD_FLAG":
        # feature_param_1 is treated as numeric threshold
        threshold = feature.get("feature_param_1")
        try:
            thr_val = float(threshold) if threshold is not None else None
        except Exception:
            thr_val = None

        if thr_val is None:
            # If threshold not provided, fall back to LOOKBACK_FLAG behavior
            expr_col = F.max(F.when(condition, F.lit(1)).otherwise(F.lit(0)))
        else:
            expr_col = F.max(
                F.when(condition & (require_value_expression(feature).cast("double") >= F.lit(thr_val)), F.lit(1)).otherwise(F.lit(0))
            )

    else:
        raise ValueError(
            "Feature type cannot be aggregated here: {0}".format(feature_type)
        )

    return cast_output(
        expr_col,
        feature.get("output_data_type")
    ).alias(output_column)


def build_consecutive_unreachable_days_feature(source_df, feature, process_date):
    """Return the longest consecutive inactive-day run per entity."""
    entity_key = feature["entity_key"]
    output_column = feature["output_column"]
    lookback_days = int(feature.get("lookback_days") or 1)

    start_dt = subtract_days(process_date, lookback_days - 1)
    start_date = F.to_date(F.lit(parse_yyyymmdd(start_dt).isoformat()))
    end_date = F.to_date(F.lit(process_date_iso(process_date)))

    # Keep entities present in the source window even when none of their rows
    # satisfy the optional activity condition.
    entities = source_df.select(F.col(entity_key)).distinct()
    condition = build_condition(feature, process_date)

    active_dates = (
        source_df
        .where(condition)
        .select(
            F.col(entity_key),
            date_int_column_to_date(
                F.col(feature["source_date_col"])
            ).alias("__active_date")
        )
        .where(F.col("__active_date").isNotNull())
        .distinct()
    )

    active_window = (
        Window
        .partitionBy(entity_key)
        .orderBy(F.col("__active_date"))
    )

    gaps = (
        active_dates
        .withColumn("__previous_date", F.lag("__active_date").over(active_window))
        .withColumn(
            "__internal_gap",
            F.datediff(
                F.col("__active_date"),
                F.col("__previous_date")
            ) - F.lit(1)
        )
    )

    gap_summary = (
        gaps
        .groupBy(entity_key)
        .agg(
            F.max("__internal_gap").alias("__internal_gap"),
            F.min("__active_date").alias("__first_active_date"),
            F.max("__active_date").alias("__last_active_date")
        )
        .withColumn(
            "__leading_gap",
            F.datediff(F.col("__first_active_date"), start_date)
        )
        .withColumn(
            "__trailing_gap",
            F.datediff(end_date, F.col("__last_active_date"))
        )
        .withColumn(
            "__max_gap",
            F.greatest(
                F.coalesce(F.col("__internal_gap"), F.lit(0)),
                F.coalesce(F.col("__leading_gap"), F.lit(0)),
                F.coalesce(F.col("__trailing_gap"), F.lit(0))
            )
        )
        .select(entity_key, "__max_gap")
    )

    return (
        entities
        .join(gap_summary, on=entity_key, how="left_outer")
        .select(
            entity_key,
            F.coalesce(
                F.col("__max_gap"),
                F.lit(lookback_days)
            ).cast("int").alias(output_column)
        )
    )


def build_ranked_set_feature(source_df, feature, process_date):
    """Return the top 100 or all distinct values per entity, ranked by score.

    category_expression identifies items; value_expression optionally supplies
    the measure to sum instead of counting rows.
    """
    entity_key = feature["entity_key"]
    output_column = feature["output_column"]
    category_expression = feature.get("category_expression")
    value_expression = feature.get("value_expression")

    if category_expression is None or str(category_expression).strip() == "":
        raise ValueError(
            "category_expression is required for {0}".format(
                feature["feature_cd"]
            )
        )

    item_col = F.expr(str(category_expression)).cast("string")
    measure_by_sum = (
        value_expression is not None
        and str(value_expression).strip() != ""
    )
    if measure_by_sum:
        measure_col = F.expr(str(value_expression)).cast("double")

    condition = build_condition(feature, process_date)
    selected_columns = [
        F.col(entity_key),
        item_col.alias("__value")
    ]
    if measure_by_sum:
        selected_columns.append(measure_col.alias("__measure"))

    selected = (
        source_df
        .where(condition)
        .select(*selected_columns)
        .where(F.col("__value").isNotNull())
    )

    if measure_by_sum:
        selected = selected.where(F.col("__measure").isNotNull())
        scores = (
            selected
            .groupBy(entity_key, "__value")
            .agg(
                F.coalesce(
                    F.sum("__measure"),
                    F.lit(0.0)
                ).alias("__score")
            )
        )
    else:
        scores = (
            selected
            .groupBy(entity_key, "__value")
            .agg(F.count(F.lit(1)).alias("__score"))
        )

    order = [
        F.col("__score").desc(),
        F.col("__value").asc()
    ]
    ranking_window = Window.partitionBy(entity_key).orderBy(*order)
    values_window = (
        Window
        .partitionBy(entity_key)
        .orderBy(*order)
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    )

    ranked = scores.withColumn("__rank", F.row_number().over(ranking_window))
    if feature["feature_type"] == "COLLECT_SET_LOOKBACK":
        ranked = ranked.where(F.col("__rank") <= F.lit(10))

    return (
        ranked
        .withColumn(
            output_column,
            F.collect_list(F.col("__value")).over(values_window)
        )
        .where(F.col("__rank") == F.lit(1))
        .select(entity_key, output_column)
    )


def build_special_categorical_feature(source_df, feature, process_date):
    """
    Build telecom categorical-distribution features.

        TOP_VALUE_LOOKBACK examples:
            - most frequently purchased product
            - highest-usage cell
            - most common device

        TOP_VALUE_SHARE_LOOKBACK examples:
      - share of traffic on dominant cell
      - share of usage on primary IMEI
      - share of recharge value on favorite denomination/product

    CATEGORY_ENTROPY_LOOKBACK examples:
      - cell mobility diversity
      - device diversity
      - product/recharge diversity

    category_expression identifies the category (cell_id, imei, product_cd...).
    value_expression is the measure to sum. If null, row frequency is used.
    """
    entity_key = feature["entity_key"]
    category_expression = feature.get("category_expression")

    if category_expression is None or str(category_expression).strip() == "":
        raise ValueError(
            "category_expression is required for {0}".format(
                feature["feature_cd"]
            )
        )

    condition = build_condition(feature, process_date)
    category_col = F.expr(str(category_expression)).alias("__category")

    value_expression = feature.get("value_expression")
    if value_expression is None or str(value_expression).strip() == "":
        measure_col = F.lit(1.0)
    else:
        measure_col = F.expr(str(value_expression)).cast("double")

    filtered = (
        source_df
        .where(condition)
        .select(
            F.col(entity_key),
            category_col,
            measure_col.alias("__measure")
        )
        .where(F.col("__category").isNotNull())
    )

    category_agg = (
        filtered
        .groupBy(entity_key, "__category")
        .agg(F.sum("__measure").alias("__category_measure"))
    )

    feature_type = feature["feature_type"]
    output_column = feature["output_column"]

    if feature_type == "TOP_VALUE_LOOKBACK":
        result = (
            category_agg
            .groupBy(entity_key)
            .agg(
                F.max(
                    F.struct(
                        F.col("__category_measure"),
                        F.col("__category")
                    )
                ).alias("__top")
            )
            .select(
                entity_key,
                F.col("__top").getField("__category").alias(output_column)
            )
        )

    elif feature_type == "TOP_VALUE_SHARE_LOOKBACK":
        result = (
            category_agg
            .groupBy(entity_key)
            .agg(
                F.max("__category_measure").alias("__top_measure"),
                F.sum("__category_measure").alias("__total_measure")
            )
            .withColumn(
                output_column,
                safe_divide(
                    F.col("__top_measure"),
                    F.col("__total_measure")
                )
            )
            .select(entity_key, output_column)
        )

    elif feature_type == "CATEGORY_ENTROPY_LOOKBACK":
        totals = (
            category_agg
            .groupBy(entity_key)
            .agg(F.sum("__category_measure").alias("__total_measure"))
        )

        probabilities = (
            category_agg
            .join(totals, on=entity_key, how="inner")
            .withColumn(
                "__p",
                safe_divide(
                    F.col("__category_measure"),
                    F.col("__total_measure")
                )
            )
        )

        result = (
            probabilities
            .groupBy(entity_key)
            .agg(
                (-F.sum(
                    F.when(
                        F.col("__p") > F.lit(0.0),
                        F.col("__p") * F.log(F.col("__p"))
                    ).otherwise(F.lit(0.0))
                )).alias(output_column)
            )
        )
    elif feature_type == "BUCKET":
        # feature_param_1: comma-separated numeric bucket boundaries, e.g. "10,20,50"
        # We compute a bucket index per row based on __measure and pick the
        # bucket with largest total measure per entity (similar to TOP_VALUE_SHARE).
        boundaries_raw = feature.get("feature_param_1")
        if boundaries_raw is None or str(boundaries_raw).strip() == "":
            raise ValueError(
                "feature_param_1 (comma-separated boundaries) is required for BUCKET"
            )

        try:
            boundaries = [float(x.strip()) for x in str(boundaries_raw).split(",") if x.strip() != ""]
            boundaries = sorted(boundaries)
        except Exception:
            raise ValueError("Invalid bucket boundaries for feature {0}".format(feature["feature_cd"]))

        # build bucket expression: string bucket ids '0','1',... for ranges
        bucket_expr = None
        prev_bound = None
        for i, bound in enumerate(boundaries):
            if prev_bound is None:
                cond = (F.col("__measure") <= F.lit(bound))
            else:
                cond = (F.col("__measure") > F.lit(prev_bound)) & (F.col("__measure") <= F.lit(bound))

            if bucket_expr is None:
                bucket_expr = F.when(cond, F.lit(str(i)))
            else:
                bucket_expr = bucket_expr.when(cond, F.lit(str(i)))

            prev_bound = bound

        # anything above last boundary goes to last bucket index
        last_bucket = str(len(boundaries))
        if bucket_expr is None:
            bucket_expr = F.lit(last_bucket)
        else:
            bucket_expr = bucket_expr.otherwise(F.lit(last_bucket))

        bucket_col = bucket_expr.alias("__bucket")

        bucketed = (
            filtered
            .withColumn("__measure", F.col("__measure"))
            .withColumn("__bucket", bucket_col)
        )

        bucket_agg = (
            bucketed
            .groupBy(entity_key, "__bucket")
            .agg(F.sum("__measure").alias("__bucket_measure"))
        )

        result = (
            bucket_agg
            .groupBy(entity_key)
            .agg(F.max(F.struct(F.col("__bucket_measure"), F.col("__bucket"))).alias("__top"))
            .select(entity_key, F.col("__top").getField("__bucket").alias(output_column))
        )

    else:
        raise ValueError(
            "Unsupported special categorical feature {0}".format(
                feature_type
            )
        )

        bucketed = (
            filtered
            .withColumn("__measure", F.col("__measure"))
            .withColumn("__bucket", bucket_col)
        )

        bucket_agg = (
            bucketed
            .groupBy(entity_key, "__bucket")
            .agg(F.sum("__measure").alias("__bucket_measure"))
        )

        result = (
            bucket_agg
            .groupBy(entity_key)
            .agg(F.max(F.struct(F.col("__bucket_measure"), F.col("__bucket"))).alias("__top"))
            .select(entity_key, F.col("__top").getItem(1).alias(output_column))
        )

    if feature.get("output_data_type"):
        result = result.withColumn(
            output_column,
            F.col(output_column).cast(feature["output_data_type"])
        )

    return result


# ----------------------------------------------------------------------
# EXECUTION GROUP
# ----------------------------------------------------------------------

def execute_group(spark, group_cd, group_info, process_date, stage_root):
    features = group_info["features"]

    source_table = group_info["source_table"]
    entity_key = group_info["entity_key"]
    source_date_col = group_info["source_date_col"]

    max_lookback = 1
    for feature in features:
        feature_type = feature["feature_type"]

        if feature_type in (
            "RECENT_VS_PRIOR_RATIO",
            "RECENT_VS_PRIOR_DISTINCT_RATIO"
        ):
            recent_days = int(feature.get("feature_param_1") or 7)
            prior_days = int(feature.get("feature_param_2") or recent_days)
            days = recent_days + prior_days
        else:
            days = feature.get("lookback_days")
            if days is None:
                days = 1

        max_lookback = max(max_lookback, int(days))

    global_start_dt = subtract_days(process_date, max_lookback - 1)

    print(
        "[GROUP {0}] source={1}, entity_key={2}, "
        "window={3}..{4}, features={5}".format(
            group_cd,
            source_table,
            entity_key,
            global_start_dt,
            process_date,
            len(features)
        )
    )

    source_df = (
        spark.table(source_table)
        .where(
            (F.col(source_date_col) >= F.lit(int(global_start_dt))) &
            (F.col(source_date_col) <= F.lit(int(process_date)))
        )
    )

    regular_features = []
    special_features = []

    for feature in features:
        if feature["feature_type"] in SPECIAL_GROUP_FEATURE_TYPES:
            special_features.append(feature)
        else:
            regular_features.append(feature)

    # Categorical features perform additional aggregations. Persisting avoids
    # repeatedly rescanning the Hive source when the group contains both
    # regular and special telecom features.
    if special_features:
        source_df = source_df.persist(StorageLevel.MEMORY_AND_DISK)

    result_df = None

    if regular_features:
        agg_expressions = []
        for feature in regular_features:
            agg_expressions.append(
                build_aggregate_expression(feature, process_date)
            )

        result_df = (
            source_df
            .groupBy(F.col(entity_key))
            .agg(*agg_expressions)
        )

    for feature in special_features:
        if feature["feature_type"] == "CONSECUTIVE_UNREACHABLE_DAYS":
            special_df = build_consecutive_unreachable_days_feature(
                source_df,
                feature,
                process_date
            )
        elif feature["feature_type"] in (
            "COLLECT_SET_LOOKBACK",
            "COLLECT_SET_ALL_LOOKBACK"
        ):
            special_df = build_ranked_set_feature(
                source_df,
                feature,
                process_date
            )
        else:
            special_df = build_special_categorical_feature(
                source_df,
                feature,
                process_date
            )

        if result_df is None:
            result_df = special_df
        else:
            result_df = result_df.join(
                special_df,
                on=entity_key,
                how="full_outer"
            )

    if result_df is None:
        raise RuntimeError(
            "Execution group {0} produced no features".format(group_cd)
        )

    stage_path = "{0}/{1}/tbl_dt={2}".format(
        stage_root.rstrip("/"),
        group_cd.lower(),
        process_date
    )

    (
        result_df
        .write
        .mode("overwrite")
        .parquet(stage_path)
    )

    if special_features:
        source_df.unpersist()

    print(
        "[GROUP {0}] written to {1}".format(
            group_cd,
            stage_path
        )
    )

    persisted_df = spark.read.parquet(stage_path)

    return {
        "group_cd": group_cd,
        "path": stage_path,
        "df": persisted_df
    }


# ----------------------------------------------------------------------
# FINAL ASSEMBLY
# ----------------------------------------------------------------------

def assemble_groups(group_results, entity_key, spark=None):
    """Assemble execution group outputs into a final matrix.

    To reduce expensive shuffles on large datasets, repartition each
    group's DataFrame by the `entity_key` using the cluster's
    `spark.sql.shuffle.partitions` setting (when `spark` is provided).
    This co-partitions the inputs and improves join performance.
    """
    if not group_results:
        raise RuntimeError("No execution group output to assemble")

    # Determine number of shuffle partitions if Spark session is available.
    shuffle_partitions = None
    if spark is not None:
        try:
            shuffle_partitions = int(spark.conf.get("spark.sql.shuffle.partitions"))
        except Exception:
            shuffle_partitions = None

    def repartition_by_key(df):
        if shuffle_partitions:
            return df.repartition(shuffle_partitions, F.col(entity_key))
        else:
            return df.repartition(F.col(entity_key))

    # Decide whether to broadcast small DataFrames to avoid expensive shuffles.
    # Threshold (rows) can be tuned via Spark conf `feature_engine.broadcast_row_threshold`.
    try:
        broadcast_threshold = int(spark.conf.get("feature_engine.broadcast_row_threshold")) if spark is not None else None
    except Exception:
        broadcast_threshold = None

    final_df = repartition_by_key(group_results[0]["df"])

    for result in group_results[1:]:
        other = repartition_by_key(result["df"])

        # If a broadcast threshold is configured and the other DataFrame is
        # small, broadcast it to avoid a large shuffle. Counting a small
        # result is usually cheaper than a full outer shuffle across nodes.
        try:
            do_broadcast = False
            if broadcast_threshold and other is not None:
                other_cached = other.cache()
                other_count = int(other_cached.count())
                if other_count <= broadcast_threshold:
                    do_broadcast = True
        except Exception:
            do_broadcast = False

        if do_broadcast:
            final_df = final_df.join(
                F.broadcast(other),
                on=entity_key,
                how="full_outer"
            )
        else:
            final_df = final_df.join(
                other,
                on=entity_key,
                how="full_outer"
            )

    return final_df


def apply_derived_features(df, derived_features):
    # execution_order controls dependency order between derived features.
    features = sorted(
        derived_features,
        key=lambda x: int(x.get("execution_order") or 0)
    )

    for feature in features:
        output_column = feature["output_column"]
        expression = feature.get("value_expression")

        if expression is None or str(expression).strip() == "":
            raise ValueError(
                "DERIVED_EXPRESSION requires value_expression for {0}".format(
                    feature["feature_cd"]
                )
            )

        column = F.expr(str(expression))
        column = cast_output(
            column,
            feature.get("output_data_type")
        )

        df = df.withColumn(output_column, column)

        print(
            "[DERIVED] {0} -> {1}".format(
                feature["feature_cd"],
                output_column
            )
        )

    return df


# ----------------------------------------------------------------------
# TARGET HIVE TABLE
# ----------------------------------------------------------------------

def spark_type_to_hive(data_type):
    if isinstance(data_type, T.ArrayType):
        return "ARRAY<{0}>".format(
            spark_type_to_hive(data_type.elementType)
        )
    if isinstance(data_type, T.StringType):
        return "STRING"
    if isinstance(data_type, T.IntegerType):
        return "INT"
    if isinstance(data_type, T.LongType):
        return "BIGINT"
    if isinstance(data_type, T.DoubleType):
        return "DOUBLE"
    if isinstance(data_type, T.FloatType):
        return "FLOAT"
    if isinstance(data_type, T.BooleanType):
        return "BOOLEAN"
    if isinstance(data_type, T.DateType):
        return "DATE"
    if isinstance(data_type, T.TimestampType):
        return "TIMESTAMP"
    if isinstance(data_type, T.ShortType):
        return "SMALLINT"
    if isinstance(data_type, T.ByteType):
        return "TINYINT"
    if isinstance(data_type, T.DecimalType):
        return "DECIMAL({0},{1})".format(
            data_type.precision,
            data_type.scale
        )

    raise ValueError(
        "Unsupported data type for Hive DDL: {0}".format(data_type)
    )


def table_exists(spark, table_name):
    try:
        spark.table(table_name).limit(1)
        return True
    except Exception:
        return False


def get_existing_columns(spark, table_name):
    schema = spark.table(table_name).schema
    return set([field.name.lower() for field in schema.fields])


def ensure_target_table(spark, target_table, target_path, final_df, entity_key):
    # tbl_dt is kept as a Hive partition column, not inside parquet files.
    fields = final_df.schema.fields

    if not table_exists(spark, target_table):
        column_defs = []

        for field in fields:
            if field.name.lower() == "tbl_dt":
                continue

            column_defs.append(
                "`{0}` {1}".format(
                    field.name,
                    spark_type_to_hive(field.dataType)
                )
            )

        ddl = """
            CREATE EXTERNAL TABLE IF NOT EXISTS {table}
            (
                {columns}
            )
            PARTITIONED BY (`tbl_dt` INT)
            STORED AS PARQUET
            LOCATION '{location}'
        """.format(
            table=target_table,
            columns=",\n".join(column_defs),
            location=target_path.rstrip("/").replace("'", "''")
        )

        print("[DDL] creating target table {0}".format(target_table))
        spark.sql(ddl)
        return

    # Add newly introduced feature columns without rebuilding the table.
    existing_columns = get_existing_columns(spark, target_table)
    additions = []

    for field in fields:
        if field.name.lower() == "tbl_dt":
            continue

        if field.name.lower() not in existing_columns:
            additions.append(
                "`{0}` {1}".format(
                    field.name,
                    spark_type_to_hive(field.dataType)
                )
            )

    if additions:
        alter_sql = """
            ALTER TABLE {table}
            ADD COLUMNS ({columns})
        """.format(
            table=target_table,
            columns=", ".join(additions)
        )

        print(
            "[DDL] adding feature columns to {0}: {1}".format(
                target_table,
                ", ".join(additions)
            )
        )
        spark.sql(alter_sql)


def delete_hdfs_path(spark, path):
    """Delete an HDFS path recursively. Used only after successful publish."""
    try:
        jvm = spark.sparkContext._jvm
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
        hdfs_path = jvm.org.apache.hadoop.fs.Path(path)

        if fs.exists(hdfs_path):
            deleted = fs.delete(hdfs_path, True)
            if deleted:
                print("[CLEANUP] deleted staging: {0}".format(path))
            else:
                print("[WARN] could not delete staging: {0}".format(path))
    except Exception as exc:
        # The feature matrix is already published. Cleanup failure should not
        # turn a successful feature build into a failed build.
        print("[WARN] staging cleanup failed for {0}: {1}".format(path, str(exc)))


def write_target_partition(
    spark,
    final_df,
    target_table,
    target_path,
    process_date
):
    partition_path = "{0}/tbl_dt={1}".format(
        target_path.rstrip("/"),
        process_date
    )

    print(
        "[TARGET] overwriting partition path {0}".format(
            partition_path
        )
    )

    # Direct HDFS path write avoids Hive dynamic-partition strict-mode issues.
    (
        final_df
        .write
        .mode("overwrite")
        .parquet(partition_path)
    )

    # Make Hive/Presto aware of the partition.
    add_partition_sql = """
        ALTER TABLE {table}
        ADD IF NOT EXISTS PARTITION (tbl_dt={tbl_dt})
    """.format(
        table=target_table,
        tbl_dt=int(process_date)
    )

    spark.sql(add_partition_sql)

    print(
        "[TARGET] partition registered: {0} tbl_dt={1}".format(
            target_table,
            process_date
        )
    )


# ----------------------------------------------------------------------
# ENGINE
# ----------------------------------------------------------------------

def run_engine(
    spark,
    process_date,
    entity_cd,
    oracle_url,
    oracle_user,
    oracle_password,
    oracle_metadata_table,
    oracle_group_table,
    oracle_driver,
    stage_root,
    target_table=None
):
    # Operational logging is intentionally kept in Spark/YARN application logs.
    # metadata_snapshot_id is printed for reproducibility; no persistent
    # FEATURE_EXECUTION_LOG is maintained.
    execution_id = "{0}_{1}_{2}".format(
        entity_cd.upper(), process_date, int(time.time())
    )

    metadata, metadata_snapshot_id = load_metadata(
        spark=spark,
        oracle_url=oracle_url,
        oracle_user=oracle_user,
        oracle_password=oracle_password,
        oracle_metadata_table=oracle_metadata_table,
        oracle_group_table=oracle_group_table,
        oracle_driver=oracle_driver,
        entity_cd=entity_cd,
        process_date=process_date,
        target_table=target_table
    )

    if not metadata:
        print("============================================================")
        print("FEATURE ENGINE - NOTHING TO EXECUTE")
        print("metadata_snapshot_id : {0}".format(metadata_snapshot_id))
        print("process_date : {0}".format(process_date))
        print("entity_cd    : {0}".format(entity_cd))
        print(
            "No feature is effective for this process date. "
            "No target partition was modified."
        )
        print("============================================================")
        return

    base_features, derived_features = split_metadata(metadata)
    groups = group_base_features(base_features)

    # Empty execution groups never reach this dictionary because metadata is
    # filtered as-of process_date before grouping. Therefore a group whose all
    # features are outside their effective windows is automatically skipped.

    first_group = sorted(
        groups.values(),
        key=lambda x: (x["execution_order"], x["group_cd"])
    )[0]

    entity_key = first_group["entity_key"]
    resolved_target_table = first_group["target_table"]
    target_path = first_group["target_path"]

    print("============================================================")
    print("FEATURE ENGINE")
    print("execution_id       : {0}".format(execution_id))
    print("metadata_snapshot  : {0}".format(metadata_snapshot_id))
    print("process_date       : {0}".format(process_date))
    print("entity_cd          : {0}".format(entity_cd))
    print("entity_key         : {0}".format(entity_key))
    print("target_table       : {0}".format(resolved_target_table))
    print("target_path        : {0}".format(target_path))
    print("execution_groups   : {0}".format(
        ", ".join(sorted(groups.keys()))
    ))
    status_counts = {}
    for m in metadata:
        s = m.get("feature_status") or "UNKNOWN"
        status_counts[s] = status_counts.get(s, 0) + 1
    print("eligible_features  : {0}".format(len(metadata)))
    print("lifecycle_statuses : {0}".format(
        ", ".join([
            "{0}={1}".format(k, status_counts[k])
            for k in sorted(status_counts.keys())
        ])
    ))
    print("============================================================")

    group_results = []

    ordered_group_codes = [
        x["group_cd"]
        for x in sorted(
            groups.values(),
            key=lambda g: (g["execution_order"], g["group_cd"])
        )
    ]

    for group_cd in ordered_group_codes:
        try:
            result = execute_group(
                spark=spark,
                group_cd=group_cd,
                group_info=groups[group_cd],
                process_date=process_date,
                stage_root="{0}/{1}".format(
                    stage_root.rstrip("/"),
                    entity_cd.lower()
                )
            )

            group_results.append(result)
            print("[GROUP {0}] completed successfully".format(group_cd))

        except Exception as exc:
            print("[GROUP {0}] FAILED: {1}".format(group_cd, str(exc)))
            traceback.print_exc()
            raise

    final_df = assemble_groups(
        group_results=group_results,
        entity_key=entity_key,
        spark=spark
    )

    final_df = apply_derived_features(
        final_df,
        derived_features
    )

    # Stable ordering: entity key first, then feature columns.
    # If metadata provides `column_order` (numeric), use it to order
    # output columns deterministically. Lower values appear earlier.
    ordered_columns = [entity_key]

    try:
        def _order_key(m):
            # column_order is optional; missing/empty -> large default
            v = m.get("column_order")
            if v is None or str(v).strip() == "":
                order_val = 999999
            else:
                try:
                    order_val = int(v)
                except Exception:
                    order_val = 999999

            # tie-breaker: execution_order then feature_cd for determinism
            exec_order = int(m.get("execution_order") or 0)
            feat_cd = str(m.get("feature_cd") or "")
            return (order_val, exec_order, feat_cd)

        metadata_sorted = sorted(metadata, key=_order_key)
    except Exception:
        metadata_sorted = metadata

    for m in metadata_sorted:
        output_column = m["output_column"]
        if output_column != entity_key and output_column in final_df.columns:
            ordered_columns.append(output_column)

    # Remove duplicates while preserving metadata order.
    seen = set()
    deduped_columns = []
    for c in ordered_columns:
        if c not in seen:
            deduped_columns.append(c)
            seen.add(c)

    final_df = final_df.select(*deduped_columns)

    ensure_target_table(
        spark=spark,
        target_table=resolved_target_table,
        target_path=target_path,
        final_df=final_df,
        entity_key=entity_key
    )

    write_target_partition(
        spark=spark,
        final_df=final_df,
        target_table=resolved_target_table,
        target_path=target_path,
        process_date=process_date
    )

    # Staging is deterministic and idempotent: rerunning the same
    # process_date/group overwrites the same path. Keep it on failure for
    # troubleshooting; delete it only after the complete matrix has been
    # successfully written and its Hive partition registered.
    print("[CLEANUP] final matrix published; removing staging")
    for result in group_results:
        delete_hdfs_path(spark, result["path"])

    print("============================================================")
    print("FEATURE ENGINE COMPLETED SUCCESSFULLY")
    print("execution_id : {0}".format(execution_id))
    print("target       : {0}".format(resolved_target_table))
    print("tbl_dt       : {0}".format(process_date))
    print("============================================================")


# ----------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(
        description="Metadata-driven Spark 2 feature engine with Oracle metadata control plane"
    )

    parser.add_argument(
        "--process-date",
        required=True,
        help="Snapshot date in YYYYMMDD format"
    )

    parser.add_argument(
        "--entity-cd",
        required=True,
        help="Entity code, e.g. CUSTOMER or DEVICE"
    )

    parser.add_argument(
        "--oracle-url",
        default=os.environ.get("FEATURE_ENGINE_ORACLE_URL"),
        help="Oracle JDBC URL. Can also be supplied through FEATURE_ENGINE_ORACLE_URL"
    )

    parser.add_argument(
        "--oracle-user",
        default=os.environ.get("FEATURE_ENGINE_ORACLE_USER"),
        help="Oracle metadata user. Can also be supplied through FEATURE_ENGINE_ORACLE_USER"
    )

    parser.add_argument(
        "--oracle-password-env",
        default=DEFAULT_ORACLE_PASSWORD_ENV,
        help="Environment variable containing the Oracle password"
    )

    parser.add_argument(
        "--oracle-metadata-table",
        default=DEFAULT_ORACLE_METADATA_TABLE,
        help="Oracle FEATURE_METADATA table, optionally schema-qualified"
    )

    parser.add_argument(
        "--oracle-group-table",
        default=DEFAULT_ORACLE_GROUP_TABLE,
        help="Oracle FEATURE_EXECUTION_GROUP table, optionally schema-qualified"
    )

    parser.add_argument(
        "--oracle-driver",
        default=DEFAULT_ORACLE_DRIVER,
        help="Oracle JDBC driver class"
    )

    parser.add_argument(
        "--stage-root",
        default=DEFAULT_STAGE_ROOT,
        help="HDFS staging root; deterministic by entity/group/process_date"
    )

    parser.add_argument(
        "--target-table",
        default=None,
        help="Optional target table filter"
    )

    return parser.parse_args()

def main():
    args = parse_args()

    # Validate process date immediately.
    parse_yyyymmdd(args.process_date)

    spark = build_spark_session(
        "FeatureEngine_{0}_{1}".format(
            args.entity_cd,
            args.process_date
        )
    )

    try:
        if not args.oracle_url:
            raise ValueError(
                "Oracle JDBC URL is required. Use --oracle-url or "
                "FEATURE_ENGINE_ORACLE_URL."
            )

        if not args.oracle_user:
            raise ValueError(
                "Oracle metadata user is required. Use --oracle-user or "
                "FEATURE_ENGINE_ORACLE_USER."
            )

        oracle_password = os.environ.get(args.oracle_password_env)
        if oracle_password is None:
            raise ValueError(
                "Oracle password environment variable {0} is not set.".format(
                    args.oracle_password_env
                )
            )

        run_engine(
            spark=spark,
            process_date=int(args.process_date),
            entity_cd=args.entity_cd,
            oracle_url=args.oracle_url,
            oracle_user=args.oracle_user,
            oracle_password=oracle_password,
            oracle_metadata_table=args.oracle_metadata_table,
            oracle_group_table=args.oracle_group_table,
            oracle_driver=args.oracle_driver,
            stage_root=args.stage_root,
            target_table=args.target_table
        )
    except Exception as exc:
        print("FEATURE ENGINE FAILED: {0}".format(str(exc)))
        traceback.print_exc()
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

