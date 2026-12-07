"""
Gold — gold_customer_360: pure transformation logic, no pipeline dependency.

Deliberately has NO `from pyspark import pipelines` import anywhere in this
file — see gold_revenue_logic.py's docstring for why that's a verified
requirement, not a preference.

as_of_date is a required parameter, not a hidden current_date() call — same
reasoning as stockout_threshold in gold_product_logic.py and sla_days in
gold_fulfillment_logic.py: a test can pin a fixed date and get a deterministic
days_since_last_order no matter what day it runs, while the wrapper
(gold_customer.py) supplies the real current date at pipeline runtime — the
one place in this project current_date() is allowed to appear. It accepts a
Python date or a Spark Column, so the wrapper can pass current_date()
explicitly.

SCD2: both customers and orders are filtered to current rows (__END_AT IS
NULL) before the join, so a superseded version of a customer (e.g. an old
loyalty tier) or of an order can never leak into the summary.
"""

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import col, count, datediff, lit, to_date
from pyspark.sql.functions import max as _max, sum as _sum


def compute_customer_360(
    customers_df: DataFrame,
    orders_df: DataFrame,
    as_of_date: "date | Column",
) -> DataFrame:
    as_of = as_of_date if isinstance(as_of_date, Column) else lit(as_of_date)

    customers_current = customers_df.filter(col("__END_AT").isNull())
    orders_current = orders_df.filter(col("__END_AT").isNull())

    order_summary = (
        orders_current
        .groupBy("customer_id")
        .agg(
            _sum("total_amount").alias("lifetime_value"),
            count("order_id").alias("order_count"),
            _max("order_date").alias("last_order_date"),
        )
    )

    return (
        customers_current
        .join(order_summary, "customer_id", "left")
        .withColumn(
            "days_since_last_order",
            datediff(as_of, to_date(col("last_order_date"))),
        )
        .select(
            "customer_id", "first_name", "last_name", "loyalty_tier",
            "lifetime_value", "order_count", "last_order_date", "days_since_last_order",
        )
    )
