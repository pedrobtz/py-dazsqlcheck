"""Month-end reports. Written in SQL by the finance team."""

from acme.lake import read_table
from pyspark.sql import DataFrame, SparkSession


def register(spark: SparkSession, *names: str) -> None:
    for name in names:
        read_table(name).createOrReplaceTempView(name)


def vat_report(spark: SparkSession, month: str) -> DataFrame:
    """VAT due per country for one month."""
    register(spark, "orders", "order_lines", "customers", "countries", "fx_rates")
    return spark.sql(
        f"""
        WITH sold AS (
            SELECT o.order_id, o.customer_id, o.currency, CAST(o.ordered_at AS DATE) AS day,
                   SUM(l.quantity * l.unit_price - COALESCE(l.discount, 0)) AS gross
            FROM orders o
            JOIN order_lines l ON l.order_id = o.order_id
            WHERE date_format(o.ordered_at, 'yyyy-MM') = '{month}'
              AND o.status <> 'cancelled'
            GROUP BY o.order_id, o.customer_id, o.currency, CAST(o.ordered_at AS DATE)
        )
        SELECT n.country_name,
               ROUND(SUM(s.gross * f.rate_to_eur), 2) AS gross_eur,
               ROUND(SUM(s.gross * f.rate_to_eur * n.vat_rate / (1 + n.vat_rate)), 2) AS vat_eur
        FROM sold s
        LEFT JOIN customers c ON c.customer_id = s.customer_id
        LEFT JOIN countries n USING (country_code)
        LEFT JOIN fx_rates f ON f.currency = s.currency AND f.rate_date = s.day
        GROUP BY n.country_name
        ORDER BY vat_eur DESC
        """
    )


def refund_rate(spark: SparkSession) -> DataFrame:
    """Share of the units sold that came back, per product."""
    register(spark, "order_lines", "refunds", "products")
    lines = spark.sql(
        """
        SELECT l.product_id, l.quantity AS sold, r.returned
        FROM order_lines l
        LEFT JOIN (
            SELECT order_id, line_no, SUM(quantity) AS returned
            FROM refunds GROUP BY order_id, line_no
        ) r ON r.order_id = l.order_id AND r.line_no = l.line_no
        """
    )
    lines.createOrReplaceTempView("line_returns")
    return spark.sql(
        """
        SELECT p.sku, p.product_name, SUM(x.sold) AS sold,
               COALESCE(SUM(x.returned), 0) / SUM(x.sold) AS refund_rate
        FROM line_returns x JOIN products p ON p.product_id = x.product_id
        GROUP BY p.sku, p.product_name
        HAVING SUM(x.sold) > 0
        """
    )
