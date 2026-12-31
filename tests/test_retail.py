"""The retail example: its own tests pass, and mistakes planted in its jobs are found."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

EXAMPLE = Path(__file__).parents[1] / "examples" / "retail"


def run(folder, *arguments):
    environment = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    return subprocess.run(
        [sys.executable, *arguments],
        cwd=folder,
        env=environment,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


@pytest.fixture
def copy(tmp_path):
    skip = shutil.ignore_patterns("__pycache__", ".pytest_cache")
    return Path(shutil.copytree(EXAMPLE, tmp_path / "retail", ignore=skip))


def test_the_example_passes(copy):
    done = run(copy, "-m", "pytest", "-q", "-p", "no:cacheprovider")
    assert done.returncode == 0, done.stdout


def test_the_contract_is_what_the_script_writes(copy):
    contract = copy / "contracts" / "retail.odcs.yaml"
    before = contract.read_text(encoding="utf-8")
    contract.unlink()
    done = run(copy, "make_contract.py")
    assert done.returncode == 0, done.stderr
    assert contract.read_text(encoding="utf-8") == before


def test_the_example_without_the_company_library(copy):
    shutil.rmtree(copy / "acme")
    with (copy / "pyproject.toml").open("a", encoding="utf-8") as file:
        file.write(
            '[tool.dazsqlcheck.readers]\n"acme.lake.read_table" = "{0}"\n'
            '[tool.dazsqlcheck.writers]\n"acme.lake.write_table" = "{1}"\n'
        )
    done = run(copy, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-k", "not in_full")
    failed = [line for line in done.stdout.splitlines() if line.startswith("FAILED")]
    assert len(failed) == 1, done.stdout
    assert "customers:refresh_customer_summary" in failed[0]
    assert "acme.lake.location is used" in done.stdout  # it is no reader and no writer


TYPO = "unknown-column"
JOIN = "undeclared-join"
MANY = "many-to-many"
TWICE = "fan-out"
KEY = "output-key"

# job, the text, the mistake, and the rule that finds it
FAULTS = [
    ("revenue:order_totals", 'on="order_id", how="inner"',
     'on=orders["customer_id"] == totals["order_id"], how="inner"', JOIN),
    ("revenue:order_totals", 'F.to_date("ordered_at")', 'F.to_date("order_at")', TYPO),
    ("revenue:category_sales", '== products["product_id"])', '== products["category_id"])', MANY),
    ("revenue:category_sales", 'F.avg("unit_price")', 'F.avg("price")', TYPO),
    ("revenue:revenue_vs_payments", '.join(lines, "order_id")',
     '.crossJoin(lines.drop("order_id"))', MANY),
    ("revenue:build_daily_revenue", '.cast("decimal(18,2)").alias("revenue_eur")',
     '.alias("revenue_eur")', "output-schema"),
    ("revenue:build_daily_revenue", 'F.count("*").alias("orders")', 'F.count("*").alias("order_count")',
     "output-schema"),
    ("revenue:revenue_vs_payments", 'F.max("paid_at")', 'F.max("settled_at")', TYPO),
    ("customers:segment_at_order", '"h.segment"', '"h.segmnt"', TYPO),
    ("customers:refresh_customer_summary", 'customers.join(activity, "customer_id", "left")',
     'customers.join(activity, customers.customer_id == activity.orders, "left")', JOIN),
    ("customers:first_and_last_order", 'Window.partitionBy("customer_id").orderBy(F.col',
     'Window.partitionBy("channel").orderBy(F.col', MANY),
    ("customers:refresh_customer_summary", '"t.customer_id = s.customer_id"',
     '"t.customer_id = s.orders"', JOIN),
    ("customers:refresh_customer_summary", "t.status <> s.status", "t.state <> s.status", TYPO),
    ("customers:refresh_customer_summary", '"orders", "last_ordered_at", "status")',
     '"orders", "status")', TYPO),
    ("customers:customers_without_orders", 'filter("marketing_opt_in")', 'filter("opt_in")', TYPO),
    ("customers:customers_without_orders", 'join(orders, "customer_id", "left_anti")',
     'join(orders, customers.customer_id == orders.order_id, "left_anti")', JOIN),
    ("web:sessions", 'F.lag("event_at")', 'F.lag("event_time")', TYPO),
    ("web:campaign_performance", 'F.sum("value")', 'F.sum("amount")', TYPO),
    ("web:funnel", 'F.col("purchase") / F.col("view")', 'F.col("purchases") / F.col("view")', TYPO),
    ("web:activity_feed", '"created_at", "customer_id")', '"signed_up", "customer_id")', TYPO),
    ("web:activity_feed", 'F.lit(kind).alias("kind")', "F.lit(kind).alias(kind)", TYPO),
    ("customers:segment_at_order", 'F.col("o.customer_id") ==', 'F.col("o.order_id") ==', JOIN),
    ("stock:reorder_report", "stock.store_id == self", "stock.product_id == self", JOIN),
    ("stock:reorder_report", '["product_id", "store_id"], "left")',
     '["product_id"], "left").drop("store_id").withColumn("store_id", F.lit(1))', JOIN),
    ("finance:vat_report", "c.customer_id = s.customer_id", "c.customer_id = s.order_id", JOIN),
    ("finance:vat_report", " AND f.rate_date = s.day", "", MANY),
    ("stock:product_attributes", '"attributes"', '"attribute"', TYPO),
    ("finance:vat_report", "n.vat_rate / (1", "n.rate / (1", TYPO),
    ("finance:refund_rate", " AND r.line_no = l.line_no", "", MANY),
    ("finance:refund_rate", "p.product_id = x.product_id", "p.product_id = x.sold", JOIN),
    # Rows counted twice
    ("finance:refund_rate", "SUM(quantity) AS returned\n            FROM refunds "
     "GROUP BY order_id, line_no", "quantity AS returned\n            FROM refunds", TWICE),
    ("revenue:revenue_vs_payments", '.groupBy("order_id").agg(F.sum(net_amount()).alias("due"))',
     '.select("order_id", net_amount().alias("due"))', KEY),
    ("revenue:order_totals", "return (\n        orders.filter", "return (\n        order_lines.select"
     '("order_id").join(orders, "order_id").filter', KEY),
    ("revenue:build_daily_revenue", 'read_table("customers").select("customer_id", "country_code")',
     'read_table("customers").join(orders, "customer_id").select("customer_id", "country_code")', MANY),
    ("finance:vat_report", "o.order_id, o.customer_id, o.currency, CAST(o.ordered_at AS DATE) AS day,",
     "o.order_id, o.customer_id, o.currency, CAST(o.ordered_at AS DATE) AS day, "
     "SUM(o.store_id) AS stores,", TWICE),
    ("stock:reorder_report", 'self.movements.groupBy("product_id", "store_id").agg(\n            '
     'F.sum("quantity")', 'self.movements.join(self.stores, "store_id").groupBy("product_id", '
     '"store_id").agg(\n            F.count("store_name")', TWICE),
]  # fmt: skip

# Mistakes that pass today, and what would find them. A change that finds one fails here.
MISSED = [
    # The columns compared do follow a relationship, only not the one that was meant.
    ("revenue:category_sales", 'F.col("parent_category_id") ==', 'F.col("category_id") =='),
]  # fmt: skip


def check_with(copy, job, text, mistake):
    module = copy / "retail" / f"{job.split(':')[0]}.py"
    source = module.read_text(encoding="utf-8")
    assert source.count(text) == 1, text
    module.write_text(source.replace(text, mistake), encoding="utf-8")
    return run(
        copy, "-m", "pytest", "-q", "-p", "no:cacheprovider", f"tests/test_jobs.py::test_job[{job}]"
    )


@pytest.mark.parametrize("job, text, mistake, rule", FAULTS)
def test_a_mistake_is_found(copy, job, text, mistake, rule):
    done = check_with(copy, job, text, mistake)
    assert done.returncode == 1, done.stdout
    assert f"error   {rule}" in done.stdout


@pytest.mark.parametrize("job, text, mistake", MISSED)
def test_a_mistake_that_is_not_found_yet(copy, job, text, mistake):
    done = check_with(copy, job, text, mistake)
    assert done.returncode == 0, done.stdout
