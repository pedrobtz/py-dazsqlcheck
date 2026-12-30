"""Check every job of the example, as a project that uses dazsqlcheck would."""

from pathlib import Path

import pytest

import dazsqlcheck as dsc

CONTRACT = dsc.load_contract(Path(__file__).parents[1] / "contracts" / "retail.odcs.yaml")

BY_DAY = "the rate is looked up by the day of the order, which is computed"
PER_KEY = "both sides are grouped or ranked down to one row per key"

# Each job, with what `check` needs to be told about it.
JOBS = {
    "revenue:order_totals": {},
    "revenue:build_daily_revenue": {
        "args": {"start_date": "2026-01-01"},
        "allow": {"undeclared-join": BY_DAY},
    },
    "revenue:category_sales": {},
    "revenue:revenue_vs_payments": {},
    "customers:segment_at_order": {
        "allow": {"undeclared-join": "one period of the history holds at any time"}
    },
    "customers:first_and_last_order": {"allow": {"undeclared-join": PER_KEY}},
    "customers:refresh_customer_summary": {"args": {"full": True}},
    "customers:duplicate_accounts": {
        "allow": {"undeclared-join": "the pairs that look alike are the result"}
    },
    "customers:customers_without_orders": {},
    "web:sessions": {},
    "web:campaign_performance": {
        "allow": {"undeclared-join": "the campaign comes from JSON; one click is kept per order"}
    },
    "web:funnel": {},
    "web:activity_feed": {},
    "stock:reorder_report": {"allow": {"undeclared-join": PER_KEY}},
    "stock:stock_history": {
        "args": {"product_ids": [1, 2]},
        "allow": {"action": "without movements there is nothing to add up"},
    },
    "stock:product_attributes": {},
    "finance:vat_report": {"args": {"month": "2026-03"}, "allow": {"undeclared-join": BY_DAY}},
    "finance:refund_rate": {},
}


@pytest.mark.parametrize("job", JOBS)
def test_job(job):
    dsc.check(f"retail.{job}", CONTRACT, **JOBS[job]).assert_ok()


def test_merge_is_not_checked_yet():
    report = dsc.check("retail.customers:refresh_customer_summary", CONTRACT)
    assert [finding.rule for finding in report.findings] == ["not-checked"]
