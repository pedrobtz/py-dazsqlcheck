"""Check every job of the example, as a project that uses dazsqlcheck would."""

from pathlib import Path

import pytest

import dazsqlcheck as dsc

CONTRACT = dsc.load_contract(Path(__file__).parents[1] / "contracts" / "retail.odcs.yaml")

BY_DAY = "the rate is looked up by the day of the order, which is computed"

# Each job, with what `check` needs to be told about it.
JOBS = {
    "revenue:order_totals": {"key": "order_id"},
    "revenue:build_daily_revenue": {
        "args": {"start_date": "2026-01-01"},
        "allow": {
            "undeclared-join": {
                "orders.currency = fx_rates.currency and "
                "order_date (computed) = fx_rates.rate_date": BY_DAY
            }
        },
    },
    "revenue:category_sales": {},
    "revenue:revenue_vs_payments": {"key": "order_id"},
    "customers:segment_at_order": {
        "allow": {
            "many-to-many": {
                "orders.customer_id = customer_history.customer_id": "one period of the history holds at any time"
            }
        }
    },
    "customers:first_and_last_order": {"key": "customer_id"},
    "customers:refresh_customer_summary": {},
    "customers:duplicate_accounts": {
        "allow": {
            "many-to-many": {
                "last_name (computed) = last_name (computed) and "
                "initial (computed) = initial (computed) and "
                "domain (computed) = domain (computed)": "the pairs that look alike are the result"
            }
        }
    },
    "customers:customers_without_orders": {"key": "customer_id"},
    "web:sessions": {"key": ["visitor_id", "session_no"]},
    "web:campaign_performance": {
        "allow": {
            "many-to-many": {
                "web_events.visitor_id = web_events.visitor_id": "only the last click before an order is kept"
            },
            "undeclared-join": {
                "campaigns.campaign_id = campaign_id (computed)": "the campaign comes from JSON",
            },
        }
    },
    "web:funnel": {"key": "day"},
    "web:activity_feed": {},
    "stock:reorder_report": {},
    "stock:stock_history": {
        "args": {"product_ids": [1, 2]},
        "allow": {"action": "without movements there is nothing to add up"},
    },
    "stock:product_attributes": {},
    "finance:vat_report": {
        "key": "country_name",
        "args": {"month": "2026-03"},
        "allow": {
            "undeclared-join": {
                "orders.currency = fx_rates.currency and "
                "day (computed) = fx_rates.rate_date": BY_DAY
            }
        },
    },
    "finance:refund_rate": {"key": ["sku", "product_name"]},
}


@pytest.mark.parametrize("job", JOBS)
def test_job(job):
    dsc.check(f"retail.{job}", CONTRACT, **JOBS[job]).assert_ok()


def test_the_summary_written_in_full():
    # Each call follows one path through the job. The other is the default, checked above.
    job = "retail.customers:refresh_customer_summary"
    dsc.check(job, CONTRACT, args={"full": True}).assert_ok()
