"""A small contract, and helpers for the tests that check a job against it."""

CONTRACT = """\
apiVersion: v3.2.0
kind: DataContract
id: shop
version: 1.0.0
status: active
servers:
  - server: lake
    type: azure
    format: delta
    location: abfss://sales@examplelake.dfs.core.windows.net/gold/{model}
  - server: warehouse
    type: databricks
    catalog: main
    schema: sales
schema:
  - name: customers
    properties:
      - {name: customer_id, physicalType: bigint, primaryKey: true}
      - {name: country, physicalType: string}
  - name: orders
    customProperties:
      - {property: aliases, value: [gold.orders_v2]}
    properties:
      - {name: order_id, physicalType: bigint, primaryKey: true}
      - name: customer_id
        physicalType: bigint
        required: true
        relationships: [{type: foreignKey, to: customers.customer_id}]
      - {name: order_date, physicalType: date}
      - {name: amount, physicalType: "decimal(18,2)"}
      - {name: tags, physicalType: "array<string>"}
      - {name: address, physicalType: "struct<city:string,zip:string>"}
      - {name: Ship Mode, physicalType: string}
  - name: order_items
    properties:
      - {name: order_id, physicalType: bigint, primaryKey: true, primaryKeyPosition: 1,
         relationships: [{type: foreignKey, to: orders.order_id}]}
      - {name: line_no, physicalType: int, primaryKey: true, primaryKeyPosition: 2}
      - {name: qty, physicalType: int}
  - name: parcels
    relationships:
      - type: foreignKey
        from: [parcels.order_id, parcels.line_no]
        to: [order_items.order_id, order_items.line_no]
    properties:
      - {name: order_id, physicalType: bigint}
      - {name: line_no, physicalType: int}
      - {name: weight, physicalType: double}
"""

LAKE = "abfss://sales@examplelake.dfs.core.windows.net/gold"

IMPORTS = """\
import functools
from typing import Annotated
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
"""


def rules(report):
    return [finding.rule for finding in report.findings]


def line_of(tmp_path, text):
    lines = (tmp_path / "jobs.py").read_text(encoding="utf-8").splitlines()
    return next(number for number, line in enumerate(lines, 1) if text in line)
