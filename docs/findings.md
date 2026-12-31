# What is reported

An error fails the test, or the command. A warning does not, except with `--strict`. Each rule
below has code that is reported and, after it, the code that is not. The tests of this repository
run these examples, against a shop with four tables:

| Table | One row per | Points at |
| --- | --- | --- |
| `customers` | `customer_id` | |
| `orders` | `order_id` | `customers`, by `customer_id` |
| `order_items` | `order_id`, `line_no` | `orders`, by `order_id` |
| `parcels` | not declared | `order_items`, by `order_id` and `line_no`, which may be NULL |

"May be allowed" means that `allow` or a comment with a reason turns the finding off. The
other rules mean that the code is wrong or was not checked, so they cannot be.

## Names

### unknown-column

Error. No input has a column of that name at that point of the job.

```python
def f(orders: DataFrame):
    return orders.groupBy("customer_id").count().filter("amount > 100")
```

```python
def f(orders: DataFrame):
    return orders.filter("amount > 100").groupBy("customer_id").count()
```

### ambiguous-column

Error. Both sides of a join have the column. Name the side, or join by name, which keeps one.

```python
def f(orders: DataFrame, order_items: DataFrame):
    both = orders.join(order_items, orders.order_id == order_items.order_id)
    return both.select("order_id", "qty")
```

```python
def f(orders: DataFrame, order_items: DataFrame):
    return orders.join(order_items, "order_id").select("order_id", "qty")
```

### unknown-table

Error. The contract has no table of that name or location.

```python
def f(spark: SparkSession):
    return spark.table("ordres")
```

```python
def f(spark: SparkSession):
    return spark.table("orders")
```

## Joins

### undeclared-join

Error, may be allowed. The columns compared follow no relationship of the contract, or only a
part of one. Correct the join, declare the relationship, or allow the join with a reason.

```python
def f(orders: DataFrame, customers: DataFrame):
    return orders.join(customers, orders.order_id == customers.customer_id)
```

```python
def f(orders: DataFrame, customers: DataFrame):
    return orders.join(customers, "customer_id")
```

### many-to-many

Error, may be allowed. A row of either side may match several of the other, so both repeat.
Bring one side to one row per value of the columns compared.

```python
def f(orders: DataFrame, parcels: DataFrame, order_items: DataFrame):
    return parcels.join(order_items, "order_id", "left")
```

```python
def f(orders: DataFrame, parcels: DataFrame, order_items: DataFrame):
    return parcels.join(order_items, ["order_id", "line_no"], "left")
```

### join-type

Error, may be allowed. A text column is compared with one of another type. Spark converts one
of them, and `'01'` may equal 1. A cast says which way is meant. No key is followed through
such a comparison, so the join is often reported as `many-to-many` too.

```python
def f(orders: DataFrame, customers: DataFrame):
    return orders.join(customers, orders.customer_id == customers.country)
```

### row-loss

Warning, may be allowed. An inner join on a key that may be NULL leaves those rows out, and so
does a filter on the columns that a left join adds.

```python
def f(parcels: DataFrame, order_items: DataFrame):
    return parcels.join(order_items, ["order_id", "line_no"])
```

```python
def f(parcels: DataFrame, order_items: DataFrame):
    return parcels.join(order_items, ["order_id", "line_no"], "left")
```

## Counting twice

### fan-out

Error, may be allowed. A join repeats rows, and then their values are summed, averaged, counted
or listed. Add up the other side first.

```python
def f(orders: DataFrame, order_items: DataFrame):
    both = orders.join(order_items, "order_id")
    return both.groupBy("customer_id").agg(F.sum("amount"), F.sum("qty"))
```

```python
def f(orders: DataFrame, order_items: DataFrame):
    units = order_items.groupBy("order_id").agg(F.sum("qty").alias("qty"))
    both = orders.join(units, "order_id")
    return both.groupBy("customer_id").agg(F.sum("amount"), F.sum("qty"))
```

### repeated-source

Error, may be allowed. Several source rows of a `MERGE` may match one row of the target. Delta
stops with an error on the day that they do.

```python
def f(spark: SparkSession):
    spark.sql("""
        MERGE INTO orders t USING order_items s ON t.order_id = s.order_id
        WHEN MATCHED THEN UPDATE SET amount = s.qty
    """)
```

```python
def f(spark: SparkSession):
    spark.sql("""
        MERGE INTO orders t
        USING (SELECT order_id, max(qty) AS qty FROM order_items GROUP BY order_id) s
        ON t.order_id = s.order_id
        WHEN MATCHED THEN UPDATE SET amount = s.qty
    """)
```

## Results

### output-key

Error. Two rows of the result may have the same key, or it cannot be shown that they do not.
The key is that of `check(key=...)`, of the annotation, or of the table given as `returns`.

```python
def f(orders: DataFrame) -> Annotated[DataFrame, "key:customer_id"]:
    return orders.select("customer_id", "amount")
```

```python
def f(orders: DataFrame) -> Annotated[DataFrame, "key:customer_id"]:
    return orders.groupBy("customer_id").agg(F.sum("amount").alias("amount"))
```

### output-schema

Error. A result or a write has other columns or types than its table in the contract.

```python
def f(customers: DataFrame) -> Annotated[DataFrame, "table:customers"]:
    return customers.select("customer_id", F.length("country").alias("country"))
```

```python
def f(customers: DataFrame) -> Annotated[DataFrame, "table:customers"]:
    return customers.select("customer_id", F.upper("country").alias("country"))
```

## What was not checked

### not-checked

Error. The function could not be run, or made no query, so nothing is known of it: a parameter
without a table, an exception, `UPDATE`, the RDD API. For a function that `dazsqlcheck check`
found by itself, and that nobody named, it is a warning.

```python
def f(orders: DataFrame, rate):
    return orders.select(F.col("amount") * rate)
```

```python
def f(orders: DataFrame, rate=2):
    return orders.select(F.col("amount") * rate)
```

### action

Warning, may be allowed. `count()`, `collect()` and the like need rows. They give a made-up
value here, and only the code that ran with that value was checked.

```python
def f(orders: DataFrame):
    if orders.count() == 0:
        raise ValueError("no orders")
    return orders
```

### unknown

Warning, may be allowed. A step or a type that is not understood, so that something after it
could not be checked. The message says what would settle it, such as a cast.

```python
def f(customers: DataFrame) -> Annotated[DataFrame, "table:customers"]:
    return customers.select("customer_id", F.expr("some_function(country)").alias("country"))
```

```python
def f(customers: DataFrame) -> Annotated[DataFrame, "table:customers"]:
    text = F.expr("some_function(country)").cast("string")
    return customers.select("customer_id", text.alias("country"))
```

### unused-allow

Warning, from `dazsqlcheck check`. A comment `# dazsqlcheck: allow[rule] reason` that allows
nothing, or that gives no reason. Remove it, so that it does not hide a later mistake.

## What is never reported

- **What the data does.** The contract is believed. If a declared key has duplicates, a sum can
  still count twice. `dazsqlcheck verify` compares the contract with the data.
- **Branches not taken.** The function runs once, with the arguments that the test gives.
- **`count(*)` after a join.** It counts the joined rows, which is often what is meant.
- **The same rows on both sides of a `union`**, when they are summed after it.
- **Wrong logic** that keeps to names, keys and relationships, such as a filter on another date.

Notebooks, streaming, pandas-on-Spark and Scala are not covered.
