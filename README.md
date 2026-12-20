# Sales Ontology for a Databricks Genie Agent

This project prepares the Olist Brazilian e-commerce data for a Sales Intelligence
Agent. The goal is to create a governed **Sales Ontology** with Unity Catalog
Semantics, then use that shared business context in a Genie Agent.

The ingestion notebook, [`notebooks/data_ingestion.ipynb`](notebooks/data_ingestion.ipynb),
loads the Olist CSVs into `ecommerce_mvp.bronze`.

The companion Databricks SQL notebook,
[`notebooks/data_modeling.sql`](notebooks/data_modeling.sql), creates the Silver
layer, sales fact and dimensions, daily KPI view, and reconciliation checks.

## 1. What you are creating

Genie Ontology combines two kinds of knowledge:

| Knowledge | Owner | Examples in this project |
| --- | --- | --- |
| **Modeled knowledge** | Data and business teams define it | Metric views, domains, Pages, certification |
| **Learned knowledge** | Genie infers it from assets and use | SQL/query history, dashboards, notebooks, Genie Agent interactions |

Model the definitions that must always be correct--especially revenue, orders,
and the meaning of "delivered"--and let Genie learn from the rest. Modeled
knowledge takes precedence when it conflicts with learned knowledge.

## 2. Prerequisites

- Unity Catalog is enabled and the source tables are registered in it.
- Run the ingestion notebook successfully; it creates the nine source tables in
  `ecommerce_mvp.bronze`.
- Use a SQL warehouse or compute compatible with metric views. Semantic metadata
  in the example below needs YAML `1.1` and Databricks Runtime 17.3+.
- Ensure the author has `USE CATALOG`, `USE SCHEMA`, `SELECT` on source data,
  and permission to create views in the target schema. Genie authors also need
  `CAN USE` on the selected SQL warehouse.

> Replace catalog/schema names if your environment differs. Do not point Genie
> directly at the raw bronze tables for business reporting.

## 3. Create a sales-ready source

Create a narrow, documented view at **order-item grain**. This prevents payment
rows or review rows from accidentally duplicating revenue. In this guide,
**Gross Merchandise Value (GMV)** is the sum of item `price`; freight is kept
as a separate measure. "Delivered" means `order_status = 'delivered'`.

```sql
CREATE SCHEMA IF NOT EXISTS ecommerce_mvp.gold;

CREATE OR REPLACE VIEW ecommerce_mvp.gold.sales_order_items AS
SELECT
  o.order_id,
  oi.order_item_id,
  CAST(o.order_purchase_timestamp AS DATE) AS order_date,
  o.order_status,
  o.customer_id,
  c.customer_unique_id,
  c.customer_state,
  oi.product_id,
  p.product_category_name,
  oi.seller_id,
  oi.price AS item_revenue,
  oi.freight_value
FROM ecommerce_mvp.bronze.olist_orders_dataset AS o
JOIN ecommerce_mvp.bronze.olist_order_items_dataset AS oi
  ON o.order_id = oi.order_id
LEFT JOIN ecommerce_mvp.bronze.olist_customers_dataset AS c
  ON o.customer_id = c.customer_id
LEFT JOIN ecommerce_mvp.bronze.olist_products_dataset AS p
  ON oi.product_id = p.product_id;

COMMENT ON VIEW ecommerce_mvp.gold.sales_order_items IS
  'One row per order item. Use delivered orders for fulfilled-sales KPIs.';
```

Before treating this as production truth, have the sales owner approve the
definitions. In particular, decide whether revenue includes freight, whether
canceled orders are excluded, and which date represents a sale.

## 4. Define governed metrics in a metric view

Run the following in a Databricks SQL editor. The display names and synonyms
are agent metadata: they make terms such as "sales," "GMV," and "orders"
easier for Genie to interpret.

```sql
CREATE OR REPLACE VIEW ecommerce_mvp.gold.sales_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: 'Certified sales KPIs for Olist e-commerce, at order-item grain.'
source: ecommerce_mvp.gold.sales_order_items
filter: source.order_status = 'delivered'
fields:
  - name: order_date
    expr: source.order_date
    display_name: 'Order Date'
    synonyms: ['purchase date', 'sales date']
  - name: order_month
    expr: DATE_TRUNC('MONTH', source.order_date)
    display_name: 'Order Month'
    synonyms: ['month', 'sales month']
  - name: customer_state
    expr: source.customer_state
    display_name: 'Customer State'
    synonyms: ['state', 'customer region']
  - name: product_category
    expr: source.product_category_name
    display_name: 'Product Category'
    synonyms: ['category', 'product type']
  - name: seller_id
    expr: source.seller_id
    display_name: 'Seller'
measures:
  - name: gross_merchandise_value
    expr: SUM(source.item_revenue)
    display_name: 'GMV'
    synonyms: ['revenue', 'sales', 'gross sales']
    format: '$#,##0.00'
  - name: freight_revenue
    expr: SUM(source.freight_value)
    display_name: 'Freight'
    synonyms: ['shipping revenue', 'freight charges']
    format: '$#,##0.00'
  - name: order_count
    expr: COUNT(DISTINCT source.order_id)
    display_name: 'Orders'
    synonyms: ['number of orders', 'sales orders']
    format: '#,##0'
  - name: units_sold
    expr: COUNT(1)
    display_name: 'Units Sold'
    synonyms: ['items sold', 'quantity']
    format: '#,##0'
  - name: average_order_value
    expr: SUM(source.item_revenue) / COUNT(DISTINCT source.order_id)
    display_name: 'Average Order Value'
    synonyms: ['AOV', 'average basket value']
    format: '$#,##0.00'
$$;
```

Validate the metric view with representative questions before certification:

```sql
SELECT order_month, MEASURE(gross_merchandise_value) AS gmv,
       MEASURE(order_count) AS orders
FROM ecommerce_mvp.gold.sales_metrics
GROUP BY ALL
ORDER BY order_month;
```

## 5. Add the rest of the modeled knowledge

In **Catalog Explorer**:

1. Create a **Sales Analytics** domain (optionally beneath an **E-commerce**
   domain) and assign `ecommerce_mvp.gold.sales_metrics` to it.
2. Create a governed **Page** titled *Sales KPI Definitions*. Define GMV,
   freight, fulfilled/delivered order, order count, units sold, AOV, the
   source grain, owner, and review cadence. Keep it business-facing.
3. Certify `sales_metrics` only after the KPI owner has validated totals and
   definitions. Certification is a trust signal--use it deliberately.
4. Add descriptions and comments to the gold view and important source columns.
   Clear metadata and relationships improve natural-language SQL generation.

## 6. Create and configure the Genie Agent

1. Open **AI/BI > Genie** and create an agent named **Sales Intelligence**.
2. Select a Pro or serverless SQL warehouse.
3. Add `ecommerce_mvp.gold.sales_metrics` as the primary source. Add only other
   curated assets that answer a distinct business need; do not add raw tables
   "just in case." A Genie Agent supports up to 50 data assets.
4. Add the following General instructions:

   ```text
   Use the certified sales_metrics metric view for sales KPIs.
   Revenue means GMV: the sum of item price for delivered orders, excluding freight.
   Use order_date for time trends unless the user explicitly asks for a different date.
   State assumptions, show the generated SQL, and ask a follow-up question when a KPI is ambiguous.
   Do not use canceled or unavailable orders in fulfilled-sales results.
   ```

5. Add approved SQL examples, such as GMV by month, top product categories by
   GMV, orders by customer state, and AOV by seller. Examples should exercise
   the metric view with `MEASURE(...)`, not recalculate the KPI from bronze.
6. In the agent knowledge store, add only agent-specific instructions or
   definitions that should not become catalog-wide policy. Define catalog-wide,
   reusable logic in Unity Catalog Semantics instead.
7. Share the agent with the intended users. Each user still needs the relevant
   Unity Catalog permissions; Genie executes read-only queries while evaluating
   access as that user.

## 7. Test, tune, and govern

Use a small benchmark set with expected values and inspect both the result and
the generated SQL.

| Test question | Expected behavior |
| --- | --- |
| "What was GMV by month?" | Uses `gross_merchandise_value` grouped by `order_month` |
| "Which category had the most sales?" | Treats sales as GMV and ranks categories |
| "How many orders did we receive?" | Clarifies delivered-only scope or states that it is applied |
| "What is revenue?" | States GMV excludes freight before answering |

When a response is wrong, first fix the governing source: metric definition,
Page, catalog comments, or approved example SQL. Re-run the benchmark after
every change and recertify/review metrics on the agreed cadence.

## References

- [Databricks: Genie Ontology](https://docs.databricks.com/aws/en/genie/genie-ontology)
- [Databricks: Unity Catalog semantics](https://docs.databricks.com/aws/en/uc-semantics)
- [Databricks: Create a metric view](https://docs.databricks.com/aws/en/uc-semantics/metric-views/create)
- [Databricks: Create and manage a Genie Agent](https://docs.databricks.com/aws/en/genie-agents/set-up)
