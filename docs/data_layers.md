# Data contract notes

## Raw
- `customers.csv`, `products.csv`, `orders.csv` are intentionally dirty.

## Silver
- `dim_customers`, `dim_products`, `orders_cleaned`, `fact_orders`
- `fact_orders` only keeps rows with matching customer + product.

## Gold
- `daily_sales` – completed orders by date/channel/currency
- `category_performance` – revenue by category
- `customer_ltv` – lifetime value rollup
