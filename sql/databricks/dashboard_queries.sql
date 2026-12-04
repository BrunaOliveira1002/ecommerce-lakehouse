-- Consultas do dashboard "E-commerce Olist" no Databricks.
-- Regra de faturamento: soma do preço dos itens, sem pedidos cancelados.

-- 1) Quanto a loja vende por mês?
SELECT
    d.year_month,
    COUNT(DISTINCT f.order_id) AS orders,
    ROUND(SUM(f.price), 2)     AS revenue
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_date d ON f.purchase_date = d.date
WHERE f.order_status <> 'canceled'
GROUP BY d.year_month
ORDER BY d.year_month;

-- 2) Quais categorias vendem mais?
SELECT
    p.product_category_name_english AS category,
    COUNT(*)                        AS items_sold,
    ROUND(SUM(f.price), 2)          AS revenue
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_products p ON f.product_id = p.product_id
WHERE f.order_status <> 'canceled'
GROUP BY p.product_category_name_english
ORDER BY revenue DESC
LIMIT 10;

-- 3) Quais estados compram mais?
SELECT
    c.customer_state           AS state,
    COUNT(DISTINCT f.order_id) AS orders,
    ROUND(SUM(f.price), 2)     AS revenue
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_customers c ON f.customer_id = c.customer_id
WHERE f.order_status <> 'canceled'
GROUP BY c.customer_state
ORDER BY revenue DESC;

-- 4) As entregas chegam no prazo? (só pedidos entregues)
SELECT
    CASE WHEN is_delivered_on_time THEN 'No prazo' ELSE 'Atrasado' END AS delivery_status,
    COUNT(DISTINCT order_id)                                           AS orders
FROM workspace.gold.fact_sales
WHERE order_status = 'delivered' AND is_delivered_on_time IS NOT NULL
GROUP BY 1;

-- 5) Atrasos deixam a nota mais baixa?
-- A fato tem uma linha por ITEM. Primeiro juntamos em uma linha por PEDIDO,
-- para um pedido com 5 itens não "votar" 5 vezes.
WITH orders_delivered AS (
    SELECT DISTINCT order_id, is_delivered_on_time, review_score
    FROM workspace.gold.fact_sales
    WHERE order_status = 'delivered'
      AND is_delivered_on_time IS NOT NULL
      AND review_score IS NOT NULL
)
SELECT
    CASE WHEN is_delivered_on_time THEN 'No prazo' ELSE 'Atrasado' END AS delivery_status,
    COUNT(*)                                                           AS orders,
    ROUND(AVG(review_score), 2)                                        AS avg_review_score
FROM orders_delivered
GROUP BY 1;
