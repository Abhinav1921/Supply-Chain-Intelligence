-- Supply Chain Intelligence Platform - Advanced Analytical SQL KPI Queries

-- ==========================================
-- 1. Sales & Profit Analytics
-- ==========================================

-- KPI: Executive Performance Overview
SELECT 
    ROUND(SUM(sales), 2) as total_gross_sales,
    ROUND(SUM(revenue), 2) as total_net_revenue,
    ROUND(SUM(profit), 2) as total_profit,
    ROUND((SUM(profit) / NULLIF(SUM(revenue), 0)) * 100, 2) as profit_margin_percent,
    COUNT(DISTINCT order_id) as total_orders
FROM FactOrders;

-- KPI: Revenue & Rank by Product Category (Window Function)
SELECT 
    p.category_name,
    ROUND(SUM(f.revenue), 2) as category_revenue,
    ROUND(SUM(f.profit), 2) as category_profit,
    DENSE_RANK() OVER (ORDER BY SUM(f.revenue) DESC) as revenue_rank
FROM FactOrders f
JOIN DimProduct p ON f.product_key = p.product_key
GROUP BY p.category_name
ORDER BY revenue_rank;


-- ==========================================
-- 2. Supply Chain & Logistics Performance
-- ==========================================

-- KPI: Shipping Mode Efficiency and Late Delivery Rates
SELECT 
    s.shipping_mode,
    COUNT(f.order_item_id) as total_shipments,
    ROUND(AVG(f.days_shipping_real), 2) as avg_actual_shipping_days,
    ROUND(AVG(f.days_shipping_scheduled), 2) as avg_scheduled_shipping_days,
    SUM(CASE WHEN s.delivery_status = 'Late delivery' THEN 1 ELSE 0 END) as late_deliveries,
    ROUND((SUM(CASE WHEN s.delivery_status = 'Late delivery' THEN 1 ELSE 0 END)::DECIMAL / COUNT(f.order_item_id)) * 100, 2) as late_delivery_rate_percent,
    ROUND(SUM(f.shipping_cost), 2) as total_shipping_cost
FROM FactOrders f
JOIN DimShipping s ON f.shipping_key = s.shipping_key
GROUP BY s.shipping_mode
ORDER BY avg_actual_shipping_days DESC;

-- KPI: Region & Market Performance
SELECT 
    m.market_name,
    m.order_region,
    COUNT(DISTINCT f.order_id) as orders_count,
    ROUND(SUM(f.revenue), 2) as regional_revenue,
    ROUND(AVG(f.days_shipping_real), 2) as avg_shipping_days_real,
    ROUND(AVG(f.days_shipping_scheduled - f.days_shipping_real), 2) as avg_buffer_days
FROM FactOrders f
JOIN DimMarket m ON f.market_key = m.market_key
GROUP BY m.market_name, m.order_region
ORDER BY regional_revenue DESC;


-- ==========================================
-- 3. Customer Intelligence
-- ==========================================

-- KPI: Top 3 Customers per Segment (Window Function Partitioning)
WITH CustomerRevenue AS (
    SELECT 
        c.segment,
        c.customer_key,
        c.first_name || ' ' || c.last_name as customer_name,
        c.city,
        c.country,
        ROUND(SUM(f.revenue), 2) as total_spent,
        COUNT(DISTINCT f.order_id) as orders_count,
        ROW_NUMBER() OVER (PARTITION BY c.segment ORDER BY SUM(f.revenue) DESC) as customer_rank
    FROM FactOrders f
JOIN DimCustomer c ON f.customer_key = c.customer_key
GROUP BY c.segment, c.customer_key, c.first_name, c.last_name, c.city, c.country
)
SELECT segment, customer_key, customer_name, city, country, total_spent, orders_count
FROM CustomerRevenue
WHERE customer_rank <= 3
ORDER BY segment, total_spent DESC;


-- ==========================================
-- 4. Product Demand Trends
-- ==========================================

-- KPI: Top 10 Best-Selling Products and their margins
SELECT 
    p.product_name,
    p.category_name,
    SUM(f.quantity) as total_quantity_sold,
    ROUND(SUM(f.revenue), 2) as total_revenue,
    ROUND(SUM(f.profit), 2) as total_profit,
    ROUND((SUM(f.profit) / NULLIF(SUM(f.revenue), 0)) * 100, 2) as margin_percent
FROM FactOrders f
JOIN DimProduct p ON f.product_key = p.product_key
GROUP BY p.product_name, p.category_name
ORDER BY total_revenue DESC
LIMIT 10;


-- ==========================================
-- 5. Time-Series Growth Analytics
-- ==========================================

-- KPI: Month-over-Month Revenue Growth (LAG Window Function)
WITH MonthlyRevenue AS (
    SELECT 
        d.year,
        d.month,
        d.month_name,
        SUM(f.revenue) as revenue
    FROM FactOrders f
    JOIN DimDate d ON f.order_date_key = d.date_key
    GROUP BY d.year, d.month, d.month_name
),
MoMGrowth AS (
    SELECT 
        year,
        month,
        month_name,
        ROUND(revenue, 2) as current_month_revenue,
        ROUND(LAG(revenue) OVER (ORDER BY year, month), 2) as prior_month_revenue
    FROM MonthlyRevenue
)
SELECT 
    year,
    month_name,
    current_month_revenue,
    prior_month_revenue,
    ROUND(current_month_revenue - prior_month_revenue, 2) as net_growth,
    ROUND(((current_month_revenue - prior_month_revenue) / NULLIF(prior_month_revenue, 0)) * 100, 2) as growth_rate_percent
FROM MoMGrowth
ORDER BY year, month;


-- ==========================================
-- 6. Performance Optimization and Plan Verification
-- ==========================================

-- Query Execution Plan Analysis for Large Joins
EXPLAIN ANALYZE
SELECT 
    f.order_id,
    c.first_name || ' ' || c.last_name as customer_name,
    p.product_name,
    f.revenue,
    d.full_date
FROM FactOrders f
JOIN DimCustomer c ON f.customer_key = c.customer_key
JOIN DimProduct p ON f.product_key = p.product_key
JOIN DimDate d ON f.order_date_key = d.date_key
WHERE f.revenue > 300.00
ORDER BY d.full_date DESC
LIMIT 100;
