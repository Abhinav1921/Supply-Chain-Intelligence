-- Supply Chain Intelligence Platform - Star Schema Definition

-- Drop tables if they exist to allow clean re-runs
DROP TABLE IF EXISTS FactOrders CASCADE;
DROP TABLE IF EXISTS DimCustomer CASCADE;
DROP TABLE IF EXISTS DimProduct CASCADE;
DROP TABLE IF EXISTS DimMarket CASCADE;
DROP TABLE IF EXISTS DimShipping CASCADE;
DROP TABLE IF EXISTS DimDate CASCADE;

-- 1. Dimension Tables
CREATE TABLE DimCustomer (
    customer_key INT PRIMARY KEY,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    segment VARCHAR(50),
    street VARCHAR(255),
    city VARCHAR(100),
    state VARCHAR(50),
    country VARCHAR(100),
    zipcode VARCHAR(20)
);

CREATE TABLE DimProduct (
    product_key INT PRIMARY KEY,
    product_name VARCHAR(255),
    category_id INT,
    category_name VARCHAR(100),
    product_price DECIMAL(10, 2),
    department_id INT,
    department_name VARCHAR(100),
    product_status INT
);

CREATE TABLE DimMarket (
    market_key SERIAL PRIMARY KEY,
    market_name VARCHAR(50),
    order_region VARCHAR(100)
);

CREATE TABLE DimShipping (
    shipping_key SERIAL PRIMARY KEY,
    shipping_mode VARCHAR(50),
    delivery_status VARCHAR(50),
    late_delivery_risk INT
);

CREATE TABLE DimDate (
    date_key INT PRIMARY KEY, -- YYYYMMDD
    full_date DATE,
    day INT,
    month INT,
    month_name VARCHAR(20),
    quarter INT,
    year INT,
    day_of_week INT,
    day_name VARCHAR(20)
);

-- 2. Fact Table
CREATE TABLE FactOrders (
    order_item_id INT PRIMARY KEY,
    order_id INT,
    customer_key INT REFERENCES DimCustomer(customer_key),
    product_key INT REFERENCES DimProduct(product_key),
    market_key INT REFERENCES DimMarket(market_key),
    shipping_key INT REFERENCES DimShipping(shipping_key),
    order_date_key INT REFERENCES DimDate(date_key),
    shipping_date_key INT REFERENCES DimDate(date_key),
    type VARCHAR(50),
    sales DECIMAL(12, 2),        -- Gross sales
    revenue DECIMAL(12, 2),      -- Net sales after discount (Sales per customer / Order Item Total)
    profit DECIMAL(12, 2),       -- Order Profit Per Order
    quantity INT,                -- Order Item Quantity
    discount DECIMAL(12, 2),     -- Order Item Discount
    discount_rate DECIMAL(5, 4), -- Order Item Discount Rate
    shipping_cost DECIMAL(12, 2), -- Synthesized shipping cost
    days_shipping_real INT,      -- Days for shipping (real)
    days_shipping_scheduled INT, -- Days for shipment (scheduled)
    order_status VARCHAR(50)
);

-- 3. Indexes for Performance Optimization
CREATE INDEX idx_fact_orders_customer ON FactOrders(customer_key);
CREATE INDEX idx_fact_orders_product ON FactOrders(product_key);
CREATE INDEX idx_fact_orders_market ON FactOrders(market_key);
CREATE INDEX idx_fact_orders_shipping ON FactOrders(shipping_key);
CREATE INDEX idx_fact_orders_order_date ON FactOrders(order_date_key);
CREATE INDEX idx_fact_orders_shipping_date ON FactOrders(shipping_date_key);
CREATE INDEX idx_dim_customer_city ON DimCustomer(city);
CREATE INDEX idx_dim_customer_segment ON DimCustomer(segment);
CREATE INDEX idx_dim_product_category ON DimProduct(category_name);
CREATE INDEX idx_fact_orders_revenue ON FactOrders(revenue);
