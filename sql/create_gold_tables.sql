-- ============================================
-- Create Gold Layer Tables
-- Project : E-Commerce Inventory & Dynamic Pricing Lakehouse Platform
-- ============================================

CREATE TABLE dbo.gold_category_summary
(
    category NVARCHAR(255),
    total_products INT,
    avg_rating FLOAT,
    avg_discount FLOAT,
    avg_price FLOAT
);

CREATE TABLE dbo.gold_product_analytics
(
    product_id NVARCHAR(100),
    product_name NVARCHAR(MAX),
    category NVARCHAR(255),
    discounted_price FLOAT,
    actual_price FLOAT,
    discount_percentage FLOAT,
    rating FLOAT,
    rating_count INT,
    price_saved FLOAT,
    discount_bucket NVARCHAR(50)
);

CREATE TABLE dbo.gold_top_rated
(
    product_id NVARCHAR(100),
    product_name NVARCHAR(MAX),
    rating FLOAT,
    rating_count INT
);

CREATE TABLE dbo.gold_highest_discount
(
    product_id NVARCHAR(100),
    product_name NVARCHAR(MAX),
    discount_percentage FLOAT,
    price_saved FLOAT
);

CREATE TABLE dbo.gold_kpi
(
    total_products INT,
    average_rating FLOAT,
    average_discount FLOAT,
    maximum_price FLOAT,
    minimum_price FLOAT,
    total_categories INT
);