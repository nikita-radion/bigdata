DROP TABLE IF EXISTS clickhouse.default.report_product_sales;
DROP TABLE IF EXISTS clickhouse.default.report_customer_sales;
DROP TABLE IF EXISTS clickhouse.default.report_time_sales;
DROP TABLE IF EXISTS clickhouse.default.report_store_sales;
DROP TABLE IF EXISTS clickhouse.default.report_supplier_sales;
DROP TABLE IF EXISTS clickhouse.default.report_product_quality;

CREATE TABLE clickhouse.default.report_product_sales (
    product_name VARCHAR,
    category_name VARCHAR,
    total_quantity INTEGER,
    total_revenue DOUBLE,
    avg_rating DOUBLE,
    total_reviews INTEGER
);

INSERT INTO clickhouse.default.report_product_sales
SELECT
    p.product_name,
    cat.category_name,
    CAST(SUM(f.sale_quantity) AS INTEGER),
    SUM(f.sale_total_price),
    AVG(p.rating),
    CAST(SUM(p.reviews) AS INTEGER)
FROM clickhouse.default.fact_sales f
JOIN clickhouse.default.dim_product p ON f.product_id = p.product_id
LEFT JOIN clickhouse.default.dim_category cat ON p.category_id = cat.category_id
GROUP BY p.product_name, cat.category_name
ORDER BY SUM(f.sale_total_price) DESC
LIMIT 10;

CREATE TABLE clickhouse.default.report_customer_sales (
    customer_id INTEGER,
    first_name VARCHAR,
    last_name VARCHAR,
    country_name VARCHAR,
    total_purchases DOUBLE,
    order_count INTEGER,
    avg_check DOUBLE
);

INSERT INTO clickhouse.default.report_customer_sales
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    co.country_name,
    SUM(f.sale_total_price),
    CAST(COUNT(*) AS INTEGER),
    AVG(f.sale_total_price)
FROM clickhouse.default.fact_sales f
JOIN clickhouse.default.dim_customer c ON f.customer_id = c.customer_id
LEFT JOIN clickhouse.default.dim_country co ON c.country_id = co.country_id
GROUP BY c.customer_id, c.first_name, c.last_name, co.country_name
ORDER BY SUM(f.sale_total_price) DESC
LIMIT 10;

CREATE TABLE clickhouse.default.report_time_sales (
    sale_year INTEGER,
    sale_month INTEGER,
    total_revenue DOUBLE,
    total_quantity INTEGER,
    order_count INTEGER,
    avg_order_size DOUBLE
);

INSERT INTO clickhouse.default.report_time_sales
SELECT
    CAST(YEAR(f.sale_date) AS INTEGER),
    CAST(MONTH(f.sale_date) AS INTEGER),
    SUM(f.sale_total_price),
    CAST(SUM(f.sale_quantity) AS INTEGER),
    CAST(COUNT(*) AS INTEGER),
    AVG(f.sale_total_price)
FROM clickhouse.default.fact_sales f
WHERE f.sale_date IS NOT NULL
GROUP BY YEAR(f.sale_date), MONTH(f.sale_date);

CREATE TABLE clickhouse.default.report_store_sales (
    store_name VARCHAR,
    city VARCHAR,
    country_name VARCHAR,
    total_revenue DOUBLE,
    order_count INTEGER,
    avg_check DOUBLE
);

INSERT INTO clickhouse.default.report_store_sales
SELECT
    s.store_name,
    s.city,
    co.country_name,
    SUM(f.sale_total_price),
    CAST(COUNT(*) AS INTEGER),
    AVG(f.sale_total_price)
FROM clickhouse.default.fact_sales f
JOIN clickhouse.default.dim_store s ON f.store_id = s.store_id
LEFT JOIN clickhouse.default.dim_country co ON s.country_id = co.country_id
GROUP BY s.store_name, s.city, co.country_name
ORDER BY SUM(f.sale_total_price) DESC
LIMIT 5;

CREATE TABLE clickhouse.default.report_supplier_sales (
    supplier_name VARCHAR,
    city VARCHAR,
    country_name VARCHAR,
    total_revenue DOUBLE,
    avg_product_price DOUBLE,
    product_count INTEGER
);

INSERT INTO clickhouse.default.report_supplier_sales
SELECT
    sup.supplier_name,
    sup.city,
    co.country_name,
    SUM(f.sale_total_price),
    AVG(p.price),
    CAST(COUNT(DISTINCT p.product_id) AS INTEGER)
FROM clickhouse.default.fact_sales f
JOIN clickhouse.default.dim_product p ON f.product_id = p.product_id
JOIN clickhouse.default.dim_supplier sup ON p.supplier_id = sup.supplier_id
LEFT JOIN clickhouse.default.dim_country co ON sup.country_id = co.country_id
GROUP BY sup.supplier_name, sup.city, co.country_name
ORDER BY SUM(f.sale_total_price) DESC
LIMIT 5;

CREATE TABLE clickhouse.default.report_product_quality (
    product_name VARCHAR,
    category_name VARCHAR,
    rating DOUBLE,
    reviews INTEGER,
    total_quantity INTEGER,
    total_revenue DOUBLE
);

INSERT INTO clickhouse.default.report_product_quality
SELECT
    p.product_name,
    cat.category_name,
    p.rating,
    CAST(p.reviews AS INTEGER),
    CAST(SUM(f.sale_quantity) AS INTEGER),
    SUM(f.sale_total_price)
FROM clickhouse.default.fact_sales f
JOIN clickhouse.default.dim_product p ON f.product_id = p.product_id
LEFT JOIN clickhouse.default.dim_category cat ON p.category_id = cat.category_id
WHERE p.rating IS NOT NULL
GROUP BY p.product_name, cat.category_name, p.rating, p.reviews;
