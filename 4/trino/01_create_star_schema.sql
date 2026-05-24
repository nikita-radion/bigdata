DROP TABLE IF EXISTS clickhouse.default.fact_sales;
DROP TABLE IF EXISTS clickhouse.default.dim_product;
DROP TABLE IF EXISTS clickhouse.default.dim_customer;
DROP TABLE IF EXISTS clickhouse.default.dim_seller;
DROP TABLE IF EXISTS clickhouse.default.dim_store;
DROP TABLE IF EXISTS clickhouse.default.dim_supplier;
DROP TABLE IF EXISTS clickhouse.default.dim_country;
DROP TABLE IF EXISTS clickhouse.default.dim_category;
DROP TABLE IF EXISTS clickhouse.default.dim_brand;

CREATE TABLE clickhouse.default.dim_country (
    country_id INTEGER,
    country_name VARCHAR
);

INSERT INTO clickhouse.default.dim_country
SELECT CAST(ROW_NUMBER() OVER (ORDER BY country_name) AS INTEGER) AS country_id, country_name
FROM (
    SELECT DISTINCT country_name FROM (
        SELECT customer_country AS country_name FROM clickhouse.default.raw_data WHERE customer_country IS NOT NULL AND customer_country <> ''
        UNION
        SELECT customer_country FROM postgresql.public.raw_data WHERE customer_country IS NOT NULL AND customer_country <> ''
        UNION
        SELECT seller_country FROM clickhouse.default.raw_data WHERE seller_country IS NOT NULL AND seller_country <> ''
        UNION
        SELECT seller_country FROM postgresql.public.raw_data WHERE seller_country IS NOT NULL AND seller_country <> ''
        UNION
        SELECT store_country FROM clickhouse.default.raw_data WHERE store_country IS NOT NULL AND store_country <> ''
        UNION
        SELECT store_country FROM postgresql.public.raw_data WHERE store_country IS NOT NULL AND store_country <> ''
        UNION
        SELECT supplier_country FROM clickhouse.default.raw_data WHERE supplier_country IS NOT NULL AND supplier_country <> ''
        UNION
        SELECT supplier_country FROM postgresql.public.raw_data WHERE supplier_country IS NOT NULL AND supplier_country <> ''
    ) all_countries
) d;

CREATE TABLE clickhouse.default.dim_category (
    category_id INTEGER,
    category_name VARCHAR
);

INSERT INTO clickhouse.default.dim_category
SELECT CAST(ROW_NUMBER() OVER (ORDER BY category_name) AS INTEGER), category_name
FROM (
    SELECT DISTINCT product_category AS category_name FROM (
        SELECT product_category FROM clickhouse.default.raw_data WHERE product_category IS NOT NULL AND product_category <> ''
        UNION
        SELECT product_category FROM postgresql.public.raw_data WHERE product_category IS NOT NULL AND product_category <> ''
    ) t
) d;

CREATE TABLE clickhouse.default.dim_brand (
    brand_id INTEGER,
    brand_name VARCHAR
);

INSERT INTO clickhouse.default.dim_brand
SELECT CAST(ROW_NUMBER() OVER (ORDER BY brand_name) AS INTEGER), brand_name
FROM (
    SELECT DISTINCT product_brand AS brand_name FROM (
        SELECT product_brand FROM clickhouse.default.raw_data WHERE product_brand IS NOT NULL AND product_brand <> ''
        UNION
        SELECT product_brand FROM postgresql.public.raw_data WHERE product_brand IS NOT NULL AND product_brand <> ''
    ) t
) d;

CREATE TABLE clickhouse.default.dim_customer (
    customer_id INTEGER,
    first_name VARCHAR,
    last_name VARCHAR,
    age INTEGER,
    email VARCHAR,
    country_id INTEGER,
    postal_code VARCHAR
);

INSERT INTO clickhouse.default.dim_customer
SELECT
    CAST(sale_customer_id AS INTEGER),
    customer_first_name,
    customer_last_name,
    CAST(customer_age AS INTEGER),
    customer_email,
    co.country_id,
    customer_postal_code
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY sale_customer_id ORDER BY sale_customer_id) AS rn
    FROM (
        SELECT sale_customer_id, customer_first_name, customer_last_name, customer_age, customer_email, customer_country, customer_postal_code FROM clickhouse.default.raw_data
        UNION ALL
        SELECT sale_customer_id, customer_first_name, customer_last_name, customer_age, customer_email, customer_country, customer_postal_code FROM postgresql.public.raw_data
    ) t
) d
LEFT JOIN clickhouse.default.dim_country co ON d.customer_country = co.country_name
WHERE d.rn = 1;

CREATE TABLE clickhouse.default.dim_seller (
    seller_id INTEGER,
    first_name VARCHAR,
    last_name VARCHAR,
    email VARCHAR,
    country_id INTEGER,
    postal_code VARCHAR
);

INSERT INTO clickhouse.default.dim_seller
SELECT
    CAST(sale_seller_id AS INTEGER),
    seller_first_name,
    seller_last_name,
    seller_email,
    co.country_id,
    seller_postal_code
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY sale_seller_id ORDER BY sale_seller_id) AS rn
    FROM (
        SELECT sale_seller_id, seller_first_name, seller_last_name, seller_email, seller_country, seller_postal_code FROM clickhouse.default.raw_data
        UNION ALL
        SELECT sale_seller_id, seller_first_name, seller_last_name, seller_email, seller_country, seller_postal_code FROM postgresql.public.raw_data
    ) t
) d
LEFT JOIN clickhouse.default.dim_country co ON d.seller_country = co.country_name
WHERE d.rn = 1;

CREATE TABLE clickhouse.default.dim_supplier (
    supplier_id INTEGER,
    supplier_name VARCHAR,
    supplier_contact VARCHAR,
    supplier_email VARCHAR,
    supplier_phone VARCHAR,
    supplier_address VARCHAR,
    city VARCHAR,
    country_id INTEGER
);

INSERT INTO clickhouse.default.dim_supplier
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY supplier_name, supplier_city) AS INTEGER),
    supplier_name,
    supplier_contact,
    supplier_email,
    supplier_phone,
    supplier_address,
    supplier_city,
    co.country_id
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY supplier_name, supplier_city ORDER BY supplier_name) AS rn
    FROM (
        SELECT supplier_name, supplier_contact, supplier_email, supplier_phone, supplier_address, supplier_city, supplier_country FROM clickhouse.default.raw_data WHERE supplier_name IS NOT NULL AND supplier_name <> ''
        UNION ALL
        SELECT supplier_name, supplier_contact, supplier_email, supplier_phone, supplier_address, supplier_city, supplier_country FROM postgresql.public.raw_data WHERE supplier_name IS NOT NULL AND supplier_name <> ''
    ) t
) d
LEFT JOIN clickhouse.default.dim_country co ON d.supplier_country = co.country_name
WHERE d.rn = 1;

CREATE TABLE clickhouse.default.dim_store (
    store_id INTEGER,
    store_name VARCHAR,
    store_location VARCHAR,
    city VARCHAR,
    state VARCHAR,
    country_id INTEGER,
    phone VARCHAR,
    email VARCHAR
);

INSERT INTO clickhouse.default.dim_store
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY store_name, store_city) AS INTEGER),
    store_name,
    store_location,
    store_city,
    store_state,
    co.country_id,
    store_phone,
    store_email
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY store_name, store_city ORDER BY store_name) AS rn
    FROM (
        SELECT store_name, store_location, store_city, store_state, store_country, store_phone, store_email FROM clickhouse.default.raw_data WHERE store_name IS NOT NULL AND store_name <> ''
        UNION ALL
        SELECT store_name, store_location, store_city, store_state, store_country, store_phone, store_email FROM postgresql.public.raw_data WHERE store_name IS NOT NULL AND store_name <> ''
    ) t
) d
LEFT JOIN clickhouse.default.dim_country co ON d.store_country = co.country_name
WHERE d.rn = 1;

CREATE TABLE clickhouse.default.dim_product (
    product_id INTEGER,
    product_name VARCHAR,
    category_id INTEGER,
    price DOUBLE,
    brand_id INTEGER,
    material VARCHAR,
    weight DOUBLE,
    color VARCHAR,
    size VARCHAR,
    rating DOUBLE,
    reviews INTEGER,
    supplier_id INTEGER
);

INSERT INTO clickhouse.default.dim_product
SELECT
    CAST(d.sale_product_id AS INTEGER),
    d.product_name,
    cat.category_id,
    d.product_price,
    br.brand_id,
    d.product_material,
    d.product_weight,
    d.product_color,
    d.product_size,
    d.product_rating,
    CAST(d.product_reviews AS INTEGER),
    sup.supplier_id
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY sale_product_id ORDER BY sale_product_id) AS rn
    FROM (
        SELECT sale_product_id, product_name, product_category, product_price, product_brand, product_material, product_weight, product_color, product_size, product_rating, product_reviews, supplier_name, supplier_city FROM clickhouse.default.raw_data
        UNION ALL
        SELECT sale_product_id, product_name, product_category, CAST(product_price AS DOUBLE), product_brand, product_material, CAST(product_weight AS DOUBLE), product_color, product_size, CAST(product_rating AS DOUBLE), product_reviews, supplier_name, supplier_city FROM postgresql.public.raw_data
    ) t
) d
LEFT JOIN clickhouse.default.dim_category cat ON d.product_category = cat.category_name
LEFT JOIN clickhouse.default.dim_brand br ON d.product_brand = br.brand_name
LEFT JOIN clickhouse.default.dim_supplier sup ON d.supplier_name = sup.supplier_name AND d.supplier_city = sup.city
WHERE d.rn = 1;

CREATE TABLE clickhouse.default.fact_sales (
    sale_id INTEGER,
    customer_id INTEGER,
    seller_id INTEGER,
    product_id INTEGER,
    store_id INTEGER,
    sale_date DATE,
    sale_quantity INTEGER,
    sale_total_price DOUBLE,
    source_system VARCHAR
);

INSERT INTO clickhouse.default.fact_sales
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY src, raw_id) AS INTEGER) AS sale_id,
    CAST(sale_customer_id AS INTEGER),
    CAST(sale_seller_id AS INTEGER),
    CAST(sale_product_id AS INTEGER),
    s.store_id,
    TRY(CAST(DATE_PARSE(sale_date, '%m/%d/%Y') AS DATE)),
    CAST(sale_quantity AS INTEGER),
    sale_total_price,
    CASE WHEN src = 1 THEN 'clickhouse' ELSE 'postgresql' END
FROM (
    SELECT *, 1 AS src, id AS raw_id FROM clickhouse.default.raw_data
    UNION ALL
    SELECT *, 2 AS src, id AS raw_id FROM postgresql.public.raw_data
) combined
LEFT JOIN clickhouse.default.dim_store s ON combined.store_name = s.store_name AND combined.store_city = s.city;
