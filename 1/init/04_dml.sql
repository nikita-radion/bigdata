INSERT INTO dim_country (country_name)
SELECT DISTINCT country FROM (
    SELECT customer_country AS country FROM raw_data WHERE customer_country IS NOT NULL
    UNION
    SELECT seller_country FROM raw_data WHERE seller_country IS NOT NULL
    UNION
    SELECT store_country FROM raw_data WHERE store_country IS NOT NULL
    UNION
    SELECT supplier_country FROM raw_data WHERE supplier_country IS NOT NULL
) sub
ON CONFLICT (country_name) DO NOTHING;

INSERT INTO dim_brand (brand_name)
SELECT DISTINCT product_brand FROM raw_data WHERE product_brand IS NOT NULL
ON CONFLICT (brand_name) DO NOTHING;

INSERT INTO dim_category (category_name)
SELECT DISTINCT product_category FROM raw_data WHERE product_category IS NOT NULL
ON CONFLICT (category_name) DO NOTHING;

INSERT INTO dim_pet_category (pet_category_name)
SELECT DISTINCT pet_category FROM raw_data WHERE pet_category IS NOT NULL
ON CONFLICT (pet_category_name) DO NOTHING;

INSERT INTO dim_pet_type (pet_type_name)
SELECT DISTINCT customer_pet_type FROM raw_data WHERE customer_pet_type IS NOT NULL
ON CONFLICT (pet_type_name) DO NOTHING;

INSERT INTO dim_pet_breed (pet_breed_name)
SELECT DISTINCT customer_pet_breed FROM raw_data WHERE customer_pet_breed IS NOT NULL
ON CONFLICT (pet_breed_name) DO NOTHING;

INSERT INTO dim_material (material_name)
SELECT DISTINCT product_material FROM raw_data WHERE product_material IS NOT NULL
ON CONFLICT (material_name) DO NOTHING;

INSERT INTO dim_supplier (supplier_name, supplier_contact, supplier_email, supplier_phone, supplier_address, supplier_city, country_id)
SELECT DISTINCT ON (r.supplier_name)
    r.supplier_name,
    r.supplier_contact,
    r.supplier_email,
    r.supplier_phone,
    r.supplier_address,
    r.supplier_city,
    c.country_id
FROM raw_data r
LEFT JOIN dim_country c ON c.country_name = r.supplier_country
WHERE r.supplier_name IS NOT NULL
ORDER BY r.supplier_name
ON CONFLICT (supplier_name) DO NOTHING;

INSERT INTO dim_customer (customer_id, first_name, last_name, age, email, postal_code, country_id, pet_type_id, pet_name, pet_breed_id)
SELECT DISTINCT ON (r.sale_customer_id)
    r.sale_customer_id,
    r.customer_first_name,
    r.customer_last_name,
    r.customer_age,
    r.customer_email,
    r.customer_postal_code,
    c.country_id,
    pt.pet_type_id,
    r.customer_pet_name,
    pb.pet_breed_id
FROM raw_data r
LEFT JOIN dim_country c ON c.country_name = r.customer_country
LEFT JOIN dim_pet_type pt ON pt.pet_type_name = r.customer_pet_type
LEFT JOIN dim_pet_breed pb ON pb.pet_breed_name = r.customer_pet_breed
ORDER BY r.sale_customer_id
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO dim_seller (seller_id, first_name, last_name, email, postal_code, country_id)
SELECT DISTINCT ON (r.sale_seller_id)
    r.sale_seller_id,
    r.seller_first_name,
    r.seller_last_name,
    r.seller_email,
    r.seller_postal_code,
    c.country_id
FROM raw_data r
LEFT JOIN dim_country c ON c.country_name = r.seller_country
ORDER BY r.sale_seller_id
ON CONFLICT (seller_id) DO NOTHING;

INSERT INTO dim_product (product_id, product_name, category_id, price, quantity, weight, color, size, brand_id, material_id, description, rating, reviews, release_date, expiry_date, pet_category_id, supplier_id)
SELECT DISTINCT ON (r.sale_product_id)
    r.sale_product_id,
    r.product_name,
    cat.category_id,
    r.product_price,
    r.product_quantity,
    r.product_weight,
    r.product_color,
    r.product_size,
    b.brand_id,
    m.material_id,
    r.product_description,
    r.product_rating,
    r.product_reviews,
    TO_DATE(r.product_release_date, 'MM/DD/YYYY'),
    TO_DATE(r.product_expiry_date, 'MM/DD/YYYY'),
    pc.pet_category_id,
    s.supplier_id
FROM raw_data r
LEFT JOIN dim_category cat ON cat.category_name = r.product_category
LEFT JOIN dim_brand b ON b.brand_name = r.product_brand
LEFT JOIN dim_material m ON m.material_name = r.product_material
LEFT JOIN dim_pet_category pc ON pc.pet_category_name = r.pet_category
LEFT JOIN dim_supplier s ON s.supplier_name = r.supplier_name
ORDER BY r.sale_product_id
ON CONFLICT (product_id) DO NOTHING;

INSERT INTO dim_store (store_name, store_location, store_city, store_state, country_id, store_phone, store_email)
SELECT DISTINCT ON (r.store_name)
    r.store_name,
    r.store_location,
    r.store_city,
    r.store_state,
    c.country_id,
    r.store_phone,
    r.store_email
FROM raw_data r
LEFT JOIN dim_country c ON c.country_name = r.store_country
WHERE r.store_name IS NOT NULL
ORDER BY r.store_name
ON CONFLICT (store_name) DO NOTHING;

INSERT INTO fact_sales (customer_id, seller_id, product_id, store_id, sale_date, sale_quantity, sale_total_price)
SELECT
    r.sale_customer_id,
    r.sale_seller_id,
    r.sale_product_id,
    st.store_id,
    TO_DATE(r.sale_date, 'MM/DD/YYYY'),
    r.sale_quantity,
    r.sale_total_price
FROM raw_data r
LEFT JOIN dim_store st ON st.store_name = r.store_name;
