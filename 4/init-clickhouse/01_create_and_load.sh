#!/bin/bash
set -e

PW="${CLICKHOUSE_PASSWORD:-clickhouse}"

clickhouse-client --password "$PW" --query "
CREATE TABLE IF NOT EXISTS raw_data (
    id Int32,
    customer_first_name String,
    customer_last_name String,
    customer_age Nullable(Int32),
    customer_email String,
    customer_country String,
    customer_postal_code String,
    customer_pet_type String,
    customer_pet_name String,
    customer_pet_breed String,
    seller_first_name String,
    seller_last_name String,
    seller_email String,
    seller_country String,
    seller_postal_code String,
    product_name String,
    product_category String,
    product_price Nullable(Float64),
    product_quantity Nullable(Int32),
    sale_date String,
    sale_customer_id Int32,
    sale_seller_id Int32,
    sale_product_id Int32,
    sale_quantity Nullable(Int32),
    sale_total_price Nullable(Float64),
    store_name String,
    store_location String,
    store_city String,
    store_state String,
    store_country String,
    store_phone String,
    store_email String,
    pet_category String,
    product_weight Nullable(Float64),
    product_color String,
    product_size String,
    product_brand String,
    product_material String,
    product_description String,
    product_rating Nullable(Float64),
    product_reviews Nullable(Int32),
    product_release_date String,
    product_expiry_date String,
    supplier_name String,
    supplier_contact String,
    supplier_email String,
    supplier_phone String,
    supplier_address String,
    supplier_city String,
    supplier_country String
) ENGINE = MergeTree()
ORDER BY id
"

for i in 0 1 2 3 4; do
    FILE="/data/mock_data_${i}.csv"
    if [ -f "$FILE" ]; then
        clickhouse-client --password "$PW" --query "
            INSERT INTO raw_data FORMAT CSVWithNames
        " < "$FILE"
    fi
done

echo "ClickHouse: loaded files 0-4"
