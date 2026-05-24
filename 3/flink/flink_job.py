from pyflink.table import EnvironmentSettings, TableEnvironment

PG_URL = "jdbc:postgresql://postgres:5432/flink_lab"
PG_USER = "postgres"
PG_PASSWORD = "postgres"
PG_DRIVER = "org.postgresql.Driver"
KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "raw_sales"


def main():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    t_env.get_config().set("parallelism.default", "1")
    t_env.get_config().set("pipeline.operator-chaining", "false")

    t_env.execute_sql(f"""
        CREATE TABLE kafka_source (
            `id` STRING,
            `customer_first_name` STRING,
            `customer_last_name` STRING,
            `customer_age` STRING,
            `customer_email` STRING,
            `customer_country` STRING,
            `customer_postal_code` STRING,
            `customer_pet_type` STRING,
            `customer_pet_name` STRING,
            `customer_pet_breed` STRING,
            `seller_first_name` STRING,
            `seller_last_name` STRING,
            `seller_email` STRING,
            `seller_country` STRING,
            `seller_postal_code` STRING,
            `product_name` STRING,
            `product_category` STRING,
            `product_price` STRING,
            `product_quantity` STRING,
            `sale_date` STRING,
            `sale_customer_id` STRING,
            `sale_seller_id` STRING,
            `sale_product_id` STRING,
            `sale_quantity` STRING,
            `sale_total_price` STRING,
            `store_name` STRING,
            `store_location` STRING,
            `store_city` STRING,
            `store_state` STRING,
            `store_country` STRING,
            `store_phone` STRING,
            `store_email` STRING,
            `pet_category` STRING,
            `product_weight` STRING,
            `product_color` STRING,
            `product_size` STRING,
            `product_brand` STRING,
            `product_material` STRING,
            `product_description` STRING,
            `product_rating` STRING,
            `product_reviews` STRING,
            `product_release_date` STRING,
            `product_expiry_date` STRING,
            `supplier_name` STRING,
            `supplier_contact` STRING,
            `supplier_email` STRING,
            `supplier_phone` STRING,
            `supplier_address` STRING,
            `supplier_city` STRING,
            `supplier_country` STRING,
            `global_sale_id` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'properties.group.id' = 'flink-etl',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    t_env.execute_sql("""
        CREATE VIEW enriched AS
        SELECT
            CAST(NULLIF(`global_sale_id`, '') AS INT) AS row_id,
            CAST(NULLIF(`sale_customer_id`, '') AS INT) AS customer_id,
            `customer_first_name`,
            `customer_last_name`,
            CAST(NULLIF(`customer_age`, '') AS INT) AS customer_age,
            `customer_email`,
            `customer_country`,
            `customer_postal_code`,
            CAST(NULLIF(`sale_seller_id`, '') AS INT) AS seller_id,
            `seller_first_name`,
            `seller_last_name`,
            `seller_email`,
            `seller_country`,
            `seller_postal_code`,
            CAST(NULLIF(`sale_product_id`, '') AS INT) AS product_id,
            `product_name`,
            `product_category`,
            CAST(NULLIF(`product_price`, '') AS DECIMAL(10,2)) AS product_price,
            `product_brand`,
            `product_material`,
            CAST(NULLIF(`product_weight`, '') AS DECIMAL(10,2)) AS product_weight,
            `product_color`,
            `product_size`,
            CAST(NULLIF(`product_rating`, '') AS DECIMAL(3,1)) AS product_rating,
            CAST(NULLIF(`product_reviews`, '') AS INT) AS product_reviews,
            `supplier_name`,
            `supplier_city`,
            `supplier_contact`,
            `supplier_email` AS supplier_email_addr,
            `supplier_phone`,
            `supplier_address`,
            `supplier_country`,
            `store_name`,
            `store_city`,
            `store_location`,
            `store_state`,
            `store_country`,
            `store_phone`,
            `store_email` AS store_email_addr,
            CASE
                WHEN `sale_date` IS NOT NULL AND `sale_date` <> ''
                THEN TO_DATE(`sale_date`, 'M/d/yyyy')
                ELSE NULL
            END AS sale_date,
            CAST(NULLIF(`sale_quantity`, '') AS INT) AS sale_quantity,
            CAST(NULLIF(`sale_total_price`, '') AS DECIMAL(12,2)) AS sale_total_price
        FROM kafka_source
    """)

    jdbc_opts = f"""
        'connector' = 'jdbc',
        'url' = '{PG_URL}',
        'username' = '{PG_USER}',
        'password' = '{PG_PASSWORD}',
        'driver' = '{PG_DRIVER}'
    """

    t_env.execute_sql(f"""
        CREATE TABLE dim_customer_sink (
            customer_id INT,
            first_name STRING,
            last_name STRING,
            age INT,
            email STRING,
            country STRING,
            postal_code STRING,
            PRIMARY KEY (customer_id) NOT ENFORCED
        ) WITH (
            {jdbc_opts},
            'table-name' = 'dim_customer'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE dim_seller_sink (
            seller_id INT,
            first_name STRING,
            last_name STRING,
            email STRING,
            country STRING,
            postal_code STRING,
            PRIMARY KEY (seller_id) NOT ENFORCED
        ) WITH (
            {jdbc_opts},
            'table-name' = 'dim_seller'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE dim_product_sink (
            product_id INT,
            product_name STRING,
            category STRING,
            price DECIMAL(10,2),
            brand STRING,
            material STRING,
            weight DECIMAL(10,2),
            color STRING,
            size STRING,
            rating DECIMAL(3,1),
            reviews INT,
            supplier_name STRING,
            supplier_city STRING,
            PRIMARY KEY (product_id) NOT ENFORCED
        ) WITH (
            {jdbc_opts},
            'table-name' = 'dim_product'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE dim_store_sink (
            store_name STRING,
            store_city STRING,
            store_location STRING,
            store_state STRING,
            store_country STRING,
            store_phone STRING,
            store_email STRING,
            PRIMARY KEY (store_name, store_city) NOT ENFORCED
        ) WITH (
            {jdbc_opts},
            'table-name' = 'dim_store'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE dim_supplier_sink (
            supplier_name STRING,
            supplier_city STRING,
            supplier_contact STRING,
            supplier_email STRING,
            supplier_phone STRING,
            supplier_address STRING,
            supplier_country STRING,
            PRIMARY KEY (supplier_name, supplier_city) NOT ENFORCED
        ) WITH (
            {jdbc_opts},
            'table-name' = 'dim_supplier'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE fact_sales_sink (
            sale_id INT,
            customer_id INT,
            seller_id INT,
            product_id INT,
            store_name STRING,
            store_city STRING,
            sale_date DATE,
            sale_quantity INT,
            sale_total_price DECIMAL(12,2),
            PRIMARY KEY (sale_id) NOT ENFORCED
        ) WITH (
            {jdbc_opts},
            'table-name' = 'fact_sales'
        )
    """)

    stmt_set = t_env.create_statement_set()

    stmt_set.add_insert_sql("""
        INSERT INTO dim_customer_sink
        SELECT customer_id, customer_first_name, customer_last_name,
               customer_age, customer_email, customer_country, customer_postal_code
        FROM enriched
        WHERE customer_id IS NOT NULL
    """)

    stmt_set.add_insert_sql("""
        INSERT INTO dim_seller_sink
        SELECT seller_id, seller_first_name, seller_last_name,
               seller_email, seller_country, seller_postal_code
        FROM enriched
        WHERE seller_id IS NOT NULL
    """)

    stmt_set.add_insert_sql("""
        INSERT INTO dim_product_sink
        SELECT product_id, product_name, product_category, product_price,
               product_brand, product_material, product_weight, product_color,
               product_size, product_rating, product_reviews,
               supplier_name, supplier_city
        FROM enriched
        WHERE product_id IS NOT NULL
    """)

    stmt_set.add_insert_sql("""
        INSERT INTO dim_store_sink
        SELECT store_name, store_city, store_location, store_state,
               store_country, store_phone, store_email_addr
        FROM enriched
        WHERE store_name IS NOT NULL AND store_city IS NOT NULL
    """)

    stmt_set.add_insert_sql("""
        INSERT INTO dim_supplier_sink
        SELECT supplier_name, supplier_city, supplier_contact,
               supplier_email_addr, supplier_phone, supplier_address, supplier_country
        FROM enriched
        WHERE supplier_name IS NOT NULL AND supplier_city IS NOT NULL
    """)

    stmt_set.add_insert_sql("""
        INSERT INTO fact_sales_sink
        SELECT row_id, customer_id, seller_id, product_id,
               store_name, store_city, sale_date, sale_quantity, sale_total_price
        FROM enriched
        WHERE row_id IS NOT NULL
    """)

    stmt_set.execute()


if __name__ == "__main__":
    main()
