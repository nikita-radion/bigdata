from pyspark.sql import SparkSession, functions as F
from decimal import Decimal

PG_URL = "jdbc:postgresql://postgres:5432/etl_lab"
PG_PROPERTIES = {"user": "postgres", "password": "postgres", "driver": "org.postgresql.Driver"}

CASSANDRA_HOST = "cassandra"
KEYSPACE = "reports"


def df_to_rows(df):
    df = df.na.fill("").na.fill(0)
    rows = []
    for row in df.collect():
        d = row.asDict()
        for k, v in d.items():
            if isinstance(v, Decimal):
                d[k] = float(v)
        rows.append(d)
    return rows


def write_to_cassandra(session, table_name, rows):
    if not rows:
        return
    columns = list(rows[0].keys())
    placeholders = ", ".join(["%s"] * len(columns))
    col_names = ", ".join(columns)
    query = f"INSERT INTO {KEYSPACE}.{table_name} ({col_names}) VALUES ({placeholders})"
    for row in rows:
        session.execute(query, [row[c] for c in columns])


def main():
    spark = SparkSession.builder.appName("ETL to Cassandra").getOrCreate()

    fact_sales = spark.read.jdbc(PG_URL, "fact_sales", properties=PG_PROPERTIES)
    dim_customer = spark.read.jdbc(PG_URL, "dim_customer", properties=PG_PROPERTIES)
    dim_product = spark.read.jdbc(PG_URL, "dim_product", properties=PG_PROPERTIES)
    dim_store = spark.read.jdbc(PG_URL, "dim_store", properties=PG_PROPERTIES)
    dim_supplier = spark.read.jdbc(PG_URL, "dim_supplier", properties=PG_PROPERTIES)
    dim_country = spark.read.jdbc(PG_URL, "dim_country", properties=PG_PROPERTIES)
    dim_category = spark.read.jdbc(PG_URL, "dim_category", properties=PG_PROPERTIES)

    from cassandra.cluster import Cluster
    cluster = Cluster([CASSANDRA_HOST])
    cass = cluster.connect()

    cass.execute(f"CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}")
    cass.set_keyspace(KEYSPACE)

    # Report 1: Sales by products
    sales_products = fact_sales.join(dim_product, "product_id").join(dim_category, "category_id", "left")

    r1 = sales_products.groupBy("product_id", "product_name") \
        .agg(F.sum("sale_quantity").alias("total_quantity"), F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_quantity")).limit(10)
    cass.execute("DROP TABLE IF EXISTS report_top10_products")
    cass.execute("CREATE TABLE report_top10_products (product_id int PRIMARY KEY, product_name text, total_quantity bigint, total_revenue double)")
    write_to_cassandra(cass, "report_top10_products", df_to_rows(r1))

    r1b = sales_products.groupBy("category_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"))
    cass.execute("DROP TABLE IF EXISTS report_revenue_by_category")
    cass.execute("CREATE TABLE report_revenue_by_category (category_name text PRIMARY KEY, total_revenue double)")
    write_to_cassandra(cass, "report_revenue_by_category", df_to_rows(r1b))

    r1c = dim_product.select("product_id", "product_name", "rating", "reviews")
    cass.execute("DROP TABLE IF EXISTS report_product_ratings")
    cass.execute("CREATE TABLE report_product_ratings (product_id int PRIMARY KEY, product_name text, rating double, reviews int)")
    write_to_cassandra(cass, "report_product_ratings", df_to_rows(r1c))

    # Report 2: Sales by customers
    sales_customers = fact_sales.join(dim_customer, "customer_id").join(dim_country, dim_customer.country_id == dim_country.country_id, "left")

    r2 = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(F.sum("sale_total_price").alias("total_spent")) \
        .orderBy(F.desc("total_spent")).limit(10)
    cass.execute("DROP TABLE IF EXISTS report_top10_customers")
    cass.execute("CREATE TABLE report_top10_customers (customer_id int PRIMARY KEY, first_name text, last_name text, total_spent double)")
    write_to_cassandra(cass, "report_top10_customers", df_to_rows(r2))

    r2b = sales_customers.groupBy("country_name") \
        .agg(F.countDistinct("customer_id").alias("customer_count"))
    cass.execute("DROP TABLE IF EXISTS report_customers_by_country")
    cass.execute("CREATE TABLE report_customers_by_country (country_name text PRIMARY KEY, customer_count bigint)")
    write_to_cassandra(cass, "report_customers_by_country", df_to_rows(r2b))

    r2c = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(F.avg("sale_total_price").alias("avg_check"), F.count("*").alias("purchases"))
    cass.execute("DROP TABLE IF EXISTS report_customer_avg_check")
    cass.execute("CREATE TABLE report_customer_avg_check (customer_id int PRIMARY KEY, first_name text, last_name text, avg_check double, purchases bigint)")
    write_to_cassandra(cass, "report_customer_avg_check", df_to_rows(r2c))

    # Report 3: Sales by time
    fact_with_date = fact_sales.withColumn("sale_month", F.month("sale_date")).withColumn("sale_year", F.year("sale_date"))

    r3 = fact_with_date.groupBy("sale_year", "sale_month") \
        .agg(F.sum("sale_total_price").alias("monthly_revenue"), F.count("*").alias("order_count"), F.avg("sale_total_price").alias("avg_order_size"))
    cass.execute("DROP TABLE IF EXISTS report_sales_monthly")
    cass.execute("CREATE TABLE report_sales_monthly (sale_year int, sale_month int, monthly_revenue double, order_count bigint, avg_order_size double, PRIMARY KEY (sale_year, sale_month))")
    write_to_cassandra(cass, "report_sales_monthly", df_to_rows(r3))

    r3b = fact_with_date.groupBy("sale_year") \
        .agg(F.sum("sale_total_price").alias("yearly_revenue"), F.count("*").alias("order_count"))
    cass.execute("DROP TABLE IF EXISTS report_sales_yearly")
    cass.execute("CREATE TABLE report_sales_yearly (sale_year int PRIMARY KEY, yearly_revenue double, order_count bigint)")
    write_to_cassandra(cass, "report_sales_yearly", df_to_rows(r3b))

    # Report 4: Sales by stores
    sales_stores = fact_sales.join(dim_store, "store_id").join(dim_country, dim_store.country_id == dim_country.country_id, "left")

    r4 = sales_stores.groupBy("store_id", "store_name", "store_city") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    cass.execute("DROP TABLE IF EXISTS report_top5_stores")
    cass.execute("CREATE TABLE report_top5_stores (store_id int PRIMARY KEY, store_name text, store_city text, total_revenue double)")
    write_to_cassandra(cass, "report_top5_stores", df_to_rows(r4))

    r4b = sales_stores.groupBy("store_city", "country_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"), F.count("*").alias("sales_count"))
    cass.execute("DROP TABLE IF EXISTS report_sales_by_store_location")
    cass.execute("CREATE TABLE report_sales_by_store_location (store_city text, country_name text, total_revenue double, sales_count bigint, PRIMARY KEY (store_city, country_name))")
    write_to_cassandra(cass, "report_sales_by_store_location", df_to_rows(r4b))

    r4c = sales_stores.groupBy("store_id", "store_name") \
        .agg(F.avg("sale_total_price").alias("avg_check"))
    cass.execute("DROP TABLE IF EXISTS report_store_avg_check")
    cass.execute("CREATE TABLE report_store_avg_check (store_id int PRIMARY KEY, store_name text, avg_check double)")
    write_to_cassandra(cass, "report_store_avg_check", df_to_rows(r4c))

    # Report 5: Sales by suppliers
    sales_suppliers = fact_sales.join(dim_product, "product_id").join(dim_supplier, "supplier_id") \
        .join(dim_country, dim_supplier.country_id == dim_country.country_id, "left")

    r5 = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    cass.execute("DROP TABLE IF EXISTS report_top5_suppliers")
    cass.execute("CREATE TABLE report_top5_suppliers (supplier_id int PRIMARY KEY, supplier_name text, total_revenue double)")
    write_to_cassandra(cass, "report_top5_suppliers", df_to_rows(r5))

    r5b = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.avg("price").alias("avg_product_price"))
    cass.execute("DROP TABLE IF EXISTS report_supplier_avg_price")
    cass.execute("CREATE TABLE report_supplier_avg_price (supplier_id int PRIMARY KEY, supplier_name text, avg_product_price double)")
    write_to_cassandra(cass, "report_supplier_avg_price", df_to_rows(r5b))

    r5c = sales_suppliers.groupBy("country_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"), F.count("*").alias("sales_count"))
    cass.execute("DROP TABLE IF EXISTS report_sales_by_supplier_country")
    cass.execute("CREATE TABLE report_sales_by_supplier_country (country_name text PRIMARY KEY, total_revenue double, sales_count bigint)")
    write_to_cassandra(cass, "report_sales_by_supplier_country", df_to_rows(r5c))

    # Report 6: Product quality
    product_sales = fact_sales.join(dim_product, "product_id")

    r6 = dim_product.select("product_id", "product_name", "rating", "reviews")
    cass.execute("DROP TABLE IF EXISTS report_product_quality")
    cass.execute("CREATE TABLE report_product_quality (product_id int PRIMARY KEY, product_name text, rating double, reviews int)")
    write_to_cassandra(cass, "report_product_quality", df_to_rows(r6))

    r6b = product_sales.groupBy("product_id", "product_name", "rating") \
        .agg(F.sum("sale_quantity").alias("total_sold"))
    cass.execute("DROP TABLE IF EXISTS report_rating_vs_sales")
    cass.execute("CREATE TABLE report_rating_vs_sales (product_id int PRIMARY KEY, product_name text, rating double, total_sold bigint)")
    write_to_cassandra(cass, "report_rating_vs_sales", df_to_rows(r6b))

    r6c = dim_product.select("product_id", "product_name", "rating", "reviews") \
        .orderBy(F.desc("reviews")).limit(20)
    cass.execute("DROP TABLE IF EXISTS report_most_reviewed")
    cass.execute("CREATE TABLE report_most_reviewed (product_id int PRIMARY KEY, product_name text, rating double, reviews int)")
    write_to_cassandra(cass, "report_most_reviewed", df_to_rows(r6c))

    cluster.shutdown()
    spark.stop()


if __name__ == "__main__":
    main()
