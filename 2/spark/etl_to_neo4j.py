from pyspark.sql import SparkSession, functions as F
from decimal import Decimal

PG_URL = "jdbc:postgresql://postgres:5432/etl_lab"
PG_PROPERTIES = {"user": "postgres", "password": "postgres", "driver": "org.postgresql.Driver"}

NEO4J_URI = "bolt://neo4j:7687"
NEO4J_AUTH = ("neo4j", "neo4jpass")


def df_to_dicts(df):
    df = df.na.fill("").na.fill(0)
    results = []
    for row in df.collect():
        d = row.asDict()
        for k, v in d.items():
            if isinstance(v, Decimal):
                d[k] = float(v)
        results.append(d)
    return results


def main():
    spark = SparkSession.builder.appName("ETL to Neo4j").getOrCreate()

    fact_sales = spark.read.jdbc(PG_URL, "fact_sales", properties=PG_PROPERTIES)
    dim_customer = spark.read.jdbc(PG_URL, "dim_customer", properties=PG_PROPERTIES)
    dim_product = spark.read.jdbc(PG_URL, "dim_product", properties=PG_PROPERTIES)
    dim_store = spark.read.jdbc(PG_URL, "dim_store", properties=PG_PROPERTIES)
    dim_supplier = spark.read.jdbc(PG_URL, "dim_supplier", properties=PG_PROPERTIES)
    dim_country = spark.read.jdbc(PG_URL, "dim_country", properties=PG_PROPERTIES)
    dim_category = spark.read.jdbc(PG_URL, "dim_category", properties=PG_PROPERTIES)

    from neo4j import GraphDatabase
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)

    with driver.session() as session:
        session.run("MATCH (n) DETACH DELETE n")

    # Report 1: Sales by products
    sales_products = fact_sales.join(dim_product, "product_id").join(dim_category, "category_id", "left")

    r1 = sales_products.groupBy("product_id", "product_name") \
        .agg(F.sum("sale_quantity").alias("total_quantity"), F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_quantity")).limit(10)
    with driver.session() as session:
        for row in df_to_dicts(r1):
            session.run("CREATE (:TopProduct {product_id: $product_id, product_name: $product_name, total_quantity: $total_quantity, total_revenue: $total_revenue})", row)

    r1b = sales_products.groupBy("category_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"))
    with driver.session() as session:
        for row in df_to_dicts(r1b):
            session.run("CREATE (:CategoryRevenue {category_name: $category_name, total_revenue: $total_revenue})", row)

    r1c = dim_product.select("product_id", "product_name", "rating", "reviews")
    with driver.session() as session:
        for row in df_to_dicts(r1c):
            session.run("CREATE (:ProductRating {product_id: $product_id, product_name: $product_name, rating: $rating, reviews: $reviews})", row)

    # Report 2: Sales by customers
    sales_customers = fact_sales.join(dim_customer, "customer_id").join(dim_country, dim_customer.country_id == dim_country.country_id, "left")

    r2 = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(F.sum("sale_total_price").alias("total_spent")) \
        .orderBy(F.desc("total_spent")).limit(10)
    with driver.session() as session:
        for row in df_to_dicts(r2):
            session.run("CREATE (:TopCustomer {customer_id: $customer_id, first_name: $first_name, last_name: $last_name, total_spent: $total_spent})", row)

    r2b = sales_customers.groupBy("country_name") \
        .agg(F.countDistinct("customer_id").alias("customer_count"))
    with driver.session() as session:
        for row in df_to_dicts(r2b):
            session.run("CREATE (:CustomersByCountry {country_name: $country_name, customer_count: $customer_count})", row)

    r2c = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(F.avg("sale_total_price").alias("avg_check"), F.count("*").alias("purchases"))
    with driver.session() as session:
        for row in df_to_dicts(r2c):
            session.run("CREATE (:CustomerAvgCheck {customer_id: $customer_id, first_name: $first_name, last_name: $last_name, avg_check: $avg_check, purchases: $purchases})", row)

    # Report 3: Sales by time
    fact_with_date = fact_sales.withColumn("sale_month", F.month("sale_date")).withColumn("sale_year", F.year("sale_date"))

    r3 = fact_with_date.groupBy("sale_year", "sale_month") \
        .agg(F.sum("sale_total_price").alias("monthly_revenue"), F.count("*").alias("order_count"), F.avg("sale_total_price").alias("avg_order_size"))
    with driver.session() as session:
        for row in df_to_dicts(r3):
            session.run("CREATE (:MonthlySales {sale_year: $sale_year, sale_month: $sale_month, monthly_revenue: $monthly_revenue, order_count: $order_count, avg_order_size: $avg_order_size})", row)

    r3b = fact_with_date.groupBy("sale_year") \
        .agg(F.sum("sale_total_price").alias("yearly_revenue"), F.count("*").alias("order_count"))
    with driver.session() as session:
        for row in df_to_dicts(r3b):
            session.run("CREATE (:YearlySales {sale_year: $sale_year, yearly_revenue: $yearly_revenue, order_count: $order_count})", row)

    # Report 4: Sales by stores
    sales_stores = fact_sales.join(dim_store, "store_id").join(dim_country, dim_store.country_id == dim_country.country_id, "left")

    r4 = sales_stores.groupBy("store_id", "store_name", "store_city") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    with driver.session() as session:
        for row in df_to_dicts(r4):
            session.run("CREATE (:TopStore {store_id: $store_id, store_name: $store_name, store_city: $store_city, total_revenue: $total_revenue})", row)

    r4b = sales_stores.groupBy("store_city", "country_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"), F.count("*").alias("sales_count"))
    with driver.session() as session:
        for row in df_to_dicts(r4b):
            session.run("CREATE (:StoreLocation {store_city: $store_city, country_name: $country_name, total_revenue: $total_revenue, sales_count: $sales_count})", row)

    r4c = sales_stores.groupBy("store_id", "store_name") \
        .agg(F.avg("sale_total_price").alias("avg_check"))
    with driver.session() as session:
        for row in df_to_dicts(r4c):
            session.run("CREATE (:StoreAvgCheck {store_id: $store_id, store_name: $store_name, avg_check: $avg_check})", row)

    # Report 5: Sales by suppliers
    sales_suppliers = fact_sales.join(dim_product, "product_id").join(dim_supplier, "supplier_id") \
        .join(dim_country, dim_supplier.country_id == dim_country.country_id, "left")

    r5 = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    with driver.session() as session:
        for row in df_to_dicts(r5):
            session.run("CREATE (:TopSupplier {supplier_id: $supplier_id, supplier_name: $supplier_name, total_revenue: $total_revenue})", row)

    r5b = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.avg("price").alias("avg_product_price"))
    with driver.session() as session:
        for row in df_to_dicts(r5b):
            session.run("CREATE (:SupplierAvgPrice {supplier_id: $supplier_id, supplier_name: $supplier_name, avg_product_price: $avg_product_price})", row)

    r5c = sales_suppliers.groupBy("country_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"), F.count("*").alias("sales_count"))
    with driver.session() as session:
        for row in df_to_dicts(r5c):
            session.run("CREATE (:SupplierByCountry {country_name: $country_name, total_revenue: $total_revenue, sales_count: $sales_count})", row)

    # Report 6: Product quality
    product_sales = fact_sales.join(dim_product, "product_id")

    r6 = dim_product.select("product_id", "product_name", "rating", "reviews")
    with driver.session() as session:
        for row in df_to_dicts(r6):
            session.run("CREATE (:ProductQuality {product_id: $product_id, product_name: $product_name, rating: $rating, reviews: $reviews})", row)

    r6b = product_sales.groupBy("product_id", "product_name", "rating") \
        .agg(F.sum("sale_quantity").alias("total_sold"))
    with driver.session() as session:
        for row in df_to_dicts(r6b):
            session.run("CREATE (:RatingVsSales {product_id: $product_id, product_name: $product_name, rating: $rating, total_sold: $total_sold})", row)

    r6c = dim_product.select("product_id", "product_name", "rating", "reviews") \
        .orderBy(F.desc("reviews")).limit(20)
    with driver.session() as session:
        for row in df_to_dicts(r6c):
            session.run("CREATE (:MostReviewed {product_id: $product_id, product_name: $product_name, rating: $rating, reviews: $reviews})", row)

    driver.close()
    spark.stop()


if __name__ == "__main__":
    main()
