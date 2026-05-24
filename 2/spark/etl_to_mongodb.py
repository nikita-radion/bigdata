from pyspark.sql import SparkSession, functions as F
from decimal import Decimal

PG_URL = "jdbc:postgresql://postgres:5432/etl_lab"
PG_PROPERTIES = {"user": "postgres", "password": "postgres", "driver": "org.postgresql.Driver"}

MONGO_URI = "mongodb://mongodb:27017"
MONGO_DB = "reports"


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


def write_to_mongo(db, collection_name, rows):
    if not rows:
        return
    col = db[collection_name]
    col.drop()
    col.insert_many(rows)


def main():
    spark = SparkSession.builder.appName("ETL to MongoDB").getOrCreate()

    fact_sales = spark.read.jdbc(PG_URL, "fact_sales", properties=PG_PROPERTIES)
    dim_customer = spark.read.jdbc(PG_URL, "dim_customer", properties=PG_PROPERTIES)
    dim_product = spark.read.jdbc(PG_URL, "dim_product", properties=PG_PROPERTIES)
    dim_store = spark.read.jdbc(PG_URL, "dim_store", properties=PG_PROPERTIES)
    dim_supplier = spark.read.jdbc(PG_URL, "dim_supplier", properties=PG_PROPERTIES)
    dim_country = spark.read.jdbc(PG_URL, "dim_country", properties=PG_PROPERTIES)
    dim_category = spark.read.jdbc(PG_URL, "dim_category", properties=PG_PROPERTIES)

    from pymongo import MongoClient
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    # Report 1: Sales by products
    sales_products = fact_sales.join(dim_product, "product_id").join(dim_category, "category_id", "left")

    r1 = sales_products.groupBy("product_id", "product_name") \
        .agg(F.sum("sale_quantity").alias("total_quantity"), F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_quantity")).limit(10)
    write_to_mongo(db, "report_top10_products", df_to_dicts(r1))

    r1b = sales_products.groupBy("category_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"))
    write_to_mongo(db, "report_revenue_by_category", df_to_dicts(r1b))

    r1c = dim_product.select("product_id", "product_name", "rating", "reviews")
    write_to_mongo(db, "report_product_ratings", df_to_dicts(r1c))

    # Report 2: Sales by customers
    sales_customers = fact_sales.join(dim_customer, "customer_id").join(dim_country, dim_customer.country_id == dim_country.country_id, "left")

    r2 = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(F.sum("sale_total_price").alias("total_spent")) \
        .orderBy(F.desc("total_spent")).limit(10)
    write_to_mongo(db, "report_top10_customers", df_to_dicts(r2))

    r2b = sales_customers.groupBy("country_name") \
        .agg(F.countDistinct("customer_id").alias("customer_count"))
    write_to_mongo(db, "report_customers_by_country", df_to_dicts(r2b))

    r2c = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(F.avg("sale_total_price").alias("avg_check"), F.count("*").alias("purchases"))
    write_to_mongo(db, "report_customer_avg_check", df_to_dicts(r2c))

    # Report 3: Sales by time
    fact_with_date = fact_sales.withColumn("sale_month", F.month("sale_date")).withColumn("sale_year", F.year("sale_date"))

    r3 = fact_with_date.groupBy("sale_year", "sale_month") \
        .agg(F.sum("sale_total_price").alias("monthly_revenue"), F.count("*").alias("order_count"), F.avg("sale_total_price").alias("avg_order_size"))
    write_to_mongo(db, "report_sales_monthly", df_to_dicts(r3))

    r3b = fact_with_date.groupBy("sale_year") \
        .agg(F.sum("sale_total_price").alias("yearly_revenue"), F.count("*").alias("order_count"))
    write_to_mongo(db, "report_sales_yearly", df_to_dicts(r3b))

    # Report 4: Sales by stores
    sales_stores = fact_sales.join(dim_store, "store_id").join(dim_country, dim_store.country_id == dim_country.country_id, "left")

    r4 = sales_stores.groupBy("store_id", "store_name", "store_city") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    write_to_mongo(db, "report_top5_stores", df_to_dicts(r4))

    r4b = sales_stores.groupBy("store_city", "country_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"), F.count("*").alias("sales_count"))
    write_to_mongo(db, "report_sales_by_store_location", df_to_dicts(r4b))

    r4c = sales_stores.groupBy("store_id", "store_name") \
        .agg(F.avg("sale_total_price").alias("avg_check"))
    write_to_mongo(db, "report_store_avg_check", df_to_dicts(r4c))

    # Report 5: Sales by suppliers
    sales_suppliers = fact_sales.join(dim_product, "product_id").join(dim_supplier, "supplier_id") \
        .join(dim_country, dim_supplier.country_id == dim_country.country_id, "left")

    r5 = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    write_to_mongo(db, "report_top5_suppliers", df_to_dicts(r5))

    r5b = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.avg("price").alias("avg_product_price"))
    write_to_mongo(db, "report_supplier_avg_price", df_to_dicts(r5b))

    r5c = sales_suppliers.groupBy("country_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue"), F.count("*").alias("sales_count"))
    write_to_mongo(db, "report_sales_by_supplier_country", df_to_dicts(r5c))

    # Report 6: Product quality
    product_sales = fact_sales.join(dim_product, "product_id")

    r6 = dim_product.select("product_id", "product_name", "rating", "reviews")
    write_to_mongo(db, "report_product_quality", df_to_dicts(r6))

    r6b = product_sales.groupBy("product_id", "product_name", "rating") \
        .agg(F.sum("sale_quantity").alias("total_sold"))
    write_to_mongo(db, "report_rating_vs_sales", df_to_dicts(r6b))

    r6c = dim_product.select("product_id", "product_name", "rating", "reviews") \
        .orderBy(F.desc("reviews")).limit(20)
    write_to_mongo(db, "report_most_reviewed", df_to_dicts(r6c))

    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
