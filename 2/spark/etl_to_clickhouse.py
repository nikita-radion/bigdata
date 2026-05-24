from pyspark.sql import SparkSession, functions as F

PG_URL = "jdbc:postgresql://postgres:5432/etl_lab"
PG_PROPERTIES = {"user": "postgres", "password": "postgres", "driver": "org.postgresql.Driver"}

CH_URL = "jdbc:clickhouse://clickhouse:8123/default"
CH_PROPERTIES = {
    "user": "default",
    "password": "clickhouse",
    "driver": "com.clickhouse.jdbc.ClickHouseDriver",
    "createTableOptions": "ENGINE = MergeTree() ORDER BY tuple()"
}


def write_to_ch(df, table_name):
    df = df.na.fill("").na.fill(0)
    df.write.jdbc(CH_URL, table_name, mode="overwrite", properties=CH_PROPERTIES)


def main():
    spark = SparkSession.builder \
        .appName("ETL to ClickHouse") \
        .getOrCreate()

    fact_sales = spark.read.jdbc(PG_URL, "fact_sales", properties=PG_PROPERTIES)
    dim_customer = spark.read.jdbc(PG_URL, "dim_customer", properties=PG_PROPERTIES)
    dim_seller = spark.read.jdbc(PG_URL, "dim_seller", properties=PG_PROPERTIES)
    dim_product = spark.read.jdbc(PG_URL, "dim_product", properties=PG_PROPERTIES)
    dim_store = spark.read.jdbc(PG_URL, "dim_store", properties=PG_PROPERTIES)
    dim_supplier = spark.read.jdbc(PG_URL, "dim_supplier", properties=PG_PROPERTIES)
    dim_country = spark.read.jdbc(PG_URL, "dim_country", properties=PG_PROPERTIES)
    dim_category = spark.read.jdbc(PG_URL, "dim_category", properties=PG_PROPERTIES)

    # --- Report 1: Sales by products ---

    sales_products = fact_sales.join(dim_product, "product_id") \
        .join(dim_category, "category_id", "left")

    report1_top10 = sales_products.groupBy("product_id", "product_name") \
        .agg(
            F.sum("sale_quantity").alias("total_quantity"),
            F.sum("sale_total_price").alias("total_revenue")
        ).orderBy(F.desc("total_quantity")).limit(10)
    write_to_ch(report1_top10, "report_top10_products")

    report1_revenue_by_category = sales_products.groupBy("category_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue"))
    write_to_ch(report1_revenue_by_category, "report_revenue_by_category")

    report1_ratings = dim_product.select("product_id", "product_name", "rating", "reviews") \
        .orderBy(F.desc("reviews"))
    write_to_ch(report1_ratings, "report_product_ratings")

    # --- Report 2: Sales by customers ---

    sales_customers = fact_sales.join(dim_customer, "customer_id") \
        .join(dim_country, dim_customer.country_id == dim_country.country_id, "left")

    report2_top10 = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(F.sum("sale_total_price").alias("total_spent")) \
        .orderBy(F.desc("total_spent")).limit(10)
    write_to_ch(report2_top10, "report_top10_customers")

    report2_by_country = sales_customers.groupBy("country_name") \
        .agg(F.countDistinct("customer_id").alias("customer_count")) \
        .orderBy(F.desc("customer_count"))
    write_to_ch(report2_by_country, "report_customers_by_country")

    report2_avg_check = sales_customers.groupBy("customer_id", "first_name", "last_name") \
        .agg(
            F.avg("sale_total_price").alias("avg_check"),
            F.count("*").alias("purchases")
        ).orderBy(F.desc("avg_check"))
    write_to_ch(report2_avg_check, "report_customer_avg_check")

    # --- Report 3: Sales by time ---

    fact_with_date = fact_sales.withColumn("sale_month", F.month("sale_date")) \
        .withColumn("sale_year", F.year("sale_date"))

    report3_monthly = fact_with_date.groupBy("sale_year", "sale_month") \
        .agg(
            F.sum("sale_total_price").alias("monthly_revenue"),
            F.count("*").alias("order_count"),
            F.avg("sale_total_price").alias("avg_order_size")
        ).orderBy("sale_year", "sale_month")
    write_to_ch(report3_monthly, "report_sales_monthly")

    report3_yearly = fact_with_date.groupBy("sale_year") \
        .agg(
            F.sum("sale_total_price").alias("yearly_revenue"),
            F.count("*").alias("order_count")
        ).orderBy("sale_year")
    write_to_ch(report3_yearly, "report_sales_yearly")

    # --- Report 4: Sales by stores ---

    sales_stores = fact_sales.join(dim_store, "store_id") \
        .join(dim_country, dim_store.country_id == dim_country.country_id, "left")

    report4_top5 = sales_stores.groupBy("store_id", "store_name", "store_city") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    write_to_ch(report4_top5, "report_top5_stores")

    report4_by_location = sales_stores.groupBy("store_city", "country_name") \
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.count("*").alias("sales_count")
        ).orderBy(F.desc("total_revenue"))
    write_to_ch(report4_by_location, "report_sales_by_store_location")

    report4_avg_check = sales_stores.groupBy("store_id", "store_name") \
        .agg(F.avg("sale_total_price").alias("avg_check")) \
        .orderBy(F.desc("avg_check"))
    write_to_ch(report4_avg_check, "report_store_avg_check")

    # --- Report 5: Sales by suppliers ---

    sales_suppliers = fact_sales.join(dim_product, "product_id") \
        .join(dim_supplier, "supplier_id") \
        .join(dim_country, dim_supplier.country_id == dim_country.country_id, "left")

    report5_top5 = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.sum("sale_total_price").alias("total_revenue")) \
        .orderBy(F.desc("total_revenue")).limit(5)
    write_to_ch(report5_top5, "report_top5_suppliers")

    report5_avg_price = sales_suppliers.groupBy("supplier_id", "supplier_name") \
        .agg(F.avg("price").alias("avg_product_price")) \
        .orderBy(F.desc("avg_product_price"))
    write_to_ch(report5_avg_price, "report_supplier_avg_price")

    report5_by_country = sales_suppliers.groupBy("country_name") \
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.count("*").alias("sales_count")
        ).orderBy(F.desc("total_revenue"))
    write_to_ch(report5_by_country, "report_sales_by_supplier_country")

    # --- Report 6: Product quality ---

    product_sales = fact_sales.join(dim_product, "product_id")

    report6_best_worst = dim_product.select("product_id", "product_name", "rating", "reviews") \
        .orderBy(F.desc("rating"))
    write_to_ch(report6_best_worst, "report_product_quality")

    report6_correlation = product_sales.groupBy("product_id", "product_name", "rating") \
        .agg(F.sum("sale_quantity").alias("total_sold")) \
        .orderBy(F.desc("total_sold"))
    write_to_ch(report6_correlation, "report_rating_vs_sales")

    report6_most_reviewed = dim_product.select("product_id", "product_name", "rating", "reviews") \
        .orderBy(F.desc("reviews")).limit(20)
    write_to_ch(report6_most_reviewed, "report_most_reviewed")

    spark.stop()


if __name__ == "__main__":
    main()
