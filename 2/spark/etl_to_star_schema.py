from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType

PG_URL = "jdbc:postgresql://postgres:5432/etl_lab"
PG_PROPERTIES = {"user": "postgres", "password": "postgres", "driver": "org.postgresql.Driver"}


def main():
    spark = SparkSession.builder \
        .appName("ETL to Star Schema") \
        .getOrCreate()

    raw = spark.read.jdbc(PG_URL, "raw_data", properties=PG_PROPERTIES)
    raw.cache()

    # --- sub-dimensions ---

    countries = raw.select("customer_country").union(
        raw.select("seller_country")).union(
        raw.select("store_country")).union(
        raw.select("supplier_country")
    ).distinct().withColumnRenamed("customer_country", "country_name").filter(F.col("country_name").isNotNull())
    countries = countries.withColumn("country_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    countries.write.jdbc(PG_URL, "dim_country", mode="overwrite", properties=PG_PROPERTIES)
    country_map = {row.country_name: row.country_id for row in countries.collect()}
    country_udf = F.udf(lambda x: country_map.get(x), IntegerType())

    brands = raw.select(F.col("product_brand").alias("brand_name")).distinct().filter(F.col("brand_name").isNotNull())
    brands = brands.withColumn("brand_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    brands.write.jdbc(PG_URL, "dim_brand", mode="overwrite", properties=PG_PROPERTIES)
    brand_map = {row.brand_name: row.brand_id for row in brands.collect()}
    brand_udf = F.udf(lambda x: brand_map.get(x), IntegerType())

    categories = raw.select(F.col("product_category").alias("category_name")).distinct().filter(F.col("category_name").isNotNull())
    categories = categories.withColumn("category_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    categories.write.jdbc(PG_URL, "dim_category", mode="overwrite", properties=PG_PROPERTIES)
    cat_map = {row.category_name: row.category_id for row in categories.collect()}
    cat_udf = F.udf(lambda x: cat_map.get(x), IntegerType())

    pet_categories = raw.select(F.col("pet_category").alias("pet_category_name")).distinct().filter(F.col("pet_category_name").isNotNull())
    pet_categories = pet_categories.withColumn("pet_category_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    pet_categories.write.jdbc(PG_URL, "dim_pet_category", mode="overwrite", properties=PG_PROPERTIES)
    petcat_map = {row.pet_category_name: row.pet_category_id for row in pet_categories.collect()}
    petcat_udf = F.udf(lambda x: petcat_map.get(x), IntegerType())

    pet_types = raw.select(F.col("customer_pet_type").alias("pet_type_name")).distinct().filter(F.col("pet_type_name").isNotNull())
    pet_types = pet_types.withColumn("pet_type_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    pet_types.write.jdbc(PG_URL, "dim_pet_type", mode="overwrite", properties=PG_PROPERTIES)
    pettype_map = {row.pet_type_name: row.pet_type_id for row in pet_types.collect()}
    pettype_udf = F.udf(lambda x: pettype_map.get(x), IntegerType())

    pet_breeds = raw.select(F.col("customer_pet_breed").alias("pet_breed_name")).distinct().filter(F.col("pet_breed_name").isNotNull())
    pet_breeds = pet_breeds.withColumn("pet_breed_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    pet_breeds.write.jdbc(PG_URL, "dim_pet_breed", mode="overwrite", properties=PG_PROPERTIES)
    petbreed_map = {row.pet_breed_name: row.pet_breed_id for row in pet_breeds.collect()}
    petbreed_udf = F.udf(lambda x: petbreed_map.get(x), IntegerType())

    materials = raw.select(F.col("product_material").alias("material_name")).distinct().filter(F.col("material_name").isNotNull())
    materials = materials.withColumn("material_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    materials.write.jdbc(PG_URL, "dim_material", mode="overwrite", properties=PG_PROPERTIES)
    mat_map = {row.material_name: row.material_id for row in materials.collect()}
    mat_udf = F.udf(lambda x: mat_map.get(x), IntegerType())

    # --- dim_supplier ---

    dim_supplier = raw.dropDuplicates(["supplier_name"]).filter(F.col("supplier_name").isNotNull()).select(
        F.col("supplier_name"),
        F.col("supplier_contact"),
        F.col("supplier_email"),
        F.col("supplier_phone"),
        F.col("supplier_address"),
        F.col("supplier_city"),
        country_udf(F.col("supplier_country")).alias("country_id")
    )
    dim_supplier = dim_supplier.withColumn("supplier_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    dim_supplier.write.jdbc(PG_URL, "dim_supplier", mode="overwrite", properties=PG_PROPERTIES)
    supplier_map = {row.supplier_name: row.supplier_id for row in dim_supplier.collect()}
    supplier_udf = F.udf(lambda x: supplier_map.get(x), IntegerType())

    # --- dim_customer ---

    dim_customer = raw.dropDuplicates(["sale_customer_id"]).select(
        F.col("sale_customer_id").alias("customer_id"),
        F.col("customer_first_name").alias("first_name"),
        F.col("customer_last_name").alias("last_name"),
        F.col("customer_age").alias("age"),
        F.col("customer_email").alias("email"),
        F.col("customer_postal_code").alias("postal_code"),
        country_udf(F.col("customer_country")).alias("country_id"),
        pettype_udf(F.col("customer_pet_type")).alias("pet_type_id"),
        F.col("customer_pet_name").alias("pet_name"),
        petbreed_udf(F.col("customer_pet_breed")).alias("pet_breed_id")
    )
    dim_customer.write.jdbc(PG_URL, "dim_customer", mode="overwrite", properties=PG_PROPERTIES)

    # --- dim_seller ---

    dim_seller = raw.dropDuplicates(["sale_seller_id"]).select(
        F.col("sale_seller_id").alias("seller_id"),
        F.col("seller_first_name").alias("first_name"),
        F.col("seller_last_name").alias("last_name"),
        F.col("seller_email").alias("email"),
        F.col("seller_postal_code").alias("postal_code"),
        country_udf(F.col("seller_country")).alias("country_id")
    )
    dim_seller.write.jdbc(PG_URL, "dim_seller", mode="overwrite", properties=PG_PROPERTIES)

    # --- dim_product ---

    dim_product = raw.dropDuplicates(["sale_product_id"]).select(
        F.col("sale_product_id").alias("product_id"),
        F.col("product_name"),
        cat_udf(F.col("product_category")).alias("category_id"),
        F.col("product_price").alias("price"),
        F.col("product_quantity").alias("quantity"),
        F.col("product_weight").alias("weight"),
        F.col("product_color").alias("color"),
        F.col("product_size").alias("size"),
        brand_udf(F.col("product_brand")).alias("brand_id"),
        mat_udf(F.col("product_material")).alias("material_id"),
        F.col("product_description").alias("description"),
        F.col("product_rating").alias("rating"),
        F.col("product_reviews").alias("reviews"),
        F.to_date(F.col("product_release_date"), "M/d/yyyy").alias("release_date"),
        F.to_date(F.col("product_expiry_date"), "M/d/yyyy").alias("expiry_date"),
        petcat_udf(F.col("pet_category")).alias("pet_category_id"),
        supplier_udf(F.col("supplier_name")).alias("supplier_id")
    )
    dim_product.write.jdbc(PG_URL, "dim_product", mode="overwrite", properties=PG_PROPERTIES)

    # --- dim_store ---

    dim_store = raw.dropDuplicates(["store_name"]).filter(F.col("store_name").isNotNull()).select(
        F.col("store_name"),
        F.col("store_location"),
        F.col("store_city"),
        F.col("store_state"),
        country_udf(F.col("store_country")).alias("country_id"),
        F.col("store_phone"),
        F.col("store_email")
    )
    dim_store = dim_store.withColumn("store_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    dim_store.write.jdbc(PG_URL, "dim_store", mode="overwrite", properties=PG_PROPERTIES)
    store_map = {row.store_name: row.store_id for row in dim_store.collect()}
    store_udf = F.udf(lambda x: store_map.get(x), IntegerType())

    # --- fact_sales ---

    fact_sales = raw.select(
        F.col("sale_customer_id").alias("customer_id"),
        F.col("sale_seller_id").alias("seller_id"),
        F.col("sale_product_id").alias("product_id"),
        store_udf(F.col("store_name")).alias("store_id"),
        F.to_date(F.col("sale_date"), "M/d/yyyy").alias("sale_date"),
        F.col("sale_quantity"),
        F.col("sale_total_price")
    )
    fact_sales = fact_sales.withColumn("sale_id", F.monotonically_increasing_id().cast(IntegerType()) + 1)
    fact_sales.write.jdbc(PG_URL, "fact_sales", mode="overwrite", properties=PG_PROPERTIES)

    spark.stop()


if __name__ == "__main__":
    main()
