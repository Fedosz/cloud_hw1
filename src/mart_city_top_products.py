from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def get_spark_session():
    return (
        SparkSession.builder
        .appName("mart_city_top_products")
        .master("local[*]")
        .getOrCreate()
    )


def create_source_dataframes(spark):
    users = spark.createDataFrame(
        [
            ("u1", "Berlin"),
            ("u2", "Berlin"),
            ("u3", "Munich"),
            ("u4", "Hamburg"),
        ],
        ["user_id", "city"],
    )

    orders = spark.createDataFrame(
        [
            ("o1", "u1", "p1", 2, 10.0),
            ("o2", "u1", "p2", 1, 30.0),
            ("o3", "u2", "p1", 1, 10.0),
            ("o4", "u2", "p3", 5, 7.0),
            ("o5", "u3", "p2", 3, 30.0),
            ("o6", "u3", "p3", 1, 7.0),
            ("o7", "u4", "p1", 10, 10.0),
        ],
        ["order_id", "user_id", "product_id", "qty", "price"],
    )

    products = spark.createDataFrame(
        [
            ("p1", "Ring VOLA"),
            ("p2", "Ring POROG"),
            ("p3", "Ring TISHINA"),
        ],
        ["product_id", "product_name"],
    )

    return users, orders, products


def build_mart_city_top_products(users, orders, products):
    orders_with_revenue = orders.withColumn(
        "revenue",
        F.col("qty") * F.col("price"),
    )

    enriched_orders = (
        orders_with_revenue
        .join(users, on="user_id", how="inner")
        .join(products, on="product_id", how="inner")
    )

    city_product_metrics = (
        enriched_orders
        .groupBy("city", "product_id", "product_name")
        .agg(
            F.count("order_id").alias("orders_cnt"),
            F.sum("qty").alias("qty_sum"),
            F.sum("revenue").alias("revenue_sum"),
        )
    )

    city_window = Window.partitionBy("city").orderBy(
        F.desc("revenue_sum"),
        F.asc("product_id"),
    )

    mart_city_top_products = (
        city_product_metrics
        .withColumn("rn", F.row_number().over(city_window))
        .filter(F.col("rn") <= 2)
        .drop("rn")
        .orderBy("city", F.desc("revenue_sum"), "product_id")
    )

    return mart_city_top_products


def write_and_read_back(mart, output_path):
    (
        mart
        .write
        .mode("overwrite")
        .parquet(output_path)
    )

    return mart.sparkSession.read.parquet(output_path)


def main():
    spark = get_spark_session()

    users, orders, products = create_source_dataframes(spark)

    print("Users:")
    users.show()

    print("Orders:")
    orders.show()

    print("Products:")
    products.show()

    mart_city_top_products = build_mart_city_top_products(
        users,
        orders,
        products,
    )

    print("Mart city top products:")
    mart_city_top_products.show(truncate=False)

    output_path = "/tmp/sandbox_zeppelin/mart_city_top_products/"

    print(f"Writing result to: {output_path}")
    mart_from_storage = write_and_read_back(
        mart_city_top_products,
        output_path,
    )

    print("Read back result:")
    mart_from_storage.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()