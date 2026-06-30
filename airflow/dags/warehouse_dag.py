from airflow.decorators import dag, task

from datetime import datetime
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    when,
    count,
    avg,
    max,
    row_number,
    broadcast
)

from pyspark.sql.window import Window

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
)

LANDING_DIR = "/opt/airflow/landing_layer"
SILVER_DIR = "/opt/airflow/silver"
GOLD_DIR = "/opt/airflow/gold"


@dag(
    dag_id="instacart_warehouse_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["warehouse", "spark", "silver", "gold"],
)
def instacart_warehouse_pipeline():

    @task
    def discover_latest_batch():

        batches = sorted(
            [
                d
                for d in os.listdir(LANDING_DIR)
                if d.startswith("run_date=")
            ]
        )

        if not batches:
            raise ValueError(
                "No landing batches found"
            )

        latest_batch = batches[-1]

        batch_path = (
            f"{LANDING_DIR}/{latest_batch}"
        )

        print(
            f"Processing batch: {batch_path}"
        )

        return batch_path

    @task
    def build_silver(batch_path):

        spark = (
        SparkSession.builder
        .appName("instacart-silver")
        .getOrCreate()
         )

        orders_schema = StructType([
        StructField("order_id", IntegerType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("eval_set", StringType(), True),
        StructField("order_number", IntegerType(), True),
        StructField("order_dow", IntegerType(), True),
        StructField("order_hour_of_day", IntegerType(), True),
        StructField("days_since_prior_order", DoubleType(), True),
        ])

        order_products_schema = StructType([
        StructField("order_id", IntegerType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("add_to_cart_order", IntegerType(), True),
        StructField("reordered", IntegerType(), True),
        ])

        products_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("aisle_id", IntegerType(), True),
        StructField("department_id", IntegerType(), True),
        ])

        departments_schema = StructType([
        StructField("department_id", IntegerType(), True),
        StructField("department", StringType(), True),
        ])

        aisles_schema = StructType([
        StructField("aisle_id", IntegerType(), True),
        StructField("aisle", StringType(), True),
        ])


        orders = (
        spark.read
        .schema(orders_schema)
        .option("header", True)
        .csv(f"{batch_path}/orders_chunk_*.csv")
            )
        orders = (
            orders
            .dropDuplicates(["order_id"])
            .filter(
                col("order_id").isNotNull()
            )
            .withColumn(
                "days_since_prior_order",
                when(
                    col(
                        "days_since_prior_order"
                    ).isNull(),
                    0,
                ).otherwise(
                    col(
                        "days_since_prior_order"
                    )
                ),
            )
        )

        (
            orders.write
            .mode("overwrite")
            .parquet(
                f"{SILVER_DIR}/orders"
            )
        )

        print(
            f"Orders rows: {orders.count()}"
        )


        prior = (
        spark.read
        .schema(order_products_schema)
        .option("header", True)
        .csv(
        f"{batch_path}/order_products__prior_chunk_*.csv"
            )
            )

        prior = (
            prior
            .dropDuplicates()
            .filter(
                col("order_id").isNotNull()
            )
            .filter(
                col("product_id").isNotNull()
            )
        )

        (
            prior.write
            .mode("overwrite")
            .parquet(
                f"{SILVER_DIR}/order_products_prior"
            )
        )

        print(
            f"Prior rows: {prior.count()}"
        )

        train = (
        spark.read
        .schema(order_products_schema)
        .option("header", True)
        .csv(
            f"{batch_path}/order_products__train_chunk_*.csv"
              )
            )

        train = (
            train
            .dropDuplicates()
            .filter(
                col("order_id").isNotNull()
            )
            .filter(
                col("product_id").isNotNull()
            )
        )

        (
            train.write
            .mode("overwrite")
            .parquet(
                f"{SILVER_DIR}/order_products_train"
            )
        )

        print(
            f"Train rows: {train.count()}"
        )

        products = (
            spark.read
            .schema(products_schema)
            .option("header", True)
            .csv(
             f"{batch_path}/products.csv"
                 )
                )

        products = (
            products
            .dropDuplicates(
                ["product_id"]
            )
            .withColumn(
                "product_name",
                trim(
                    col("product_name")
                )
            )
        )

        (
            products.write
            .mode("overwrite")
            .parquet(
                f"{SILVER_DIR}/products"
            )
        )

        departments = (
             spark.read
             .schema(departments_schema)
             .option("header", True)
             .csv(
             f"{batch_path}/departments.csv"
              )
        )

        departments = (
            departments
            .dropDuplicates(
                ["department_id"]
            )
        )

        (
            departments.write
            .mode("overwrite")
            .parquet(
                f"{SILVER_DIR}/departments"
            )
        )

        aisles = (
        spark.read
        .schema(aisles_schema)
        .option("header", True)
        .csv(
        f"{batch_path}/aisles.csv"
            )
        )
        aisles = (
            aisles
            .dropDuplicates(["aisle_id"])
        )

        (
            aisles.write
            .mode("overwrite")
            .parquet(
                f"{SILVER_DIR}/aisles"
            )
        )

        spark.stop()

        return "silver_complete"

    @task
    def silver_validation():

        spark = (
            SparkSession.builder
            .appName("silver-validation")
            .getOrCreate()
        )

        tables = [
            "orders",
            "order_products_prior",
            "order_products_train",
            "products",
            "departments",
            "aisles",
        ]

        for table in tables:

            df = spark.read.parquet(
                f"{SILVER_DIR}/{table}"
            )

            cnt = df.count()

            print(
                f"{table} row count = {cnt}"
            )

            if cnt == 0:
                raise ValueError(
                    f"{table} is empty"
                )

        spark.stop()

        return "silver_valid"

    @task
    def build_gold_dimensions():

        spark = (
    SparkSession.builder
    .appName("instacart-gold")
    .config(
        "spark.driver.memory",
        "2g"
    )
    .config(
        "spark.sql.shuffle.partitions",
        "100"
    )
    .getOrCreate()
        )

        products = spark.read.parquet(
            f"{SILVER_DIR}/products"
        )

        departments = spark.read.parquet(
            f"{SILVER_DIR}/departments"
        )

        aisles = spark.read.parquet(
            f"{SILVER_DIR}/aisles"
        )
        products.cache()
        departments.cache()
        aisles.cache()
        products.count()
        departments.count()
        aisles.count()
        products.printSchema()
        departments.printSchema()
        aisles.printSchema()
        # ------------------------
        # DIM DEPARTMENT
        # ------------------------

        dept_window = Window.orderBy(
            "department_id"
        )

        dim_department = (
            departments
            .withColumn(
                "department_sk",
                row_number().over(
                    dept_window
                )
            )
            .select(
                "department_sk",
                "department_id",
                "department",
            )
        )

        (
            dim_department.write
            .mode("overwrite")
            .parquet(
                f"{GOLD_DIR}/dim_department"
            )
        )

        aisle_window = Window.orderBy(
            "aisle_id"
        )

        dim_aisle = (
            aisles
            .withColumn(
                "aisle_sk",
                row_number().over(
                    aisle_window
                )
            )
            .select(
                "aisle_sk",
                "aisle_id",
                "aisle",
            )
        )

        (
            dim_aisle.write
            .mode("overwrite")
            .parquet(
                f"{GOLD_DIR}/dim_aisle"
            )
        )

        product_window = Window.orderBy(
            "product_id"
        )

        dim_product = (
            products
            .join(
                aisles,
                "aisle_id",
                "left",
            )
            .join(
                departments,
                "department_id",
                "left",
            )
            .withColumn(
                "product_sk",
                row_number().over(
                    product_window
                )
            )
            .select(
                "product_sk",
                "product_id",
                "product_name",
                "aisle",
                "department",
            )
        )

        (
            dim_product.write
            .mode("overwrite")
            .parquet(
                f"{GOLD_DIR}/dim_product"
            )
        )

        spark.stop()

        return "dimensions_complete"

    @task
    def build_gold_facts():

        spark = (
        SparkSession.builder
        .appName("gold-facts")
        .config(
        "spark.driver.memory",
        "2g"
             )
         .config(
        "spark.sql.shuffle.partitions",
        "100"
            )
        .getOrCreate()
        )

        orders = spark.read.parquet(
            f"{SILVER_DIR}/orders"
        )

        prior = spark.read.parquet(
            f"{SILVER_DIR}/order_products_prior"
        )

        train = spark.read.parquet(
            f"{SILVER_DIR}/order_products_train"
        )

        dim_product = spark.read.parquet(
            f"{GOLD_DIR}/dim_product"
        )
        dim_product.cache()
        dim_product.count()
        
        prior = prior.repartition(200, "order_id")
        train = train.repartition(200, "order_id")
        orders = orders.repartition(200, "order_id")
        order_items = (
            prior.unionByName(train)
            .join(
                orders,
                "order_id",
                "left",
            )
            .join(
                broadcast(
                dim_product.select(
                "product_id",
                "product_sk",
        )
    ),
    "product_id",
    "left",
)
        )

        

        fact_order_items = (
    order_items
    .sample(
        fraction=0.20,
        seed=42
    )
)
        (
        fact_order_items
        .write
        .mode("overwrite")
        .partitionBy(
        "order_dow"
        )
        .parquet(
            f"{GOLD_DIR}/fact_order_items"
        )
    )
       

        fact_customer_orders = (
            orders
            .groupBy("user_id")
            .agg(
                count("order_id").alias(
                    "total_orders"
                ),
                avg(
                    "days_since_prior_order"
                ).alias(
                    "avg_days_between_orders"
                ),
                max(
                    "order_number"
                ).alias(
                    "latest_order_number"
                ),
            )
        )

        (
            fact_customer_orders
            .repartition(20)
            .write
            .mode("overwrite")
            .parquet(
            f"{GOLD_DIR}/fact_customer_orders"
             )
        )

        spark.stop()

        return "facts_complete"

    @task
    def gold_validation():

        spark = (
            SparkSession.builder
            .appName("gold-validation")
            .getOrCreate()
        )

        gold_tables = [
            "dim_product",
            "dim_department",
            "dim_aisle",
            "fact_order_items",
            "fact_customer_orders",
        ]

        for table in gold_tables:

            df = spark.read.parquet(
                f"{GOLD_DIR}/{table}"
            )

            cnt = df.count()

            print(
                f"{table}: {cnt} rows"
            )

            if cnt == 0:
                raise ValueError(
                    f"{table} is empty"
                )
        dim_product = spark.read.parquet(
        f"{GOLD_DIR}/dim_product"
        )
        dup_products = (
        dim_product
        .groupBy("product_sk")
        .count()
        .filter(col("count") > 1)
        .count()
            )

        if dup_products > 0:
            raise ValueError(
            "Duplicate product surrogate keys found"
        )
        spark.stop()

        return "warehouse_complete"

    batch = discover_latest_batch()

    silver = build_silver(batch)

    silver_check = silver_validation()

    dimensions = build_gold_dimensions()

    facts = build_gold_facts()

    validation = gold_validation()

    
    batch >> silver
    silver >> silver_check
    silver_check >> dimensions
    dimensions >> facts
    facts >> validation
    


instacart_warehouse_pipeline()