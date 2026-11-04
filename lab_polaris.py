import os
import sys

from pyspark.sql import SparkSession

MODE = sys.argv[1] if len(sys.argv) > 1 else "dev"  # dev | analyst | check | cleanup
POLARIS_PRINCIPAL = "analyst" if MODE == "analyst" else "dev"
POLARIS_CREDENTIAL = os.environ[f"POLARIS_{POLARIS_PRINCIPAL.upper()}_CREDENTIAL"]

BUCKET = os.environ["LAB_BUCKET_NAME"]
POLARIS_URI = os.environ["POLARIS_URI"]
POLARIS_CATALOG = os.environ["POLARIS_CATALOG"]
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"

spark = (
    SparkSession.builder
    .appName("lab-polaris")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION"))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
    .config("spark.sql.catalog.polaris.credential", POLARIS_CREDENTIAL)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("\n===== Mode:", MODE, "| Polaris principal:", POLARIS_PRINCIPAL, "=====")


def sql(query):
    print(f"\n>>> {' '.join(query.split())}")
    spark.sql(query).show(50, truncate=False)


def try_sql(query):
    print(f"\n>>> {' '.join(query.split())}")
    try:
        spark.sql(query).collect()
        print("RÉUSSI")
    except Exception as e:
        print("REFUSÉ :", str(e).splitlines()[0][:400])


if MODE == "dev":
    sql("SHOW NAMESPACES IN lab")
    sql("SHOW NAMESPACES IN polaris")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.silver")
    version = os.environ["ORDERS_METADATA_VERSION"].strip()
    for scheme in ("s3a", "s3"):
        path = f"{scheme}://{BUCKET}/warehouse/silver/orders/metadata/v{version}.metadata.json"
        try:
            spark.sql(f"CALL polaris.system.register_table("
                      f"table => 'silver.orders', metadata_file => '{path}')").show(truncate=False)
            print("Table enregistrée depuis", path)
            break
        except Exception as e:
            print(f"register_table ({scheme}) :", str(e).splitlines()[0][:400])
    sql("SELECT count(*) AS orders FROM polaris.silver.orders")

    sql("SHOW TABLES IN polaris.silver")
    sql("SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots")
    spark.table("lab.silver.users").writeTo("polaris.silver.users").createOrReplace()
    sql("SELECT count(*) AS users FROM polaris.silver.users")

    spark.sql("ALTER TABLE polaris.silver.users ADD COLUMN country STRING")
    sql("DESCRIBE polaris.silver.users")

elif MODE == "analyst":
    sql("SHOW TABLES IN polaris.silver")
    sql("SELECT product, count(*) FROM polaris.silver.orders GROUP BY product")
    try_sql("INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")
    try_sql("ALTER TABLE polaris.silver.users ADD COLUMN phone STRING")

elif MODE == "check":
    sql("SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots")

elif MODE == "cleanup":
    spark.sql("DROP TABLE IF EXISTS polaris.silver.users")
    spark.sql("DROP NAMESPACE IF EXISTS polaris.gold")
    sql("SHOW TABLES IN polaris.silver")

print("\n===== Fin du mode", MODE, "=====")
spark.stop()
