from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as _sum, avg, when
import logging

# Logger setup
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("DatamartBuilder")

def main():
    spark = SparkSession.builder \
        .appName("Datamart Builder") \
        .config("spark.jars", "file:///C:/Users/SOUISSI/bigdata/postgresql-42.7.5.jar") \
        .enableHiveSupport() \
        .getOrCreate()

    logger.info("✅ SparkSession initialisée")

    # Charger les données enrichies Hive
    df = spark.sql("SELECT * FROM silver_db.transactions_enriched")
    logger.info(f"✅ Données chargées : {df.count()} lignes")

    # Agrégations KPIs client
    client_metrics = df.groupBy("client_id").agg(
        count("*").alias("total_transactions"),
        _sum("amount").alias("total_amount"),
        _sum(when(col("is_fraud") == 1, 1).otherwise(0)).alias("total_frauds"),
        avg("amount").alias("avg_transaction_amount"),
        avg("age").alias("avg_client_age")
    )

    # Segmentation simple
    client_metrics = client_metrics.withColumn(
        "segment_revenu",
        when(col("total_amount") < 1000, "Low") \
        .when(col("total_amount") < 10000, "Medium") \
        .otherwise("High")
    ).withColumn(
        "segment_fraude",
        when(col("total_frauds") == 0, "No Risk") \
        .when(col("total_frauds") < 3, "Moderate Risk") \
        .otherwise("High Risk")
    )

    # Créer base Hive datamart
    spark.sql("CREATE DATABASE IF NOT EXISTS datamart_db")

    # Enregistrer dans Hive
    client_metrics.write.mode("overwrite").saveAsTable("datamart_db.client_metrics")
    logger.info("✅ Datamart enregistré dans Hive sous datamart_db.client_metrics")

    # --- Export PostgreSQL ---

    # Paramètres PostgreSQL
    pg_url = "jdbc:postgresql://localhost:5432/projet"
    pg_properties = {
        "user": "postgres",
        "password": "postgres",
        "driver": "org.postgresql.Driver"
    }


    # Nom table PostgreSQL
    pg_table = "client_metrics"

    try:
        client_metrics.write.jdbc(url=pg_url, table=pg_table, mode="overwrite", properties=pg_properties)
        logger.info(f"✅ Datamart exporté vers PostgreSQL table {pg_table}")
    except Exception as e:
        logger.error(f"❌ Erreur export PostgreSQL : {e}")

    spark.stop()

if __name__ == "__main__":
    main()
