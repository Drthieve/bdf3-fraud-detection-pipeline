from pyspark.sql import SparkSession
from datetime import date
from pathlib import Path
from pyspark.sql.functions import col
import logging

# Logger
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("SilverTransform")

class SilverTransformer:
    def __init__(self, spark, bronze_dir, today):
        self.spark = spark
        self.bronze_dir = bronze_dir
        self.today = today

    def load_data(self):
        logger.info("📥 Loading Bronze data...")
        cards = self.spark.read.parquet(f"{self.bronze_dir}/cards/situation_date={self.today}")
        users = self.spark.read.parquet(f"{self.bronze_dir}/users/situation_date={self.today}")
        mcc = self.spark.read.parquet(f"{self.bronze_dir}/mcc/situation_date={self.today}")
        fraud = self.spark.read.parquet(f"{self.bronze_dir}/fraud_labels/situation_date={self.today}")
        transactions = self.spark.read.parquet(f"{self.bronze_dir}/transactions/situation_date={self.today}")
        return cards, users, mcc, fraud, transactions

    def transform(self, cards, users, mcc, fraud, transactions):
        cards = cards.withColumnRenamed("client_id", "cards_client_id").withColumnRenamed("id", "card_id_card")
        df = transactions.alias("t") \
            .join(fraud.alias("f"), on="id", how="left") \
            .join(cards.alias("c"), col("t.card_id") == col("c.card_id_card"), how="left") \
            .join(users.alias("u"), col("t.client_id") == col("u.client_id"), how="left") \
            .join(mcc.alias("m"), col("t.mcc") == col("m.mcc"), how="left")

        logger.info("🧼 Selecting final columns...")
        return df.select(
            col("t.id"), col("t.date"), col("t.client_id"), col("t.card_id"), col("t.amount"),
            col("t.use_chip"), col("t.merchant_id"), col("t.merchant_city"), col("t.merchant_state"),
            col("t.mcc"), col("t.situation_date"), col("f.is_fraud"), col("c.card_brand"),
            col("c.card_type"), col("c.expires"), col("c.has_chip"), col("c.num_cards_issued"),
            col("c.credit_limit"), col("c.acct_open_date"), col("c.year_pin_last_changed"),
            col("c.card_on_dark_web"), col("u.age"), col("u.gender"),
            col("u.per_capita_income"), col("u.yearly_income"), col("u.total_debt"),
            col("m.description")
        )

    def save_to_hive(self, df):
        logger.info("📦 Saving to Hive table...")
        self.spark.sql("CREATE DATABASE IF NOT EXISTS silver_db")
        self.spark.sql("DROP TABLE IF EXISTS silver_db.transactions_enriched")
        df.limit(0).write.saveAsTable("silver_db.transactions_enriched")
        df.write.mode("append").insertInto("silver_db.transactions_enriched")
        logger.info("🎉 Données Silver insérées dans Hive : silver_db.transactions_enriched")


if __name__ == "__main__":
    logger.info("🚀 Starting Silver Layer Transformation")
    spark = SparkSession.builder \
        .appName("SilverLayerETL") \
        .master("local[*]") \
        .config("spark.sql.warehouse.dir", "file:///C:/Users/SOUISSI/bigdata/work/spark-warehouse") \
        .enableHiveSupport() \
        .getOrCreate()

    ROOT_DIR = Path(__file__).resolve().parent.parent
    bronze_dir = "file:///" + str(ROOT_DIR / "bronze").replace("\\", "/")  # URI Windows : file:///C:/...
    today = date.today()

    transformer = SilverTransformer(spark, bronze_dir, today)
    cards, users, mcc, fraud, transactions = transformer.load_data()
    df_clean = transformer.transform(cards, users, mcc, fraud, transactions)
    transformer.save_to_hive(df_clean)

    spark.stop()
