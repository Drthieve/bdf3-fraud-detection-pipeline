# preprocessor.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.ml.feature import StringIndexer, VectorAssembler, StandardScaler
from pyspark.ml import Pipeline
import logging

# Logger setup
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("Preprocessor")

def main():
    spark = SparkSession.builder \
        .appName("ML Preprocessing") \
        .enableHiveSupport() \
        .getOrCreate()

    logger.info("✅ SparkSession initialisée")
    # Créer le schéma Hive ml_db s’il n'existe pas
    spark.sql("CREATE DATABASE IF NOT EXISTS ml_db")

    # 🔹 Charger les données Silver
    df = spark.sql("SELECT * FROM silver_db.transactions_enriched")
    logger.info(f"✅ Données Silver chargées : {df.count()} lignes")

    # 🔸 Gérer les valeurs nulles
    df = df.fillna({
        "age": 0,
        "gender": "unknown",
        "amount": 0
    })

    # 🔸 Supprimer les outliers simples (exemple : montant > 100000)
    df = df.filter((col("amount") >= 0) & (col("amount") < 100000))

    # 🔸 Encodage de la variable catégorielle 'gender'
    gender_indexer = StringIndexer(inputCol="gender", outputCol="gender_indexed")

    # 🔸 VectorAssembler pour features
    assembler = VectorAssembler(
        inputCols=["age", "amount", "gender_indexed"],
        outputCol="features_raw"
    )

    # 🔸 Standardisation des features
    scaler = StandardScaler(
        inputCol="features_raw",
        outputCol="features",
        withStd=True,
        withMean=True
    )

    # 🔸 Pipeline complet
    pipeline = Pipeline(stages=[gender_indexer, assembler, scaler])
    model = pipeline.fit(df)
    df_prepared = model.transform(df)

    # Cast de la colonne is_fraud en integer
    df_prepared = df_prepared.withColumn("is_fraud", col("is_fraud").cast("integer"))\
                         .filter(col("is_fraud").isNotNull())

    # 🔸 Sauvegarder les données transformées dans Hive
    df_prepared.select("features", "is_fraud") \
        .write.mode("overwrite") \
        .saveAsTable("ml_db.training_data")

    logger.info("✅ Données prétraitées sauvegardées dans : ml_db.training_data")

    # 🔸 Sauvegarder le pipeline pour réutilisation dans ml_training.py
    model.write().overwrite().save("models/preprocessing_pipeline")

    logger.info("✅ Pipeline de preprocessing sauvegardé dans : models/preprocessing_pipeline")

    spark.stop()

if __name__ == "__main__":
    main()
