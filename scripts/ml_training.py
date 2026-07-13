from pyspark.sql import SparkSession, Row
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from datetime import datetime
import logging
import os  # <-- Ajout pour gérer le chemin du fichier texte

def main():
    # Configuration du logging
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("ML_Training")

    try:
        # Démarrer Spark avec support Hive
        spark = SparkSession.builder \
            .appName("FraudDetectionTraining") \
            .enableHiveSupport() \
            .getOrCreate()

        logger.info("✅ Spark session démarrée")

        # Créer la table de métriques si elle n'existe pas
        spark.sql("""
        CREATE TABLE IF NOT EXISTS silver_db.metrics_modeles (
            model_name STRING,
            auc DOUBLE,
            run_date STRING,
            situation_date STRING
        )
        USING PARQUET
        """)

        # Lire les données prétraitées générées par preprocessor.py
        df = spark.sql("SELECT * FROM ml_db.training_data")
        logger.info(f"✅ Données prétraitées chargées : {df.count()} lignes")

        # Split train/test
        train, test = df.randomSplit([0.8, 0.2], seed=42)

        # Modèles à entraîner
        models = {
            "LogisticRegression": LogisticRegression(labelCol="is_fraud", featuresCol="features"),
            "RandomForest": RandomForestClassifier(labelCol="is_fraud", featuresCol="features", maxBins=128),
            "GBT": GBTClassifier(labelCol="is_fraud", featuresCol="features", maxBins=128)
        }

        evaluator = BinaryClassificationEvaluator(labelCol="is_fraud", metricName="areaUnderROC")

        best_model = None
        best_model_name = None
        best_auc = 0.0
        metrics_rows = []

        for name, model in models.items():
            logger.info(f"🚀 Entraînement du modèle : {name}")
            trained_model = model.fit(train)
            predictions = trained_model.transform(test)
            auc = evaluator.evaluate(predictions)
            logger.info(f"🎯 AUC du modèle {name} : {auc:.4f}")

            metrics_rows.append(Row(
                model_name=name,
                auc=auc,
                run_date=datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                situation_date=datetime.now().strftime('%Y-%m-%d')
            ))

            if auc > best_auc:
                best_auc = auc
                best_model = trained_model
                best_model_name = name

        logger.info(f"🏆 Meilleur modèle : {best_model_name} avec AUC {best_auc:.4f}")

        # Sauvegarde du meilleur modèle
        model_path = f"file:///C:/Users/SOUISSI/bigdata/models/{best_model_name}_fraud_model"
        best_model.write().overwrite().save(model_path)
        logger.info(f"✅ Modèle sauvegardé dans : {model_path}")

        # ✅ Sauvegarde du nom du modèle dans un fichier txt
        from py4j.java_gateway import java_import
        sc = spark.sparkContext
        java_import(sc._jvm, "org.apache.hadoop.fs.Path")
        fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(sc._jsc.hadoopConfiguration())
        path = sc._jvm.Path("file:///C:/Users/SOUISSI/bigdata/models/best_model_name_fraud_model.txt")
        stream = fs.create(path, True)
        stream.write(bytes(f"{best_model_name}_fraud_model", "utf-8"))
        stream.close()
        logger.info("📝 Nom du modèle sauvegardé dans : /user/kevin/models/best_model_name_fraud_model.txt (HDFS)")

        # Sauvegarde des métriques
        metrics_df = spark.createDataFrame(metrics_rows)
        metrics_df.write.mode("append").saveAsTable("silver_db.metrics_modeles")
        logger.info("📊 Métriques modèles enregistrées dans Hive")

    except Exception as e:
        logger.error(f"❌ Erreur lors de l'exécution : {e}", exc_info=True)
    finally:
        spark.stop()
        logger.info("🛑 Spark session arrêtée")

if __name__ == "__main__":
    main()
