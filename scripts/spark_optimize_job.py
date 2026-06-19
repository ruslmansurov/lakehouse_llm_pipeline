import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, broadcast, sha2, concat_ws, to_date, current_timestamp

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("SparkOptimizeJob")


def init_spark_session(app_name: str) -> SparkSession:
    """
    Инициализирует сессию Spark с enterprise-настройками памяти, AQE и Apache Iceberg.
    """
    logger.info("Инициализация отказоустойчивой Spark Сессии...")
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.lakehouse.type", "hadoop") \
        .config("spark.sql.catalog.lakehouse.warehouse", "s3a://lakehouse-bucket/warehouse/") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.memory.offHeap.enabled", "true") \
        .config("spark.memory.offHeap.size", "4g") \
        .getOrCreate()


def run_pipeline(spark: SparkSession, raw_source: str, meta_source: str):
    """
    Основной ETL-процесс: Очистка, Broadcast-join, Оптимизация памяти.
    """
    try:
        logger.info(f"Чтение сырых логов из Bronze зоны: {raw_source}")
        df_raw = spark.read.format("parquet").load(raw_source)

        logger.info(f"Чтение справочников из Silver зоны: {meta_source}")
        df_meta = spark.read.format("iceberg").load(meta_source)

        # 1. Качественная фильтрация (Data Quality)
        df_cleaned = df_raw \
            .filter(col("user_query").isNotNull() & (col("session_id") != "")) \
            .dropDuplicates(["session_id", "timestamp"])

        # 2. Оптимизация: Избегаем Shuffle Skew с помощью Broadcast
        logger.info("Выполнение оптимизированного Broadcast Join...")
        df_enriched = df_cleaned.join(
            broadcast(df_meta),
            df_cleaned.meta_id == df_meta.id,
            "inner"
        )

        # 3. Бизнес-трансформация: подготовка хэшей и дат
        df_final = df_enriched.withColumn(
            "prompt_hash",
            sha2(concat_ws("||", col("session_id"), col("user_query")), 256)
        ).withColumn("execution_date", to_date(col("timestamp")))

        # Кэшируем для переиспользования в нескольких ветках
        df_final.cache()
        logger.info(f"Объем данных кэширован в памяти. Количество строк: {df_final.count()}")

        # 4. Запись в Gold слой (Партиционирование Iceberg)
        logger.info("Запись данных в целевую Iceberg таблицу (Gold слой)...")
        df_final.write \
            .format("iceberg") \
            .mode("append") \
            .partitionedBy("execution_date") \
            .save("lakehouse.gold.mart_rag_embeddings_source")

        # 5. Очистка памяти JVM во избежание OutOfMemoryError
        df_final.unpersist()
        logger.info("Память успешно очищена (unpersist). Нагрузка снята.")

    except Exception as e:
        logger.error(f"Критическая ошибка в пайплайне: {str(e)}")
        raise e


if __name__ == "__main__":
    spark_sess = init_spark_session("LLM_Data_Pipeline_Optimization")
    run_pipeline(
        spark_sess,
        "s3a://raw-logs/bronze/app_traffic/*",
        "lakehouse.silver.api_metadata"
    )
    spark_sess.stop()