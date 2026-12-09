import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    spark = (
        SparkSession.builder
        .appName("PySpark_Optimization_AQE_and_Salting")
        # Включаем Adaptive Query Execution (стандарт для Spark 3.x)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_segments = spark.read.parquet("/opt/spark-apps/parquet_data/fct_ticket_segments")
    """
    print("\n=== 1. ПРОВЕРКА РАБОТЫ AQE (Coalescing) ===")
    df_agg_aqe = df_segments.groupBy("flight_id").agg(F.sum("price").alias("revenue"))
    df_agg_aqe.explain(mode="formatted")
    print(df_agg_aqe.count())
    # df_agg_aqe.foreach(lambda x: None)
    # print(df_agg_aqe._jdf.queryExecution().executedPlan().toString())

    """
    print("\n=== 2. МОДЕЛИРОВАНИЕ DATA SKEW И SALTING ===")

    # Искусственно создаем перекос: для 80% строк делаем ключ 'SKEWED_ECONOMY'
    df_skewed = df_segments.withColumn(
        "skewed_class",
        F.when(F.rand(seed=42) < 0.8, F.lit("SKEWED_ECONOMY"))
        .otherwise(F.col("fare_conditions"))
    )

    # Шаг 1: Добавляем "соль" (случайное число от 0 до 9) к перекошенному ключу
    SALT_BUCKETS = 10
    df_salted = df_skewed.withColumn(
        "salted_key",
        F.concat(
            F.col("skewed_class"),
            F.lit("_"),
            (F.floor(F.rand(seed=42) * SALT_BUCKETS)).cast("string")
        )
    )

    # Шаг 2: Первая (распределенная) агрегация по ключу с солью
    # Теперь вместо 1 огромной партиции для 'SKEWED_ECONOMY' данные раскиданы по 10 воркерам
    df_partial = (
        df_salted
        .groupBy("salted_key", "skewed_class")
        .agg(
            F.count("*").alias("part_cnt"),
            F.sum("price").alias("part_revenue")
        )
    )

    # Шаг 3: Вторая (финальная) агрегация — убираем соль и схлопываем 10 бакетов в итоговый ответ
    df_final = (
        df_partial
        .groupBy("skewed_class")
        .agg(
            F.sum("part_cnt").alias("total_tickets"),
            F.sum("part_revenue").alias("total_revenue")
        )
    )

    df_final.show(truncate=False)

    print("Spark UI доступен по адресу http://localhost:4040 (ждет 5 минут)...")
    time.sleep(3000)
    spark.stop()

if __name__ == "__main__":
    main()