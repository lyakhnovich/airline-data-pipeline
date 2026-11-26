import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def main():
    spark = (
        SparkSession.builder
        .appName("PySpark_Analytics_Practice")
        # Включаем подробный вывод планов для обучения
        .config("spark.sql.adaptive.enabled",
                "false")  # отключаем AQE временно, чтобы четко видеть BroadcastHashJoin в плане
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    jdbc_url = "jdbc:postgresql://host.docker.internal:5432/demo"
    db_props = {
        "user": os.environ["PGUSER"],
        "password": os.environ["PGPASSWORD"],
        "driver": "org.postgresql.Driver",
    }

    # Читаем готовые таблицы из вашего слоя DDS
    raw_flights = spark.read.jdbc(url=jdbc_url, table="dds.fct_flights", properties=db_props)
    raw_segments = spark.read.jdbc(url=jdbc_url, table="dds.fct_ticket_segments", properties=db_props)
    raw_routes = spark.read.jdbc(url=jdbc_url, table="dds.dim_routes", properties=db_props)

    base_path = "/opt/spark-apps/parquet_data"

    # =========================================================================
    # TODO 1: Сохраните raw_flights, raw_segments и raw_routes в формат Parquet
    # в папки f"{base_path}/fct_flights", f"{base_path}/fct_ticket_segments" и f"{base_path}/dim_routes"
    # с режимом перезаписи ("overwrite"), а затем прочитайте их обратно в переменные:
    # df_flights, df_segments, df_routes
    # =========================================================================
    # Подсказка: df.write.mode("overwrite").parquet(...) и spark.read.parquet(...)

    raw_flights.write.mode("overwrite").parquet(f"{base_path}/fct_flights")
    df_flights = spark.read.parquet(f"{base_path}/fct_flights")

    raw_segments.write.mode("overwrite").parquet(f"{base_path}/fct_ticket_segments")
    df_segments = spark.read.parquet(f"{base_path}/fct_ticket_segments")

    raw_routes.write.mode("overwrite").parquet(f"{base_path}/dim_routes")
    df_routes = spark.read.parquet(f"{base_path}/dim_routes")

    # =========================================================================
    # TODO 2: Агрегация сегментов до уровня рейса (flight_id)
    # Посчитайте для каждого flight_id:
    # - total_passengers (количество строк)
    # - boarded_passengers (сумма колонки is_boarded)
    # - total_revenue (сумма колонки price)
    # =========================================================================
    # Подсказка: df_segments.groupBy("flight_id").agg(F.count("*").alias(...), ...)

    df_seg_agg = (df_segments
                  .groupBy("flight_id")
                  .agg(F.count("*").alias("total_passengers"), F.sum("is_boarded").alias("boarded_passengers"), F.sum("price").alias("total_revenue")))

    # =========================================================================
    # TODO 3: Соединение таблиц (Broadcast Join) и расчет метрик по маршрутам
    # 1. Сделайте left join df_flights с df_seg_agg по "flight_id"
    # 2. Сделайте inner join со справочником df_routes по "route_sk",
    #    обернув df_routes в F.broadcast(df_routes)
    # 3. Сгруппируйте по ("route_no", "departure_airport", "arrival_airport") и посчитайте:
    #    - flights_cnt (количество flight_id)
    #    - delayed_cnt (сумма is_delayed)
    #    - revenue (сумма total_revenue, заменив NULL на 0 через F.coalesce(..., F.lit(0)))
    # =========================================================================

    df_route_stats = (((df_flights
                      .join(df_seg_agg, on="flight_id", how="left")
                      .join(F.broadcast(df_routes), on="route_sk", how="inner"))
                      .groupBy("route_no", "departure_airport", "arrival_airport"))
                      .agg(F.count("flight_id").alias("flights_cnt"), F.sum("is_delayed").alias("delayed_cnt"), F.coalesce(F.sum("total_revenue"), F.lit(0)).alias("revenue")))

    # =========================================================================
    # TODO 4: Оконная функция (Топ-3 маршрута по выручке для каждого аэропорта вылета)
    # 1. Создайте окно: Window.partitionBy("departure_airport").orderBy(F.desc("revenue"))
    # 2. Добавьте колонку "rank" с помощью F.dense_rank().over(window_spec)
    # 3. Отфильтруйте строки, где rank <= 3
    # =========================================================================

    window_spec = Window.partitionBy("departure_airport").orderBy(F.desc("revenue"))
    df_top_routes = df_route_stats.withColumn("rank", F.dense_rank().over(window_spec)).filter(F.col("rank") <= 3)

    # Выводим результат в консоль
    print("=== ТОП-3 МАРШРУТА ПО АЭРОПОРТАМ ВЫЛЕТА ===")
    df_top_routes.orderBy("departure_airport", "rank").show(30, truncate=False)

    # Выводим физический план выполнения!
    print("=== ФИЗИЧЕСКИЙ ПЛАН ВЫПОЛНЕНИЯ (EXPLAIN) ===")
    df_top_routes.explain(mode="formatted")

    spark.stop()


if __name__ == "__main__":
    main()
