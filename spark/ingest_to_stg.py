import argparse
import os
from typing import List
from tables_config import TABLES_CONFIG
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def make_hash_predicates(col_name: str, num_partitions: int = 4) -> List[str]:
    return [
        f"MOD(ABS(HASHTEXT({col_name}::text)), {num_partitions}) = {i}"
        for i in range(num_partitions)
    ]

def delete_existing_batch(spark, jdbc_url, db_props, target_table, load_date):
    try:
        conn = spark._jvm.java.sql.DriverManager.getConnection(jdbc_url, db_props["user"], db_props["password"])
        stmt = conn.createStatement()
        stmt.executeUpdate(f"DELETE FROM {target_table} WHERE batch_date = '{load_date}'")
        stmt.close()
        conn.close()

    except Exception as e:
        print(f"Пропуск очистки батча (возможно, таблица еще не создана): {e}")

def main():
    parser = argparse.ArgumentParser(description="ETL: bookings -> stg")
    parser.add_argument("--table", required=True, choices=TABLES_CONFIG.keys(), help="Имя таблицы")
    parser.add_argument("--load_date", required=False, help="Дата батча YYYY-MM-DD (для incremental)")
    args = parser.parse_args()

    config = TABLES_CONFIG[args.table]
    mode = config["mode"]

    jdbc_url = "jdbc:postgresql://host.docker.internal:5432/demo"
    db_props = {
        "user": os.environ["PGUSER"],
        "password": os.environ["PGPASSWORD"],
        "driver": "org.postgresql.Driver",
    }

    spark = (
        SparkSession.builder
        .appName(f"Ingest_stg_{args.table}")
        .getOrCreate()
    )

    target_table = f"stg.{args.table}"

    if mode == "full":
        print(f"[FULL] Загрузка {args.table} -> {target_table}")
        subquery = f"({config['query']}) AS src"
        df = (
            spark.read.jdbc(url=jdbc_url, table=subquery, properties=db_props)
            .withColumn("loaded_at", F.current_timestamp())
        )
        df.write.mode("overwrite").jdbc(url=jdbc_url, table=target_table, properties=db_props)
        print(f"[OK] Загружено строк: {df.count()}")

    elif mode == "incremental":
        if not args.load_date:
            raise ValueError("Для режима incremental необходимо указать --load_date (YYYY-MM-DD)")
        print(f"[INCREMENTAL] Загрузка {args.table} за {args.load_date} -> {target_table}")
        formatted_query = config["query"].format(load_date=args.load_date)
        subquery = f"({formatted_query}) AS src"
        predicates = config.get("predicates")

        if predicates:
            df = spark.read.jdbc(
                url=jdbc_url,
                table=subquery,
                predicates=predicates,
                properties=db_props
            )
        else:
            df = spark.read.jdbc(url=jdbc_url, table=subquery, properties=db_props)

        df = (
            df.withColumn("loaded_at", F.current_timestamp())
            .withColumn("batch_date", F.lit(args.load_date).cast("date"))
        )

        print(f"[INFO] Количество партиций DataFrame: {df.rdd.getNumPartitions()}")

        row_count = df.count()
        if row_count > 0:
            delete_existing_batch(spark, jdbc_url, db_props, target_table, args.load_date)
            df.write.mode("append").jdbc(url=jdbc_url, table=target_table, properties=db_props)
            print(f"[OK] Загружено строк за {args.load_date}: {row_count}")
        else:
            print(f"[SKIP] Нет данных за {args.load_date}")


    spark.stop()

if __name__ == "__main__":
    main()

