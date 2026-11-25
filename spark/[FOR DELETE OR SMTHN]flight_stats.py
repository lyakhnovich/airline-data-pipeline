import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, count, avg, round, floor

jdbc_url = "jdbc:postgresql://host.docker.internal:5432/demo"
db_properties = {
    "user": os.environ["PGUSER"],
    "password": os.environ["PGPASSWORD"],
    "driver": "org.postgresql.Driver",
}

spark = (
    SparkSession.builder
    .appName("AirlineFlightStats")
    .config("spark.sql.session.timeZone", "Europe/Moscow")
    .getOrCreate()
)

try:
    flights = (
        spark.read.jdbc(
            url=jdbc_url,
            table="bookings.flights",
            properties=db_properties,
        )
    )

    source_count = flights.count()
    null_ids = flights.filter(col("flight_id").isNull()).count()

    print(f"source flights: {source_count}")
    print(f"flights with NULL ids: {null_ids}")

    if null_ids > 0:
        raise ValueError("DATA QUALITY CHECK FAILED: flights_id contains NULL")

    stats = (
        flights
        .withColumn("flight_date", to_date(col("scheduled_departure")))
        .groupBy("flight_date", "status")
        .agg(
            count("*").alias("flight_count"),
            round(
                avg(
                    (
                        col("actual_departure").cast("long") - col("scheduled_departure").cast("long")
                    ) / 60
                )
                , 2
            )
            .alias("avg_departure_delay_minutes")
        )
        .orderBy("flight_date", "status")
    )

    stats_count = stats.agg(
        count("*").alias("groups_count"),
    ).first()["groups_count"]

    aggregated_flights = (
        stats
        .agg({"flight_count": "sum"})
        .first()[0]
    )

    print(f"Aggregate groups: {stats_count}")
    print(f"Flights in aggregates: {aggregated_flights}")

    if aggregated_flights != source_count:
        raise ValueError(
            "Data quality check failed: source and aggregate counts differ"
        )

    if stats.filter(col("flight_count") < 0).count() > 0:
        raise ValueError("Data quality check failed: negative flight_count")

    print("ALL DATA QUALITY CHECKS PASSED!!!")

    # print("Spark timezone:", spark.conf.get("spark.sql.session.timeZone"))

    stats.show(30, truncate=False)

finally:
    spark.stop()