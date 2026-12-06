from pyspark import pipelines as us
from pyspark.sql import functions as F

@us.view(
    name="trips_silver_staging",
    comment="Transformed trips data ready for CDC upsert"
)
@us.expect("valid_date", "year(business_date) >= 2020")
@us.expect("valid_driver_rating", "driver_rating BETWEEN 1 AND 10")
@us.expect("valid_passenger_rating", "passenger_rating BETWEEN 1 AND 10")
def trips_silver():

    df_bronze = spark.readStream.table("transportation.bronze.trips")

    df_silver = df_bronze.select(
        df_bronze["trip_id"].alias("id"),
        df_bronze["date"].cast("date").alias("business_date"),
        df_bronze["city_id"],
        df_bronze["passenger_type"].alias("passenger_category"),
        df_bronze["distance_travelled_km"].alias("distance_travelled_kms"),
        df_bronze["fare_amount"].alias("sales_amt"),
        df_bronze["passenger_rating"],
        df_bronze["driver_rating"],
        df_bronze["ingest_datetime"].alias("bronze_ingest_datetime")
    )

    df_silver = df_silver.withColumn(
        "silver_ingest_datetime",
        F.current_timestamp()
    )

    return df_silver

us.create_streaming_table(
    name="transportation.silver.trips",
    comment="Cleaned and validated trips with CDC upsert capability",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def trips():
    return spark.readStream.table("trips_silver_staging")

us.create_auto_cdc_flow(
    target="transportation.silver.trips",
    source="trips_silver_staging",
    keys=["id"],
    sequence_by=F.col("silver_ingest_datetime"),
    stored_as_scd_type=1
)