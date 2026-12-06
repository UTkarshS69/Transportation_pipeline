from pyspark import pipelines as us
from pyspark.sql import functions as F 

SOURCE_PATH = "s3://goodscab-us1/data-store/trips/"

@us.table(
    name="transportation.bronze.trips",
    comment="Streaming ingestion of raw orders data with auto loader",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
  )

def orders_broken():
  df = (
      spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("cloudFiles.inferColumnTypes", "True")
      .option("cloudFiles.schemaEvolutionMode", "rescue")
      .option("cloudFiles.maxFilesPerTrigger", 100)
      .load(SOURCE_PATH)
  )
        
  df = df.withColumnRenamed("distance_travelled(km)","distance_travelled_km")
    
  df = (
        df.withColumn("file_name", F.col("_metadata.file_path"))
          .withColumn("ingest_datetime", F.current_timestamp())
  ) 

  return df


