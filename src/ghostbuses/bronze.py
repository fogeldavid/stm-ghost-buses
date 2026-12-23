"""Bronze: decode new raw files into Delta tables, one streaming query per table.

Each query remembers the files it has read (its checkpoint), processes only new ones,
then stops. Bronze is append-only and outlives the raw files, which S3 deletes after
14 days. Never rebuild it from scratch.
"""

from pyspark import cloudpickle
from pyspark.sql import functions as F

from ghostbuses import decode

# Send the decoding code itself to Spark's workers, so it needs no install there.
cloudpickle.register_pickle_by_value(decode)

FILE_SCHEMA = "path STRING, modificationTime TIMESTAMP, length BIGINT, content BINARY"
SNAPSHOT = "struct<feed_epoch: bigint, entity_count: int, error: string>"
TRIP = "trip_id: string, start_date: string, route_id: string, trip_relationship: string"
FILES_PER_BATCH = 200

# table: (feed folder, decoder, type of one row)
TABLES = {
    "bronze_vehicle_positions": (
        "vehicle_positions",
        decode.decode_vehicles,
        f"struct<{TRIP}, vehicle_id: string, latitude: double, longitude: double, "
        "stop_sequence: int, vehicle_epoch: bigint>",
    ),
    "bronze_trip_updates": (
        "trip_updates",
        decode.decode_trip_updates,
        f"struct<{TRIP}, stop_count: int>",
    ),
    "bronze_stop_time_updates": (
        "trip_updates",
        decode.decode_stop_times,
        "struct<trip_id: string, start_date: string, stop_id: string, stop_sequence: int, "
        "arrival_epoch: bigint, departure_epoch: bigint, stop_relationship: string>",
    ),
}


def _read_files(spark, folder, source):
    """source is "cloudFiles" (Auto Loader) on Databricks and "binaryFile" elsewhere."""
    reader = spark.readStream.format(source).schema(FILE_SCHEMA)
    if source == "cloudFiles":
        reader = reader.option("cloudFiles.format", "binaryFile")
        reader = reader.option("cloudFiles.maxFilesPerTrigger", FILES_PER_BATCH)
    else:
        reader = reader.option("maxFilesPerTrigger", FILES_PER_BATCH)
    return (
        reader.option("pathGlobFilter", "*.pb.gz").option("recursiveFileLookup", True).load(folder)
    )


def _with_file_info(files):
    """The feed time comes from STM. The fetch time is in our own file name."""
    snapshot = F.udf(decode.decode_snapshot, SNAPSHOT)
    fetched = F.regexp_extract("path", r"(\d{8}T\d{6})Z\.pb\.gz$", 1)
    return files.select(
        F.col("path").alias("source_file"),
        F.to_timestamp(fetched, "yyyyMMdd'T'HHmmss").alias("fetched_ts"),
        snapshot("content").alias("snapshot"),
        "content",
    ).withColumn("feed_ts", F.timestamp_seconds("snapshot.feed_epoch"))


def _append(frame, table, checkpoint):
    query = (
        frame.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()


def load_snapshots(spark, raw_path, checkpoint_path, source="cloudFiles"):
    """One row per file, readable or not. Used to find outages."""
    for feed in ("vehicle_positions", "trip_updates"):
        files = _with_file_info(_read_files(spark, f"{raw_path}/{feed}", source))
        rows = files.select(
            F.lit(feed).alias("feed"),
            "source_file",
            "fetched_ts",
            "feed_ts",
            "snapshot.entity_count",
            "snapshot.error",
        )
        _append(rows, "bronze_feed_snapshots", f"{checkpoint_path}/snapshots_{feed}")


def load_table(spark, table, raw_path, checkpoint_path, source="cloudFiles"):
    feed, decoder, row_type = TABLES[table]
    rows = F.udf(decoder, f"array<{row_type}>")
    files = _with_file_info(_read_files(spark, f"{raw_path}/{feed}", source))
    exploded = files.select(
        "source_file", "fetched_ts", "feed_ts", F.explode(rows("content")).alias("row")
    ).select("source_file", "fetched_ts", "feed_ts", "row.*")
    _append(exploded, table, f"{checkpoint_path}/{table}")
