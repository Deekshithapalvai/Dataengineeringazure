
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DateType,
    TimestampType
)

SCHEMAS = {

    "DimArtist": StructType([
        StructField("artist_id", IntegerType(), True),
        StructField("artist_name", StringType(), True),
        StructField("genre", StringType(), True),
        StructField("country", StringType(), True),
        StructField("updated_at", TimestampType(), True)
    ]),

    "DimDate": StructType([
        StructField("date_key", IntegerType(), True),
        StructField("date", DateType(), True),
        StructField("day", IntegerType(), True),
        StructField("month", IntegerType(), True),
        StructField("year", IntegerType(), True),
        StructField("weekday", StringType(), True)
    ]),

    "DimTrack": StructType([
        StructField("track_id", IntegerType(), True),
        StructField("track_name", StringType(), True),
        StructField("artist_id", IntegerType(), True),
        StructField("album_name", StringType(), True),
        StructField("duration_sec", IntegerType(), True),
        StructField("release_date", DateType(), True),
        StructField("updated_at", TimestampType(), True)
    ]),

    "DimUser": StructType([
        StructField("user_id", IntegerType(), True),
        StructField("user_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("subscription_type", StringType(), True),
        StructField("start_date", DateType(), True),
        StructField("end_date", StringType(), True),
        StructField("updated_at", TimestampType(), True)
    ]),

    "FactStream": StructType([
        StructField("stream_id", IntegerType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("track_id", IntegerType(), True),
        StructField("date_key", IntegerType(), True),
        StructField("listen_duration", IntegerType(), True),
        StructField("device_type", StringType(), True),
        StructField("stream_timestamp", TimestampType(), True)
    ])
}
