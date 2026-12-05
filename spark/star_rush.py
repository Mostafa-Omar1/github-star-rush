"""Project 9: GitHub Star Rush and Bot Share.

Reads the `github-stars` Kafka topic (one JSON record per message, published by NiFi)
and prints two windowed aggregations to the console:
  1. Star rush: WatchEvents (stars) per repository in a sliding window.
  2. Bot share: percentage of all events that come from `[bot]` accounts.

Only aggregates are printed; actor logins never reach Kafka.
"""
import os
import threading

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "github-stars")
CHECKPOINTS = os.getenv("CHECKPOINT_DIR", "checkpoints")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")
WINDOW = os.getenv("WINDOW", "10 minutes")
SLIDE = os.getenv("SLIDE", "2 minutes")
# GitHub's public events feed is delayed by several minutes, so allow late data.
WATERMARK = os.getenv("WATERMARK", "15 minutes")

# The two queries run concurrently; this keeps each title above its own table.
CONSOLE = threading.Lock()

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("repo", StringType()),
    StructField("is_star", StringType()),
    StructField("is_bot", StringType()),
    StructField("created_at", StringType()),
])


def read_events(spark):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", STARTING_OFFSETS)
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
            .select("e.*")
            .withColumn("event_time", F.to_timestamp("created_at"))
            .where(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
            .withColumn("is_star", F.col("is_star") == "true")
            .withColumn("is_bot", F.col("is_bot") == "true")
            .withWatermark("event_time", WATERMARK))


def star_rush(events):
    return (events.where("is_star")
            .groupBy(F.window("event_time", WINDOW, SLIDE), "repo")
            .agg(F.count("*").alias("stars"),
                 F.sum(F.col("is_bot").cast("int")).alias("bot_stars")))


def bot_share(events):
    return (events.groupBy(F.window("event_time", WINDOW, SLIDE))
            .agg(F.count("*").alias("all_events"),
                 F.sum(F.col("is_bot").cast("int")).alias("bot_events"),
                 F.sum(F.col("is_star").cast("int")).alias("stars"))
            .withColumn("bot_share_pct",
                        F.round(100 * F.col("bot_events") / F.col("all_events"), 2)))


def flat(df):
    return df.select(F.col("window.start").alias("window_start"),
                     F.col("window.end").alias("window_end"),
                     *[c for c in df.columns if c != "window"])


def print_star_rush(batch, batch_id):
    top = (flat(batch)
           .orderBy(F.desc("window_start"), F.desc("stars"), "repo")
           .limit(10))
    with CONSOLE:
        print(f"\n===== STAR RUSH: top 10 repositories (batch {batch_id}) =====")
        top.show(truncate=False)


def print_bot_share(batch, batch_id):
    with CONSOLE:
        print(f"\n===== BOT SHARE per window (batch {batch_id}) =====")
        flat(batch).orderBy(F.desc("window_start")).show(10, truncate=False)


def start(df, name, printer):
    # `complete` mode lets us sort the whole result for a top-10 table.
    return (df.writeStream.queryName(name)
            .outputMode("complete")
            .foreachBatch(printer)
            .option("checkpointLocation", os.path.join(CHECKPOINTS, name))
            .trigger(processingTime="30 seconds")
            .start())


def main():
    spark = (SparkSession.builder.appName("GitHubStarRush")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    events = read_events(spark)
    start(star_rush(events), "star_rush", print_star_rush)
    start(bot_share(events), "bot_share", print_bot_share)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
