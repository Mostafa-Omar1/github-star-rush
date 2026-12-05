#!/bin/sh
# Runs the Spark job with the project's virtualenv and Java 21.
cd "$(dirname "$0")" || exit 1
. .venv/bin/activate
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@21}"
exec spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 spark/star_rush.py
