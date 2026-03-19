# Databricks notebook source
# MAGIC %md
# MAGIC # Job1 Task1: Sales Transactions — Kafka → Bronze
# MAGIC Starts an embedded Kafka broker, produces sales events from event files,
# MAGIC then reads from Kafka via Structured Streaming and appends to the Bronze table.
# MAGIC
# MAGIC **Checkpoint on Volume** — persists across runs so only new events are processed.
# MAGIC **Single-partition topic** — deterministic offsets for checkpoint portability.

# COMMAND ----------

# MAGIC %pip install kafka-python-ng
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ../config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Download and start embedded Kafka broker (KRaft mode)

# COMMAND ----------

import subprocess, os, urllib.request, tarfile, glob, time, socket, uuid, base64

KAFKA_VERSION = "3.9.2"
SCALA_VERSION = "2.13"
KAFKA_DIR = f"/tmp/kafka_{SCALA_VERSION}-{KAFKA_VERSION}"
LOG_DIR = "/tmp/kraft-combined-logs"

def broker_alive():
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2)
        sock.connect(("localhost", 9092))
        sock.close()
        return True
    except (ConnectionRefusedError, socket.timeout, OSError):
        return False

if broker_alive():
    print("Kafka broker already running.")
else:
    print("Starting Kafka broker...")

    # Download if needed
    if not os.path.exists(f"{KAFKA_DIR}/bin/kafka-server-start.sh"):
        for url in [
            f"https://downloads.apache.org/kafka/{KAFKA_VERSION}/kafka_{SCALA_VERSION}-{KAFKA_VERSION}.tgz",
            f"https://archive.apache.org/dist/kafka/{KAFKA_VERSION}/kafka_{SCALA_VERSION}-{KAFKA_VERSION}.tgz",
        ]:
            try:
                print(f"Downloading from {url}...")
                urllib.request.urlretrieve(url, "/tmp/kafka.tgz")
                with tarfile.open("/tmp/kafka.tgz", "r:gz") as tar:
                    tar.extractall("/tmp")
                print("Done.")
                break
            except Exception as e:
                print(f"  Failed: {e}")
        else:
            raise RuntimeError("Could not download Kafka")
        for f in glob.glob(f"{KAFKA_DIR}/bin/*.sh"):
            os.chmod(f, 0o755)

    # Set up environment
    env = os.environ.copy()
    if not env.get("JAVA_HOME"):
        java_path = os.path.realpath(subprocess.run(["which", "java"], capture_output=True, text=True).stdout.strip())
        env["JAVA_HOME"] = os.path.dirname(os.path.dirname(java_path))
    env.pop("CLASSPATH", None)
    env["KAFKA_HEAP_OPTS"] = "-Xmx512M -Xms512M"

    subprocess.run(["pkill", "-f", "kafka.Kafka"], check=False)
    time.sleep(2)
    subprocess.run(["rm", "-rf", LOG_DIR], check=False)

    # KRaft config — single partition for deterministic offsets
    kraft_props = f"""\
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={LOG_DIR}
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
"""
    props_path = f"{KAFKA_DIR}/config/kraft/server-dsv.properties"
    os.makedirs(os.path.dirname(props_path), exist_ok=True)
    with open(props_path, "w") as f:
        f.write(kraft_props)

    cluster_id = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
    result = subprocess.run(
        [f"{KAFKA_DIR}/bin/kafka-storage.sh", "format", "-t", cluster_id, "-c", props_path],
        capture_output=True, text=True, env=env,
    )
    if result.returncode != 0:
        raise RuntimeError(f"kafka-storage format failed: {result.stderr}")

    log_file = open("/tmp/kafka-broker.log", "w")
    subprocess.Popen(
        [f"{KAFKA_DIR}/bin/kafka-server-start.sh", props_path],
        stdout=log_file, stderr=log_file, env=env,
    )

    for i in range(45):
        time.sleep(2)
        if broker_alive():
            print(f"Broker ready! ({(i+1)*2}s)")
            break
    else:
        raise RuntimeError("Broker did not start in 90s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Produce all event files to Kafka topic
# MAGIC Reads every `sales_batch_*.json` file from the kafka_events directory and produces
# MAGIC all events to the topic. Single partition ensures deterministic offset assignment,
# MAGIC so the Spark checkpoint correctly skips already-processed events on re-runs.

# COMMAND ----------

import json
from kafka import KafkaProducer, KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
try:
    admin.create_topics([NewTopic(name=KAFKA_TOPIC, num_partitions=1, replication_factor=1)])
    print(f"Topic '{KAFKA_TOPIC}' created.")
except TopicAlreadyExistsError:
    print(f"Topic '{KAFKA_TOPIC}' already exists.")

# Read all event batch files from the kafka_events directory (sorted for deterministic order)
event_files = sorted([
    f.path for f in dbutils.fs.ls(KAFKA_EVENTS_PATH)
    if f.name.endswith(".json")
])
print(f"Found {len(event_files)} event files to produce")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
)

total_produced = 0
for event_file in event_files:
    # Read file content from Volume
    content = dbutils.fs.head(event_file, 10_000_000)
    events = [json.loads(line) for line in content.strip().split("\n") if line.strip()]

    for event in events:
        producer.send(KAFKA_TOPIC, key=event.get("order_id", ""), value=event)
        total_produced += 1

    print(f"  {event_file.split('/')[-1]}: {len(events)} events")

producer.flush()
producer.close()
print(f"\nTotal produced: {total_produced} events to topic '{KAFKA_TOPIC}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Read from Kafka → Bronze (Structured Streaming)
# MAGIC Checkpoint on Volume ensures only new events (beyond the last offset) are written.

# COMMAND ----------

from pyspark.sql.functions import col, from_json, current_timestamp, concat_ws, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

schema = StructType([
    StructField("order_id", StringType()),
    StructField("product_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("order_date", StringType()),
])

stream_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

bronze_df = (
    stream_df
    .select(
        from_json(col("value").cast("string"), schema).alias("data"),
        col("partition"),
        col("offset"),
    )
    .select(
        col("data.order_id"),
        col("data.product_id"),
        col("data.customer_id"),
        col("data.quantity"),
        col("data.unit_price"),
        col("data.order_date"),
        current_timestamp().alias("_ingested_at"),
        concat_ws(":", lit("kafka"), lit(KAFKA_TOPIC), col("partition").cast("string"), col("offset").cast("string")).alias("_source_file"),
    )
)

writer = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_SALES_BRONZE)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
)
if BRONZE_SALES_LOCATION:
    writer = writer.option("path", BRONZE_SALES_LOCATION)
query = writer.toTable(BRONZE_SALES)

query.awaitTermination()

# COMMAND ----------

count = spark.table(BRONZE_SALES).count()
print(f"Bronze sales table '{BRONZE_SALES}' now has {count} rows.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup: stop broker

# COMMAND ----------

import subprocess
subprocess.run(["pkill", "-f", "kafka.Kafka"], check=False)
print("Kafka broker stopped.")
