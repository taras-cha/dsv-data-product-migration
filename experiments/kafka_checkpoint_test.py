# Databricks notebook source
# MAGIC %md
# MAGIC # Checkpoint Portability Test
# MAGIC **Hypothesis:** Can we reuse a streaming checkpoint (same source, different sink) so the second stream starts where the first left off?
# MAGIC
# MAGIC **Test plan:**
# MAGIC 1. Produce 10 events → Stream A consumes all 10
# MAGIC 2. Produce 5 more → Stream A picks up only the 5 new ones
# MAGIC 3. Copy Stream A's checkpoint to Stream B
# MAGIC 4. Produce 3 more → Stream B uses copied checkpoint
# MAGIC 5. If portable: Stream B writes only the 3 newest events

# COMMAND ----------

# MAGIC %pip install kafka-python-ng
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup: Ensure broker is running

# COMMAND ----------

import subprocess, os, urllib.request, tarfile, glob, time, socket, uuid, base64

KAFKA_VERSION = "3.9.2"
SCALA_VERSION = "2.13"
KAFKA_DIR = f"/tmp/kafka_{SCALA_VERSION}-{KAFKA_VERSION}"
LOG_DIR = "/tmp/kraft-combined-logs"

def broker_alive():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2)
        s.connect(("localhost", 9092))
        s.close()
        return True
    except:
        return False

if broker_alive():
    print("Broker already running.")
else:
    print("Starting broker...")
    if not os.path.exists(f"{KAFKA_DIR}/bin/kafka-server-start.sh"):
        for url in [
            f"https://downloads.apache.org/kafka/{KAFKA_VERSION}/kafka_{SCALA_VERSION}-{KAFKA_VERSION}.tgz",
            f"https://archive.apache.org/dist/kafka/{KAFKA_VERSION}/kafka_{SCALA_VERSION}-{KAFKA_VERSION}.tgz",
        ]:
            try:
                urllib.request.urlretrieve(url, "/tmp/kafka.tgz")
                with tarfile.open("/tmp/kafka.tgz", "r:gz") as tar:
                    tar.extractall("/tmp")
                break
            except:
                pass
        for f in glob.glob(f"{KAFKA_DIR}/bin/*.sh"):
            os.chmod(f, 0o755)

    env = os.environ.copy()
    if not env.get("JAVA_HOME"):
        jp = os.path.realpath(subprocess.run(["which", "java"], capture_output=True, text=True).stdout.strip())
        env["JAVA_HOME"] = os.path.dirname(os.path.dirname(jp))
    env.pop("CLASSPATH", None)
    env["KAFKA_HEAP_OPTS"] = "-Xmx512M -Xms512M"

    subprocess.run(["rm", "-rf", LOG_DIR], check=False)
    props = f"""\
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={LOG_DIR}
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
"""
    pp = f"{KAFKA_DIR}/config/kraft/server-test.properties"
    os.makedirs(os.path.dirname(pp), exist_ok=True)
    with open(pp, "w") as f:
        f.write(props)
    cid = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
    subprocess.run([f"{KAFKA_DIR}/bin/kafka-storage.sh", "format", "-t", cid, "-c", pp], capture_output=True, env=env, check=True)
    subprocess.Popen([f"{KAFKA_DIR}/bin/kafka-server-start.sh", pp], stdout=open("/tmp/kafka-broker.log","w"), stderr=subprocess.STDOUT, env=env)
    for i in range(45):
        time.sleep(2)
        if broker_alive():
            print(f"Broker ready ({(i+1)*2}s)")
            break
    else:
        raise RuntimeError("Broker did not start")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper functions

# COMMAND ----------

import json
from kafka import KafkaProducer, KafkaAdminClient, KafkaConsumer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

TOPIC = "checkpoint-test"
KAFKA_BROKER = "localhost:9092"

admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
try:
    admin.create_topics([NewTopic(name=TOPIC, num_partitions=1, replication_factor=1)])
    print(f"Topic '{TOPIC}' created (1 partition for deterministic ordering).")
except TopicAlreadyExistsError:
    # Delete and recreate for a clean test
    admin.delete_topics([TOPIC])
    import time; time.sleep(3)
    admin.create_topics([NewTopic(name=TOPIC, num_partitions=1, replication_factor=1)])
    print(f"Topic '{TOPIC}' recreated for clean test.")

def produce_events(events):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None
    )
    for e in events:
        producer.send(TOPIC, key=e.get("user_id", "unknown"), value=e)
    producer.flush()
    producer.close()
    print(f"Produced {len(events)} events.")

def count_kafka_messages():
    c = KafkaConsumer(TOPIC, bootstrap_servers=KAFKA_BROKER, auto_offset_reset="earliest", consumer_timeout_ms=5000)
    msgs = list(c)
    c.close()
    return len(msgs)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spark streaming helpers
# MAGIC Using `dbfs:/tmp/` paths for checkpoints so Spark and dbutils can both access them.

# COMMAND ----------

from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("batch", IntegerType()),
    StructField("seq", IntegerType()),
    StructField("timestamp", StringType()),
])

def run_streaming_write(table_name, checkpoint_path, fresh_checkpoint=True):
    if fresh_checkpoint:
        dbutils.fs.rm(checkpoint_path, recurse=True)

    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = (
        df.select(
            col("key").cast("string").alias("kafka_key"),
            from_json(col("value").cast("string"), schema).alias("data"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .select("kafka_key", "data.*", "partition", "offset", "kafka_timestamp")
    )

    q = (
        parsed.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(table_name)
    )
    q.awaitTermination()
    count = spark.table(table_name).count()
    return count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Produce 10 events (batch 1)

# COMMAND ----------

batch1 = [{"event_type": "page_view", "user_id": f"user_{i:03d}", "batch": 1, "seq": i, "timestamp": f"2026-03-05T10:00:{i:02d}Z"} for i in range(10)]
produce_events(batch1)
print(f"Total messages in topic: {count_kafka_messages()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Stream A consumes all 10 events

# COMMAND ----------

TABLE_A = "taras_cko.kafka_demo.events_a"
CHECKPOINT_A = "dbfs:/tmp/kafka_checkpoint_test/events_a"

spark.sql(f"DROP TABLE IF EXISTS {TABLE_A}")

count_a = run_streaming_write(TABLE_A, CHECKPOINT_A, fresh_checkpoint=True)
print(f"Stream A: {count_a} rows (expected: 10)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Produce 5 more events (batch 2)

# COMMAND ----------

batch2 = [{"event_type": "click", "user_id": f"user_{i:03d}", "batch": 2, "seq": i, "timestamp": f"2026-03-05T11:00:{i:02d}Z"} for i in range(5)]
produce_events(batch2)
print(f"Total messages in topic: {count_kafka_messages()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Stream A picks up only the 5 new events

# COMMAND ----------

count_a2 = run_streaming_write(TABLE_A, CHECKPOINT_A, fresh_checkpoint=False)
print(f"Stream A after batch 2: {count_a2} total rows (expected: 15)")
print(f"  Batch 1: {spark.sql(f'SELECT count(*) FROM {TABLE_A} WHERE batch = 1').collect()[0][0]}")
print(f"  Batch 2: {spark.sql(f'SELECT count(*) FROM {TABLE_A} WHERE batch = 2').collect()[0][0]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Copy Stream A's checkpoint to Stream B

# COMMAND ----------

CHECKPOINT_B = "dbfs:/tmp/kafka_checkpoint_test/events_b"

dbutils.fs.rm(CHECKPOINT_B, recurse=True)
dbutils.fs.cp(CHECKPOINT_A, CHECKPOINT_B, recurse=True)
print(f"Copied checkpoint: {CHECKPOINT_A} -> {CHECKPOINT_B}")

print("\nCheckpoint contents:")
for f in dbutils.fs.ls(CHECKPOINT_B):
    print(f"  {f.name} ({f.size} bytes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Produce 3 more events (batch 3)

# COMMAND ----------

batch3 = [{"event_type": "purchase", "user_id": f"user_{i:03d}", "batch": 3, "seq": i, "timestamp": f"2026-03-05T12:00:{i:02d}Z"} for i in range(3)]
produce_events(batch3)
print(f"Total messages in topic: {count_kafka_messages()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Stream B uses copied checkpoint → `events_b`
# MAGIC
# MAGIC **KEY TEST:** If checkpoint is portable across sinks:
# MAGIC - Stream B should write only the 3 batch-3 events
# MAGIC - It should NOT reprocess the 15 already-checkpointed events

# COMMAND ----------

TABLE_B = "taras_cko.kafka_demo.events_b"

spark.sql(f"DROP TABLE IF EXISTS {TABLE_B}")

try:
    count_b = run_streaming_write(TABLE_B, CHECKPOINT_B, fresh_checkpoint=False)

    print(f"\n{'='*60}")
    print(f"RESULT: Stream B wrote {count_b} rows to {TABLE_B}")
    print(f"{'='*60}")

    if count_b == 3:
        print("HYPOTHESIS CONFIRMED: Checkpoint is portable!")
        print("Stream B started where Stream A left off.")
    elif count_b == 18:
        print("HYPOTHESIS REJECTED: Stream B reprocessed all 18 events.")
    elif count_b == 0:
        print("HYPOTHESIS PARTIALLY REJECTED: Stream B wrote nothing.")
    else:
        print(f"UNEXPECTED: {count_b} rows. Needs investigation.")

    print(f"\nRows by batch in {TABLE_B}:")
    spark.sql(f"SELECT batch, count(*) as cnt FROM {TABLE_B} GROUP BY batch ORDER BY batch").show()

except Exception as e:
    print(f"\n{'='*60}")
    print(f"HYPOTHESIS REJECTED: Stream B failed with error:")
    print(f"  {type(e).__name__}: {e}")
    print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=== Final State ===")
print(f"\nKafka topic '{TOPIC}': {count_kafka_messages()} total messages (10 + 5 + 3 = 18)")

print(f"\n--- {TABLE_A} ---")
spark.sql(f"SELECT batch, count(*) as cnt FROM {TABLE_A} GROUP BY batch ORDER BY batch").show()

print(f"\n--- {TABLE_B} ---")
try:
    spark.sql(f"SELECT batch, count(*) as cnt FROM {TABLE_B} GROUP BY batch ORDER BY batch").show()
except:
    print("  Table does not exist or is empty.")
