# Databricks notebook source
# MAGIC %md
# MAGIC # Checkpoint Portability - Edge Cases
# MAGIC Testing whether checkpoint portability holds under:
# MAGIC 1. **Merge (upsert) via foreachBatch** — does commit log behave differently?
# MAGIC 2. **Different sink schema** — Stream B adds extra columns
# MAGIC 3. **Append → Merge crossover** — Stream A appends, Stream B merges with same checkpoint

# COMMAND ----------

# MAGIC %pip install kafka-python-ng
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup: Broker + Topic

# COMMAND ----------

import subprocess, os, urllib.request, tarfile, glob, time, socket, uuid, base64

KAFKA_VERSION = "3.9.2"
SCALA_VERSION = "2.13"
KAFKA_DIR = f"/tmp/kafka_{SCALA_VERSION}-{KAFKA_VERSION}"
LOG_DIR = "/tmp/kraft-combined-logs"
KAFKA_BROKER = "localhost:9092"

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

import json
from kafka import KafkaProducer, KafkaAdminClient, KafkaConsumer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

TOPIC = "edge-case-test"

admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
try:
    admin.delete_topics([TOPIC])
    import time; time.sleep(3)
except:
    pass
try:
    admin.create_topics([NewTopic(name=TOPIC, num_partitions=1, replication_factor=1)])
    print(f"Topic '{TOPIC}' created.")
except TopicAlreadyExistsError:
    print(f"Topic '{TOPIC}' exists.")

def produce_events(events):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None
    )
    for e in events:
        producer.send(TOPIC, key=e["user_id"], value=e)
    producer.flush()
    producer.close()
    print(f"Produced {len(events)} events.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared schema and helpers

# COMMAND ----------

from pyspark.sql.functions import col, from_json, current_timestamp, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from delta.tables import DeltaTable

schema = StructType([
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("batch", IntegerType()),
    StructField("seq", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("timestamp", StringType()),
])

def parse_kafka_df(df):
    return (
        df.select(
            col("key").cast("string").alias("kafka_key"),
            from_json(col("value").cast("string"), schema).alias("data"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .select("kafka_key", "data.*", "partition", "offset", "kafka_timestamp")
    )

def read_kafka_stream():
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # TEST 1: Merge (foreachBatch) checkpoint portability
# MAGIC
# MAGIC Stream A uses `foreachBatch` with MERGE (upsert by user_id).
# MAGIC Copy checkpoint to Stream B writing to a different merge table.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Produce batch 1: 10 events with unique user_ids

# COMMAND ----------

batch1 = [{"event_type": "page_view", "user_id": f"user_{i:03d}", "batch": 1, "seq": i, "amount": float(i * 10), "timestamp": f"2026-03-05T10:00:{i:02d}Z"} for i in range(10)]
produce_events(batch1)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream A: foreachBatch MERGE → merge_a

# COMMAND ----------

TABLE_MERGE_A = "taras_cko.kafka_demo.merge_a"
CHECKPOINT_MERGE_A = "dbfs:/tmp/kafka_ckpt_edge/merge_a"

spark.sql(f"DROP TABLE IF EXISTS {TABLE_MERGE_A}")
dbutils.fs.rm(CHECKPOINT_MERGE_A, recurse=True)

def merge_to_table_a(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    parsed = parse_kafka_df(batch_df)

    if not spark.catalog.tableExists(TABLE_MERGE_A):
        parsed.write.format("delta").saveAsTable(TABLE_MERGE_A)
    else:
        dt = DeltaTable.forName(spark, TABLE_MERGE_A)
        dt.alias("t").merge(
            parsed.alias("s"), "t.user_id = s.user_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

q = (
    read_kafka_stream()
    .writeStream
    .foreachBatch(merge_to_table_a)
    .option("checkpointLocation", CHECKPOINT_MERGE_A)
    .trigger(availableNow=True)
    .start()
)
q.awaitTermination()

count_a = spark.table(TABLE_MERGE_A).count()
print(f"TEST 1a - merge_a after batch 1: {count_a} rows (expected: 10)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Produce batch 2: 5 events (3 updates to existing users + 2 new users)

# COMMAND ----------

batch2 = [
    {"event_type": "purchase", "user_id": "user_001", "batch": 2, "seq": 0, "amount": 99.99, "timestamp": "2026-03-05T11:00:00Z"},
    {"event_type": "purchase", "user_id": "user_003", "batch": 2, "seq": 1, "amount": 55.00, "timestamp": "2026-03-05T11:00:01Z"},
    {"event_type": "purchase", "user_id": "user_005", "batch": 2, "seq": 2, "amount": 77.77, "timestamp": "2026-03-05T11:00:02Z"},
    {"event_type": "signup",   "user_id": "user_010", "batch": 2, "seq": 3, "amount": 0.0,   "timestamp": "2026-03-05T11:00:03Z"},
    {"event_type": "signup",   "user_id": "user_011", "batch": 2, "seq": 4, "amount": 0.0,   "timestamp": "2026-03-05T11:00:04Z"},
]
produce_events(batch2)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream A picks up batch 2 (merge upsert)

# COMMAND ----------

q = (
    read_kafka_stream()
    .writeStream
    .foreachBatch(merge_to_table_a)
    .option("checkpointLocation", CHECKPOINT_MERGE_A)
    .trigger(availableNow=True)
    .start()
)
q.awaitTermination()

count_a2 = spark.table(TABLE_MERGE_A).count()
print(f"TEST 1b - merge_a after batch 2: {count_a2} rows (expected: 12 — 10 original + 2 new, 3 updated in place)")

# Verify the merges worked
updated_rows = spark.sql(f"SELECT user_id, batch, amount FROM {TABLE_MERGE_A} WHERE user_id IN ('user_001','user_003','user_005') ORDER BY user_id")
updated_rows.show()
print("(These should show batch=2 with updated amounts)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Copy merge_a checkpoint → merge_b

# COMMAND ----------

TABLE_MERGE_B = "taras_cko.kafka_demo.merge_b"
CHECKPOINT_MERGE_B = "dbfs:/tmp/kafka_ckpt_edge/merge_b"

spark.sql(f"DROP TABLE IF EXISTS {TABLE_MERGE_B}")
dbutils.fs.rm(CHECKPOINT_MERGE_B, recurse=True)
dbutils.fs.cp(CHECKPOINT_MERGE_A, CHECKPOINT_MERGE_B, recurse=True)
print(f"Copied checkpoint merge_a -> merge_b")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Produce batch 3: 3 new events

# COMMAND ----------

batch3 = [
    {"event_type": "click", "user_id": "user_020", "batch": 3, "seq": 0, "amount": 0.0, "timestamp": "2026-03-05T12:00:00Z"},
    {"event_type": "click", "user_id": "user_021", "batch": 3, "seq": 1, "amount": 0.0, "timestamp": "2026-03-05T12:00:01Z"},
    {"event_type": "click", "user_id": "user_022", "batch": 3, "seq": 2, "amount": 0.0, "timestamp": "2026-03-05T12:00:02Z"},
]
produce_events(batch3)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream B: foreachBatch MERGE → merge_b (using copied checkpoint)
# MAGIC
# MAGIC **Key question:** Does foreachBatch + MERGE with a copied checkpoint work?
# MAGIC The merge_b table doesn't exist yet — the first micro-batch should create it with only batch 3 data.

# COMMAND ----------

def merge_to_table_b(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    parsed = parse_kafka_df(batch_df)

    if not spark.catalog.tableExists(TABLE_MERGE_B):
        parsed.write.format("delta").saveAsTable(TABLE_MERGE_B)
    else:
        dt = DeltaTable.forName(spark, TABLE_MERGE_B)
        dt.alias("t").merge(
            parsed.alias("s"), "t.user_id = s.user_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

try:
    q = (
        read_kafka_stream()
        .writeStream
        .foreachBatch(merge_to_table_b)
        .option("checkpointLocation", CHECKPOINT_MERGE_B)
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination()

    count_b = spark.table(TABLE_MERGE_B).count()
    print(f"\n{'='*60}")
    print(f"TEST 1c - MERGE PORTABILITY: merge_b has {count_b} rows")
    if count_b == 3:
        print("PASSED: Only batch 3 events written. Checkpoint portable with foreachBatch MERGE!")
    elif count_b == 18:
        print("FAILED: All events reprocessed.")
    elif count_b == 0:
        print("FAILED: No data written.")
    else:
        print(f"UNEXPECTED: {count_b} rows.")
    print(f"{'='*60}")

    spark.sql(f"SELECT batch, count(*) as cnt FROM {TABLE_MERGE_B} GROUP BY batch ORDER BY batch").show()

except Exception as e:
    print(f"\n{'='*60}")
    print(f"TEST 1c - MERGE PORTABILITY FAILED WITH ERROR:")
    print(f"  {type(e).__name__}: {e}")
    print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # TEST 2: Append → Merge crossover
# MAGIC
# MAGIC Stream A uses plain APPEND. Copy its checkpoint to Stream B which uses MERGE.
# MAGIC Does the write mode mismatch in the commit log matter?

# COMMAND ----------

# MAGIC %md
# MAGIC ### Produce batch 4: 4 events for crossover test

# COMMAND ----------

batch4 = [{"event_type": "view", "user_id": f"user_{i:03d}", "batch": 4, "seq": i, "amount": float(i), "timestamp": f"2026-03-05T13:00:{i:02d}Z"} for i in range(4)]
produce_events(batch4)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream C: plain APPEND → append_c (fresh checkpoint, consumes everything from earliest)

# COMMAND ----------

TABLE_APPEND_C = "taras_cko.kafka_demo.append_c"
CHECKPOINT_APPEND_C = "dbfs:/tmp/kafka_ckpt_edge/append_c"

spark.sql(f"DROP TABLE IF EXISTS {TABLE_APPEND_C}")
dbutils.fs.rm(CHECKPOINT_APPEND_C, recurse=True)

q = (
    parse_kafka_df(read_kafka_stream())
    .writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_APPEND_C)
    .trigger(availableNow=True)
    .toTable(TABLE_APPEND_C)
)
q.awaitTermination()

count_c = spark.table(TABLE_APPEND_C).count()
print(f"TEST 2a - append_c: {count_c} rows (all events so far: 10+5+3+4=22)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Copy append checkpoint → merge checkpoint

# COMMAND ----------

TABLE_MERGE_D = "taras_cko.kafka_demo.merge_d"
CHECKPOINT_MERGE_D = "dbfs:/tmp/kafka_ckpt_edge/merge_d"

spark.sql(f"DROP TABLE IF EXISTS {TABLE_MERGE_D}")
dbutils.fs.rm(CHECKPOINT_MERGE_D, recurse=True)
dbutils.fs.cp(CHECKPOINT_APPEND_C, CHECKPOINT_MERGE_D, recurse=True)
print("Copied append_c checkpoint -> merge_d checkpoint")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Produce batch 5: 3 events (1 overlapping user_id from batch 4)

# COMMAND ----------

batch5 = [
    {"event_type": "purchase", "user_id": "user_001", "batch": 5, "seq": 0, "amount": 200.0, "timestamp": "2026-03-05T14:00:00Z"},
    {"event_type": "signup",   "user_id": "user_050", "batch": 5, "seq": 1, "amount": 0.0,   "timestamp": "2026-03-05T14:00:01Z"},
    {"event_type": "signup",   "user_id": "user_051", "batch": 5, "seq": 2, "amount": 0.0,   "timestamp": "2026-03-05T14:00:02Z"},
]
produce_events(batch5)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream D: MERGE using checkpoint from APPEND stream
# MAGIC
# MAGIC **Key question:** Can you switch from append to merge mid-stream via checkpoint copy?

# COMMAND ----------

def merge_to_table_d(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    parsed = parse_kafka_df(batch_df)

    if not spark.catalog.tableExists(TABLE_MERGE_D):
        parsed.write.format("delta").saveAsTable(TABLE_MERGE_D)
    else:
        dt = DeltaTable.forName(spark, TABLE_MERGE_D)
        dt.alias("t").merge(
            parsed.alias("s"), "t.user_id = s.user_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

try:
    q = (
        read_kafka_stream()
        .writeStream
        .foreachBatch(merge_to_table_d)
        .option("checkpointLocation", CHECKPOINT_MERGE_D)
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination()

    count_d = spark.table(TABLE_MERGE_D).count()
    print(f"\n{'='*60}")
    print(f"TEST 2b - APPEND→MERGE CROSSOVER: merge_d has {count_d} rows")
    if count_d == 3:
        print("PASSED: Only batch 5 events. Append→Merge crossover works!")
    elif count_d == 25:
        print("FAILED: All events reprocessed.")
    else:
        print(f"RESULT: {count_d} rows.")
    print(f"{'='*60}")

    spark.sql(f"SELECT batch, count(*) as cnt FROM {TABLE_MERGE_D} GROUP BY batch ORDER BY batch").show()

except Exception as e:
    print(f"\n{'='*60}")
    print(f"TEST 2b - APPEND→MERGE CROSSOVER FAILED:")
    print(f"  {type(e).__name__}: {e}")
    print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # TEST 3: Different sink schema
# MAGIC
# MAGIC Stream E uses the same checkpoint but adds extra columns in the sink.

# COMMAND ----------

TABLE_SCHEMA_E = "taras_cko.kafka_demo.schema_e"
CHECKPOINT_SCHEMA_E = "dbfs:/tmp/kafka_ckpt_edge/schema_e"

spark.sql(f"DROP TABLE IF EXISTS {TABLE_SCHEMA_E}")
dbutils.fs.rm(CHECKPOINT_SCHEMA_E, recurse=True)
dbutils.fs.cp(CHECKPOINT_APPEND_C, CHECKPOINT_SCHEMA_E, recurse=True)
print("Copied append_c checkpoint -> schema_e checkpoint")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Produce batch 6: 2 events

# COMMAND ----------

batch6 = [
    {"event_type": "view", "user_id": "user_060", "batch": 6, "seq": 0, "amount": 5.0, "timestamp": "2026-03-05T15:00:00Z"},
    {"event_type": "view", "user_id": "user_061", "batch": 6, "seq": 1, "amount": 10.0, "timestamp": "2026-03-05T15:00:01Z"},
]
produce_events(batch6)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream E: Append with EXTRA COLUMNS (enrichment)

# COMMAND ----------

try:
    enriched_stream = (
        parse_kafka_df(read_kafka_stream())
        .withColumn("processed_at", current_timestamp())
        .withColumn("source_pipeline", lit("stream_e_enriched"))
    )

    q = (
        enriched_stream
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_SCHEMA_E)
        .trigger(availableNow=True)
        .toTable(TABLE_SCHEMA_E)
    )
    q.awaitTermination()

    count_e = spark.table(TABLE_SCHEMA_E).count()
    print(f"\n{'='*60}")
    print(f"TEST 3 - DIFFERENT SCHEMA: schema_e has {count_e} rows")
    if count_e == 2:
        print("PASSED: Only batch 6 events. Schema change doesn't break checkpoint!")
    else:
        print(f"RESULT: {count_e} rows.")
    print(f"{'='*60}")

    spark.table(TABLE_SCHEMA_E).show(truncate=False)

except Exception as e:
    print(f"\n{'='*60}")
    print(f"TEST 3 - DIFFERENT SCHEMA FAILED:")
    print(f"  {type(e).__name__}: {e}")
    print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Summary

# COMMAND ----------

print("=" * 70)
print("CHECKPOINT PORTABILITY - EDGE CASE RESULTS")
print("=" * 70)

tests = [
    ("TEST 1: foreachBatch MERGE portability", TABLE_MERGE_A, TABLE_MERGE_B),
    ("TEST 2: APPEND → MERGE crossover", TABLE_APPEND_C, TABLE_MERGE_D),
]

for label, tbl_src, tbl_dst in tests:
    print(f"\n{label}")
    try:
        print(f"  Source table ({tbl_src}):")
        spark.sql(f"SELECT batch, count(*) as cnt FROM {tbl_src} GROUP BY batch ORDER BY batch").show()
        print(f"  Dest table ({tbl_dst}):")
        spark.sql(f"SELECT batch, count(*) as cnt FROM {tbl_dst} GROUP BY batch ORDER BY batch").show()
    except Exception as e:
        print(f"  Error: {e}")

print(f"\nTEST 3: Different schema")
try:
    print(f"  schema_e columns: {spark.table(TABLE_SCHEMA_E).columns}")
    spark.sql(f"SELECT batch, count(*) as cnt FROM {TABLE_SCHEMA_E} GROUP BY batch ORDER BY batch").show()
except Exception as e:
    print(f"  Error: {e}")
