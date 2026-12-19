"""SahlPay 5.5 — Silver Parquet vers Gold Delta, puis contrôle batch."""
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

local = os.environ.get("SAHLPAY_TEST_PARQUET")
if local:
    spark = (SparkSession.builder.master("local[2]").appName("TestGold")
             .config("spark.sql.session.timeZone","UTC")
             .config("spark.sql.shuffle.partitions","2")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.databricks.delta.snapshotPartitions","2")
             .getOrCreate())
else:
    credentials = {}
    for line in Path('/workspace/.env').read_text(encoding='utf-8-sig').splitlines():
        if line.strip() and not line.strip().startswith('#'):
            key, sep, value = line.partition('=')
            if sep:
                credentials[key.strip()] = value.strip().strip('"').strip("'")

    spark = (SparkSession.builder
        .appName('SahlPay_Jalon2_Partie5_Gold')
        .master('spark://spark-master:7077')
        .config('spark.driver.host', 'jupyter')
        .config('spark.driver.bindAddress', '0.0.0.0')
        .config('spark.executor.cores', '1')
        .config('spark.executor.memory', '768m')
        .config('spark.cores.max', '2')
        .config('spark.sql.shuffle.partitions', '2')
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.hadoop.fs.s3a.endpoint', 'http://minio:9000')
        .config('spark.hadoop.fs.s3a.access.key', credentials['MINIO_ROOT_USER'])
        .config('spark.hadoop.fs.s3a.secret.key', credentials['MINIO_ROOT_PASSWORD'])
        .config('spark.hadoop.fs.s3a.path.style.access', 'true')
        .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
        .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')
        .config('spark.hadoop.fs.s3a.aws.credentials.provider', 'org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider')
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions","2")
        .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def calculer(df):
    # Silver est unique par (tx_id, status). Le producteur donne au plus une
    # décision COMPLETED ou REJECTED. REVERSED ne modifie pas le montant brut.
    decisions = df.filter("status IN ('COMPLETED','REJECTED')")
    fixes = (decisions.groupBy("city", F.window("event_time", "10 minutes"))
             .agg(F.count("*").alias("nb_transactions"),
                  F.sum("amount_mad").alias("montant_total_mad"),
                  F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad"))
                        .otherwise(0)).alias("montant_complete_mad")))
    return fixes.selectExpr("city", "window.start AS debut", "window.end AS fin",
                            "nb_transactions", "montant_total_mad", "montant_complete_mad")


silver = local or "s3a://lake/silver/transactions_clean"
root = local + "_test_lake" if local else "s3a://lake"
gold = root + "/gold/kpi_city_10min"
checkpoint = root + "/checkpoints/partie5/gold_kpi_city_10min"

try:
    # Une seule instance du job à la fois. Conserver le checkpoint avec la table.
    batch = spark.read.parquet(silver)
    flux = spark.readStream.schema(batch.schema).parquet(silver)
    # Complete publie tous les groupes, y compris les fenêtres encore ouvertes.
    # L'état historique est conservé pour cette démonstration de taille limitée.
    query = (calculer(flux).writeStream.format("delta").queryName("gold_kpi_city_10min")
             .outputMode("complete").option("checkpointLocation", checkpoint)
             .trigger(availableNow=True).start(gold))
    query.awaitTermination()
    print("GOLD DELTA |", gold, flush=True)
    for p in query.recentProgress:
        print("batch =", p["batchId"], "entrees Silver =", p["numInputRows"])

    relu = spark.read.format("delta").load(gold).cache()
    print("RELECTURE BATCH GOLD (UTC)", flush=True)
    relu.orderBy(F.desc("debut"), "city").show(12, False)

    print("DESCRIBE HISTORY GOLD", flush=True)
    spark.sql(f"DESCRIBE HISTORY delta.`{gold}`").select(
        "version", "timestamp", "operation", "operationParameters.outputMode"
    ).show(10, False)

    # Comparaison de chaque KPI avec un recalcul batch du même Silver.
    attendu = calculer(batch).cache()
    n, cles, total = relu.agg(F.count("*"), F.countDistinct("city","debut","fin"),
                              F.sum("nb_transactions")).first()
    ecarts = attendu.exceptAll(relu).count() + relu.exceptAll(attendu).count()
    print(f"CONTROLE GOLD | groupes={n} transactions={total} doublons={n-cles} ecarts={ecarts}")
    if not n or n != cles or ecarts:
        raise RuntimeError("Contrôle Gold échoué. Vérifier la source Silver et le checkpoint Gold.")
    print("GOLD OK", flush=True)
finally:
    spark.stop()
