"""SahlPay 5.4 — Relecture streaming du Silver disponible, sans modifier les données."""
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

local = os.environ.get("SAHLPAY_TEST_PARQUET")
if local:
    spark = (SparkSession.builder.master("local[2]").appName("TestFenetres")
             .config("spark.sql.session.timeZone","UTC")
             .config("spark.sql.shuffle.partitions","2").getOrCreate())
else:
    credentials = {}
    for line in Path('/workspace/.env').read_text(encoding='utf-8-sig').splitlines():
        if line.strip() and not line.strip().startswith('#'):
            key, sep, value = line.partition('=')
            if sep:
                credentials[key.strip()] = value.strip().strip('"').strip("'")

    spark = (SparkSession.builder
        .appName('SahlPay_Jalon2_Partie5_Fenetres')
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
    mobiles = (decisions.groupBy("city", F.window("event_time", "10 minutes", "5 minutes"))
               .agg(F.count("*").alias("total"),
                    F.sum((F.col("status") == "REJECTED").cast("long")).alias("rejets"))
               .withColumn("taux_rejet_pct", F.round(100.0 * F.col("rejets") / F.col("total"), 2)))
    sessions = (decisions.groupBy("city", "device_id",
                                  F.session_window("event_time", "5 minutes").alias("session"))
                .agg(F.count("*").alias("nb_transactions"),
                     F.min("event_time").alias("premiere"), F.max("event_time").alias("derniere")))
    return fixes, mobiles, sessions


def afficher(nom, resultat):
    # Démonstration bornée. Le mode complete conserve aussi les fenêtres récentes.
    # Checkpoint temporaire distinct à chaque lecture, sans toucher à celui de Silver.
    q = (resultat.writeStream.format("memory").queryName(nom).outputMode("complete")
         .trigger(availableNow=True).start())
    q.awaitTermination()
    table = spark.table(nom)
    if nom == "sessions":
        vue = table.selectExpr("city", "device_id", "session.start AS debut",
            "session.end AS fin", "unix_timestamp(session.end)-unix_timestamp(session.start) AS duree_s",
            "unix_timestamp(derniere)-unix_timestamp(premiere) AS activite_s", "nb_transactions")
        vue = vue.orderBy(F.desc("nb_transactions"), "city", "device_id", "debut")
        compteur = "nb_transactions"
    else:
        vue = table.selectExpr("city", "window.start AS debut", "window.end AS fin",
                              *[c for c in table.columns if c not in ("city", "window")])
        vue = vue.orderBy(F.desc("debut"), "city")
        compteur = "total" if nom == "sliding" else "nb_transactions"
    print("\n" + nom.upper() + " (UTC)", flush=True)
    vue.show(12, truncate=False)
    return table.agg(F.sum(compteur)).first()[0]


try:
    chemin = local or "s3a://lake/silver/transactions_clean"
    schema = spark.read.parquet(chemin).schema
    flux = spark.readStream.schema(schema).parquet(chemin)
    a, b, c = [afficher(n, df) for n, df in zip(
        ("tumbling", "sliding", "sessions"), calculer(flux))]
    print(f"CONTROLE | tumbling={a} sliding={b} sessions={c}")
    if not a or a != c or b != 2 * a:
        raise RuntimeError("Vérifier les décisions Silver et la stabilité de la source pendant le test.")
    print("FENETRES OK")
finally:
    spark.stop()
