"""SahlPay 6.1–6.2. Graphe des opérations brutes COMPLETED."""
from pathlib import Path
from pyspark.sql import functions as F, SparkSession

def construire(df):
    tx = df.filter("status = 'COMPLETED'").select(
        "tx_id", "payer_wallet", "payee_id", "device_id", "type", "amount_mad").cache()
    n = tx.count()
    if not n or tx.select("tx_id").distinct().count() != n:
        raise ValueError("Vérifier les transactions COMPLETED absentes ou en double")
    if tx.filter("tx_id is null or amount_mad is null or type is null or type not in ('P2M','P2P')").take(1):
        raise ValueError("Transaction incomplète ou type inconnu")
    def ident(col, prefix):
        x = F.trim(F.col(col))
        return F.when(F.length(x)>0, F.concat(F.lit(prefix+":"), x))
    base = tx.select(ident("payer_wallet","wallet").alias("src"),
        ident("device_id","device").alias("appareil"),
        F.when(F.col("type")=="P2P",ident("payee_id","wallet"))
         .otherwise(ident("payee_id","merchant")).alias("cible"),
        F.when(F.col("type")=="P2P","TRANSFERS_TO").otherwise("PAYS").alias("relation"),
        F.col("amount_mad").cast("decimal(20,2)").alias("mad"))
    brut = base.select("src","cible","relation","mad").toDF("src","dst","relation","mad").unionByName(
        base.select("src",F.col("appareil").alias("dst"),F.lit("USES_DEVICE").alias("relation"),"mad"))
    valides = brut.dropna(subset=["src","dst"]).cache()
    print("COMPLETED =",n,"| relations sans extrémité exclues =",2*n-valides.count())
    v = (valides.selectExpr("src as id").union(valides.selectExpr("dst as id")).distinct()
         .withColumn("type",F.split("id",":")[0]).cache())
    e = (valides.groupBy("src","dst","relation").agg(F.count("*").alias("nb_transactions"),
         F.sum("mad").alias("montant_total_mad")).cache())
    for c in ("src","dst"):
        if e.join(v,e[c]==v.id,"left_anti").take(1):
            raise ValueError("Arête orpheline sur "+c)
    return v,e

def main():
    from graphframes import GraphFrame
    credentials = {}
    for line in Path('/workspace/.env').read_text(encoding='utf-8-sig').splitlines():
        if line.strip() and not line.strip().startswith('#'):
            key, sep, value = line.partition('=')
            if sep:
                credentials[key.strip()] = value.strip().strip('"').strip("'")

    spark = (SparkSession.builder
        .appName('SahlPay_Jalon2_Partie6_Graphe')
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
    try:
        v,e = construire(spark.read.parquet("s3a://lake/silver/transactions_clean"))
        g = GraphFrame(v,e)
        g.vertices.groupBy("type").count().show()
        g.edges.groupBy("relation").agg(F.count("*").alias("aretes"),
            F.sum("nb_transactions").alias("transactions")).show()
        print("ARÊTES ORPHELINES = 0")
        g.degrees.orderBy(F.desc("degree"),"id").show(5,False)
        root = "s3a://lake/gold/graph_model/"
        for nom,table in [("vertices",v),("edges",e)]:
            table.write.mode("overwrite").parquet(root+nom)
            if spark.read.parquet(root+nom).count()!=table.count():
                raise RuntimeError("Échec de relecture "+nom)
        print("GRAPHE SILVER OK",root)
    finally:
        spark.stop()

if __name__=="__main__":
    main()
