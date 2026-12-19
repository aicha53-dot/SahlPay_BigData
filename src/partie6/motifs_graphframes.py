"""SahlPay 6.4 : motifs sur les arêtes agrégées du modèle Silver."""
from pathlib import Path
from time import perf_counter
from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

def analyse(spark, root):
    v = spark.read.parquet(root+"/graph_model/vertices").cache()
    e = spark.read.parquet(root+"/graph_model/edges").cache()
    wallets = v.filter("type='wallet'").cache()
    t = e.filter("relation='TRANSFERS_TO'").cache()
    p = GraphFrame(wallets,t)
    g = GraphFrame(v,e)
    print("Sous-graphe P2P :",wallets.count(),"wallets,",t.count(),"arêtes")
    debut = perf_counter()
    deg = (wallets.select("id").join(p.inDegrees,"id","left")
           .join(p.outDegrees,"id","left").fillna(0)
           .withColumn("degree",F.col("inDegree")+F.col("outDegree")).cache())
    deg.count()
    print("Degrés P2P, calcul et mise en cache (s) =",round(perf_counter()-debut,3))
    # Une paire non ordonnée par appareil. Conserver les deux extrémités.
    pairs = (g.find("(a)-[x]->(d); (b)-[y]->(d)")
             .filter("x.relation='USES_DEVICE' AND y.relation='USES_DEVICE' AND a.id < b.id")
             .selectExpr("d.id appareil","a.id a","b.id b"))
    shared = (pairs.select("appareil",F.explode(F.array("a","b")).alias("compte"))
              .groupBy("appareil").agg(F.sort_array(F.collect_set("compte")).alias("comptes"))
              .withColumn("nb_comptes",F.size("comptes")).cache())
    # Commencer au plus petit identifiant conserve le sens du cycle sans les rotations.
    cycles = (p.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)")
              .filter("a.id < b.id AND a.id < c.id AND b.id <> c.id")
              .selectExpr("a.id a","b.id b","c.id c").distinct().cache())
    chains = (g.find("(a)-[x]->(b); (b)-[y]->(m)")
              .filter("x.relation='TRANSFERS_TO' AND y.relation='PAYS' AND a.id <> b.id")
              .selectExpr("a.id source","b.id relais","m.id commercant").cache())
    incoming = t.groupBy("dst").agg(F.sum("nb_transactions").alias("virements"),
             F.sum("montant_total_mad").alias("mad"),F.collect_set("src").alias("emetteurs"))
    collectors = (deg.join(incoming.withColumnRenamed("dst","id"),"id")
                  .filter("virements >= 20 AND inDegree >= 10").cache())
    alerts = shared.filter("nb_comptes >= 5")
    print("63 | APPAREILS PARTAGES >= 2 :",shared.count(),"| alertes >= 5 :",alerts.count())
    shared.select("appareil","nb_comptes").orderBy(F.desc("nb_comptes"),"appareil").show(5,False)
    print("64 | CYCLES DIRIGES DE TROIS COMPTES :",cycles.count())
    cycles.orderBy("a","b","c").show(5,False)
    print("65 | CHAINES COMPTE - COMPTE - COMMERCANT :",chains.count())
    chains.orderBy("source","relais","commercant").show(5,False)
    print("66 | COLLECTEURS >= 20 virements et >= 10 emetteurs :",collectors.count())
    collectors.drop("emetteurs").orderBy(F.desc("virements")).show(10,False)
    def contient(frame,key,ident,field,expected):
        rows=frame.filter(F.col(key)==ident).select(field).take(1)
        return bool(rows) and expected.issubset(set(rows[0][0]))
    checks = [
        ("D-INJECT-SHARED / 12 comptes",contient(alerts,"appareil","device:D-INJECT-SHARED","comptes",
            {f"wallet:W-SHARED-{i:02d}" for i in range(12)}),alerts.count()),
        ("W-CYCLE-A -> B -> C -> A",bool(cycles.filter(
            "a='wallet:W-CYCLE-A' AND b='wallet:W-CYCLE-B' AND c='wallet:W-CYCLE-C'").take(1)),cycles.count()),
        ("W-COLLECTOR / 30 emetteurs",contient(collectors,"id","wallet:W-COLLECTOR","emetteurs",
            {f"wallet:W-SENDER-{i:02d}" for i in range(30)}),collectors.count())]
    print("67 | CONTROLE DES SCENARIOS DU PRODUCTEUR")
    for label,ok,n in checks:
        print(label, "OK" if ok else "NON RETROUVE","| autres alertes a examiner =",n-int(ok))
    # Un dossier dédié par sortie. Les chaînes décrivent une structure, sans alerte automatique.
    for name,df in [("degres_p2p",deg),("appareils_partages",shared),("cycles",cycles),
                    ("chaines",chains),("collecteurs",collectors)]:
        df.write.mode("overwrite").parquet(root+"/graphframes/"+name)
    print("EXPORT GRAPHFRAMES OK",root+"/graphframes/")
    print("Scenarios retrouves :",sum(int(ok) for _,ok,_ in checks),"/ 3")

def main():
    credentials = {}
    for line in Path('/workspace/.env').read_text(encoding='utf-8-sig').splitlines():
        if line.strip() and not line.strip().startswith('#'):
            key, sep, value = line.partition('=')
            if sep:
                credentials[key.strip()] = value.strip().strip('"').strip("'")

    spark = (SparkSession.builder
        .appName('SahlPay_Jalon2_Partie6_Motifs')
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
        analyse(spark,"s3a://lake/gold")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
