"""SahlPay 6.6 — synthèse des motifs et indicateurs sur le même instantané."""
from pathlib import Path
from html import escape
from functools import reduce
from pyspark.sql import SparkSession, functions as F

def dessiner(rows, cible, fichier):
    """Une flèche par émetteur distinct. Tous les libellés proviennent de Gold."""
    n = len(rows)
    h = max(650, 195+33*((n+1)//2))
    cy = (h+85)//2
    total = sum(r.nb_transactions for r in rows)
    montant = sum(r.montant_total_mad for r in rows)
    parts = [f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1160 {h}" width="1160" height="{h}" font-family="Arial,sans-serif" fill="#142F46">
    <title>Virements reçus par {escape(cible)}</title>
    <rect width="1160" height="{h}" fill="#F5F8FA"/>
    <text x="32" y="35" font-size="15" font-weight="bold" fill="#08796F">SAHLPAY   /   CONFORMITÉ   •   TRANSFERTS P2P</text>
    <text x="32" y="76" font-size="32" font-weight="bold">Virements reçus par {escape(cible.split(':')[-1])}</text>
    <text x="32" y="108" font-size="17">Chaque flèche regroupe les virements d’un émetteur. Le nombre indique combien de virements il a effectués.</text>
    <defs><marker id="p" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto"><path d="M0 0 L6 3 L0 6 Z" fill="#07887B"/></marker></defs>''']
    for i,r in enumerate(rows):
        right = i%2
        y = 145+33*(i//2)
        x,s,d = (904,904,734) if right else (30,256,426)
        end = cy+(y-cy)*0.36
        parts.append(f'''<g><title>{escape(r.src)} · {r.montant_total_mad:.2f} MAD</title>
        <path d="M{s} {y} L{d} {end}" stroke="#07887B" stroke-width="1.6" marker-end="url(#p)"/>
        <rect x="{x}" y="{y-14}" width="226" height="28" rx="6" fill="#DDEFEA"/>
        <text x="{x+10}" y="{y+5}" font-size="15">{escape(r.src.split(':')[-1])}</text>
        <text x="{x+212}" y="{y+5}" text-anchor="end" font-weight="bold" font-size="16">{r.nb_transactions}</text></g>''')
    parts.append(f'<rect x="430" y="{cy-110}" width="300" height="220" rx="18" fill="#14344D"/>')
    for dy,size,label in [(-57,24,cible.split(":")[-1]),(-8,22,f"{n} émetteurs"),(30,22,f"{total} virements"),(77,25,f"{montant:.2f} MAD")]:
        parts.append(f'<text x="580" y="{cy+dy}" text-anchor="middle" fill="white" font-size="{size}" font-weight="bold">{escape(label)}</text>')
    parts.append(f'<text x="30" y="{h-20}" font-size="15">Source : transactions COMPLETED agrégées par paire de comptes. Ce signal nécessite une vérification.</text></svg>')
    fichier.parent.mkdir(parents=True,exist_ok=True)
    fichier.write_text("\n".join(parts),encoding="utf-8")

def analyse(spark,root,folder=Path("/workspace/resultats/partie6")):
    def lire(nom):
        return spark.read.parquet(root+"/"+nom)
    devices=lire("graphframes/appareils_partages")
    cycles=lire("graphframes/cycles")
    chains=lire("graphframes/chaines")
    collectors=lire("graphframes/collecteurs")
    wallets=lire("graphx/wallets").cache()
    comps=lire("graphx/composantes")
    edges=lire("graph_model/edges").filter("relation='TRANSFERS_TO'").cache()
    # Seuil exploratoire de 25 comptes, à réévaluer sur d'autres jeux de données.
    def ligne(df,typ,ident,valeur,unite,alerte,raison):
        return df.select(F.lit(typ).alias("type_anomalie"),F.col(ident).cast("string").alias("id"),
            valeur.cast("long").alias("valeur"),F.lit(unite).alias("unite"),alerte.alias("alerte"),
            raison.alias("motif"),F.expr("struct(*)").alias("details_struct")).select(
            "type_anomalie","id","valeur","unite","alerte","motif",F.to_json("details_struct").alias("details"))
    frames=[
        ligne(devices,"appareil_partage","appareil",F.col("nb_comptes"),"comptes",F.col("nb_comptes")>=5,F.lit("Appareil partagé, seuil de 5 comptes")),
        ligne(cycles,"cycle","a",F.lit(3),"comptes",F.lit(True),F.concat_ws(" -> ","a","b","c","a")),
        ligne(chains,"chaine","source",F.lit(1),"chemin",F.lit(False),F.concat_ws(" -> ","source","relais","commercant")),
        ligne(collectors,"collecteur","id",F.col("virements"),"virements",F.lit(True),F.concat(F.col("inDegree"),F.lit(" émetteurs, seuils de 10 émetteurs et 20 virements"))),
        ligne(comps,"composante","component",F.col("taille"),"comptes",F.col("taille")>=25,F.lit("Composante faible, seuil de 25 comptes")),
        ligne(wallets,"indicateur_p2p","id",F.col("degree"),"degré",F.lit(False),F.lit("Degrés, composante et PageRank en détail"))]
    data=reduce(lambda a,b:a.unionByName(b),frames).cache()
    alerts=data.where("alerte").cache()
    print("74 | SIGNAUX A EXAMINER | seuil composante = 25 comptes")
    alerts.drop("details","alerte").orderBy("type_anomalie").show(20,False)
    print("75 | COLLECTEURS ET COMPOSANTES | vérifier les recoupements")
    focus=wallets.join(collectors.select("id","virements","mad"),"id").orderBy(F.desc("virements"),"id")
    focus.select("id","inDegree","virements","mad","component","taille",F.round("pageRank",4).alias("pageRank")).show(10,False)
    out=root+"/graph_analysis/"
    data.write.mode("overwrite").partitionBy("type_anomalie").parquet(out)
    check=spark.read.parquet(out)
    def stats(df):
        return {(r.type_anomalie,r.alerte):r["count"] for r in df.groupBy("type_anomalie","alerte").count().collect()}
    if stats(check)!=stats(data):
        raise ValueError("Comptages différents après relecture")
    print("76 | EXPORT PARQUET RELU",out)
    check.groupBy("type_anomalie").agg(F.count("*").alias("lignes"),F.sum(F.col("alerte").cast("int")).alias("alertes")).orderBy("type_anomalie").show(20,False)
    print("Total :",check.count(),"lignes |",alerts.count(),"signaux pouvant se recouper")
    top=focus.first()
    if top is None:
        print("Aucun collecteur détecté, visualisation ignorée")
        return
    rows=edges.filter(F.col("dst")==top.id).orderBy("src").collect()
    if (len({r.src for r in rows})!=top.inDegree or len(rows)!=top.inDegree or
        sum(r.nb_transactions for r in rows)!=top.virements or sum(r.montant_total_mad for r in rows)!=top.mad):
        raise ValueError("Incohérence entre arêtes et collecteur. Vérifier les instantanés Gold.")
    fichier=folder/"77_collecteur.svg"
    dessiner(rows,top.id,fichier)
    print("77 | VISUALISATION OK",fichier)
def main():
    credentials = {}
    for line in Path('/workspace/.env').read_text(encoding='utf-8-sig').splitlines():
        if line.strip() and not line.strip().startswith('#'):
            key, sep, value = line.partition('=')
            if sep:
                credentials[key.strip()] = value.strip().strip('"').strip("'")

    spark = (SparkSession.builder
        .appName('SahlPay_Jalon2_Partie6_Restitution')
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
