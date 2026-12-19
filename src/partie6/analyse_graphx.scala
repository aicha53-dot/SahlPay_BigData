// SahlPay 6.5 - spark-shell Spark 3.5.7, Scala 2.12.18.
// Le mode local de test utilise un dossier d'entrée séparé, sans accès à MinIO.
import org.apache.spark.graphx.{Graph, Edge, VertexId}
import org.apache.spark.sql.functions._
import scala.io.Source

def analyseGraphX(): Unit = {
  sc.setLogLevel("WARN")
  val root = sys.env.getOrElse("SAHLPAY_LOCAL_GOLD", {
    val source = Source.fromFile("/workspace/.env", "UTF-8")
    val env = try {
      source.getLines().map(_.stripPrefix("\uFEFF").trim)
        .filter(s => s.contains("=") && !s.startsWith("#"))
        .map { line =>
          val kv = line.split("=",2)
          kv(0).trim -> kv(1).trim.stripPrefix("\"").stripSuffix("\"").stripPrefix("'").stripSuffix("'")
        }.toMap
    } finally source.close()
    val h = sc.hadoopConfiguration
    h.set("fs.s3a.endpoint","http://minio:9000")
    h.set("fs.s3a.path.style.access","true")
    h.set("fs.s3a.connection.ssl.enabled","false")
    h.set("fs.s3a.impl","org.apache.hadoop.fs.s3a.S3AFileSystem")
    h.set("fs.s3a.aws.credentials.provider","org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    h.set("fs.s3a.access.key",env("MINIO_ROOT_USER"))
    h.set("fs.s3a.secret.key",env("MINIO_ROOT_PASSWORD"))
    "s3a://lake/gold"
  })
  def read(name: String) = spark.read.parquet(root+"/"+name)
  def save(df: org.apache.spark.sql.DataFrame, name: String): Unit = {
    val path = root+"/graphx/"+name
    df.write.mode("overwrite").parquet(path)
    require(spark.read.parquet(path).count()==df.count(), "Export incomplet : "+name)
  }
  val v = read("graph_model/vertices").select("id","type")
  val t = read("graph_model/edges").filter($"relation"==="TRANSFERS_TO").select("src","dst").cache()
  // L'ordre global donne la même numérotation pour un même ensemble de sommets.
  val ids = v.orderBy("id").rdd.zipWithIndex().map { case (r,i) =>
    (r.getString(0),r.getString(1),i+1L)
  }.toDF("id","type","vid").cache()
  val total = ids.count()
  require(total>0 && ids.select("id").distinct().count()==total && ids.filter($"id".isNull).count()==0, "Identifiants invalides")
  val w = ids.filter($"type"==="wallet").select("id","vid").cache()
  val n = w.count()
  val m = t.count()
  require(n>0 && m>0 && t.distinct().count()==m,"Vérifier les arêtes P2P agrégées")
  val links = t.join(w.select($"id".as("src"),$"vid".as("s")),"src")
    .join(w.select($"id".as("dst"),$"vid".as("d")),"dst").select("s","d")
  val verticesRDD = w.rdd.map(r => (r.getLong(1): VertexId, r.getString(0)))
  val edgesRDD = links.rdd.map(r => Edge(r.getLong(0),r.getLong(1),1))
  val g = Graph(verticesRDD,edgesRDD,"").cache()
  require(g.vertices.count()==n && g.edges.count()==m,"Extrémités manquantes")
  println(s"68 | GRAPHX P2P : $total sommets numérotés au total | $n wallets | $m arêtes P2P")
  w.orderBy("vid").show(3,false)

  // Comme dans GraphFrames, conserver tous les wallets, y compris les isolés.
  val start = System.nanoTime()
  val deg = g.vertices.leftOuterJoin(g.inDegrees).leftOuterJoin(g.outDegrees).leftOuterJoin(g.degrees)
    .map { case (vid,(((id,i),o),d)) => (vid,id,i.getOrElse(0),o.getOrElse(0),d.getOrElse(0)) }
    .toDF("vid","id","inDegree","outDegree","degree").cache()
  require(deg.count()==n)
  val seconds = (System.nanoTime()-start)/1e9
  println(f"69 | DEGRES GRAPHX P2P | calcul et mise en cache = $seconds%.3f s")
  deg.orderBy(desc("degree"),asc("id")).show(5,false)
  val ref = read("graphframes/degres_p2p").selectExpr("id","inDegree as gfIn","outDegree as gfOut","degree as gfDegree")
  require(ref.select("id").distinct().count()==ref.count(),"Doublons de référence")
  val cmp = deg.join(ref,Seq("id"),"full_outer").withColumn("accord",
    $"degree".isNotNull && $"gfDegree".isNotNull && ($"degree" <=> $"gfDegree") &&
    ($"inDegree" <=> $"gfIn") && ($"outDegree" <=> $"gfOut")).cache()
  val diff = cmp.filter(!$"accord").count()
  println(s"70 | COMPARAISON GRAPHX / GRAPHFRAMES | comptes = ${cmp.count()} | écarts = $diff")
  if (diff>0) cmp.filter(!$"accord").show(10,false)
  else cmp.orderBy(desc("degree"),asc("id")).drop("vid").show(5,false)
  require(diff==0 && cmp.count()==n,"Recalculer les deux analyses sur le même instantané")

  val cc = g.connectedComponents().vertices.map{case (i,c) => (i,c)}.toDF("vid","component").cache()
  val sizes = cc.groupBy("component").agg(count("*").as("taille")).cache()
  println(s"71 | COMPOSANTES FAIBLEMENT CONNEXES = ${sizes.count()} | isolés ou singletons = ${sizes.filter($"taille"===1).count()}")
  sizes.orderBy(desc("taille"),asc("component")).show(5,false)
  // PageRank standard, une arête par paire dirigée, sans pondération par montant.
  val ranks = g.pageRank(0.0001).vertices.map{case (i,r) => (i,r)}.toDF("vid","pageRank")
  val results = deg.join(cc,"vid").join(sizes,"component").join(ranks,"vid").cache()
  require(results.count()==n,"Résultats incomplets")
  println("72 | PAGERANK P2P | tolérance = 0.0001")
  results.select("id","inDegree","outDegree","pageRank","taille").orderBy(desc("pageRank"),asc("id")).show(5,false)
  save(ids,"vertex_ids")
  save(cmp,"comparaison_degres")
  save(sizes,"composantes")
  save(results,"wallets")
  println("73 | GRAPHX OK | 4 exports Parquet relus : "+root+"/graphx/")
}

try { analyseGraphX() } catch { case e: Throwable => e.printStackTrace(); spark.stop(); System.exit(1) }
