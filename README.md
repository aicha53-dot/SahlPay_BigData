# SahlPay.ma — Écosystème Big Data 2

Aicha EL BEKALI et Malak ACHARI · EMSI · 5e année · 2026–2027

Le projet traite des paiements marchands (P2M) et des transferts entre portefeuilles (P2P). Le générateur synthétique du binôme produit un historique en fichiers et un flux Kafka. Les commandes ci-dessous s'exécutent depuis la racine du dépôt dans PowerShell.

| Étape | Entrée | Sortie |
|---|---|---|
| 1 à 3 | Fichiers historiques dans MinIO | Analyses RDD et SQL, Silver historique |
| 4 | Kafka, topic `transactions` | Bronze JSON et indicateurs console |
| 5 | Kafka et référentiel commerçants | Silver Parquet, fenêtres et KPI Gold Delta |
| 6 | Silver, opérations COMPLETED | Modèle du graphe, motifs, PageRank et alertes |

Les chemins de démarrage initial supposent des volumes vierges. Pour consulter les résultats existants, passer directement à la section « Résultats du jalon 2 ». Une nouvelle production Kafka ajoute des événements. Une nouvelle exécution des graphes remplace les sorties analytiques précédentes.

## Architecture et versions
`producer.py -> JSONL -> MinIO Bronze -> Spark RDD / DataFrames / SQL -> MinIO Silver Parquet`
Spark Standalone 3.5.7, Scala 2.12, Java 17 (17.0.16 observé), Python 3.10 dans Jupyter, PySpark 3.5.7, JupyterLab 4.4.9, Kafka 3.9.1, MinIO RELEASE.2025-09-07T16-13-09Z (binaire vérifié SHA-256), Hadoop client 3.3.4, hadoop-aws 3.3.4 et aws-java-sdk-bundle 1.12.262. Deux Workers, chacun 1 cœur / 1 Gio, Executors 768 Mio / 1 cœur. Déploiement local pédagogique (pas de haute disponibilité matérielle, broker unique, services HTTP en boucle locale ; Jupyter sans token, à ne pas exposer).

## Reproduction sous Windows PowerShell
Depuis le dossier du projet. Docker Desktop doit utiliser les conteneurs Linux. Ne pas écraser un `.env` existant.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
# Modifier les identifiants de démonstration dans .env ; ne jamais publier .env.
docker compose config --quiet
docker pull apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
docker pull apache/kafka:3.9.1
docker compose build minio jupyter
# Initialiser les permissions du volume KRaft AVANT le 1er démarrage.
# Exécuter Kafka arrêté ; ne touche pas aux autres volumes.
docker compose run --rm --no-deps --user 0 --entrypoint /bin/sh kafka -c "chown -R 1000:1000 /tmp/kraft-combined-logs && chmod u+rwx /tmp/kraft-combined-logs"
docker compose up -d
docker compose ps
```

Attendre le démarrage du broker ; vérifier `docker compose logs --tail=30 kafka`. L'image MinIO est construite localement, car le pull Quay a échoué. Le Dockerfile Jupyter corrige le HOME `/nonexistent` de l'utilisateur spark. La commande d'initialisation Kafka corrige son accès refusé au répertoire KRaft.

- Spark Master : utiliser `docker compose port spark-master 8080` pour lire le port publié (18080 sur le poste de démonstration, 2 Workers ALIVE).
- MinIO : http://localhost:9001 (identifiants `.env`, créer le bucket privé `lake` s'il manque).
- JupyterLab : http://localhost:8888.
- Spark UI d'application : http://localhost:4040 pendant l'exécution.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic transactions
docker compose exec jupyter python3 /workspace/src/partie1/verifier_cluster.py
```
Attendu : 3 partitions, Spark 3.5.7, master `spark://spark-master:7077`, parallélisme 2, somme 4950.

## Connecteur MinIO S3A
```powershell
New-Item -ItemType Directory -Force jars
curl.exe -fL "https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" -o "jars/hadoop-aws-3.3.4.jar"
curl.exe -fL "https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" -o "jars/aws-java-sdk-bundle-1.12.262.jar"
```
Les JAR ne sont pas versionnés. Ils sont transmis aux Executors avec `spark-submit --jars`.

Test facultatif de connectivité (script consolidé équivalent à celui exécuté sur le poste) :

```powershell
docker compose exec jupyter /opt/spark/bin/spark-submit --jars /workspace/jars/hadoop-aws-3.3.4.jar,/workspace/jars/aws-java-sdk-bundle-1.12.262.jar /workspace/src/partie2/test_minio.py
```

## Données et traitements
```powershell
python producer.py --mode file --n 50000 --output-dir data
(Get-Content data/transactions_history.jsonl | Measure-Object -Line).Lines
(Get-Content data/merchants.json | Measure-Object -Line).Lines
```
Dans la console MinIO, créer les préfixes et téléverser les fichiers :
- `lake/bronze/history/transactions_history.jsonl`
- `lake/bronze/reference/merchants.json`

```powershell
docker compose exec jupyter /opt/spark/bin/spark-submit --jars /workspace/jars/hadoop-aws-3.3.4.jar,/workspace/jars/aws-java-sdk-bundle-1.12.262.jar /workspace/src/partie2/analyse_rdd.py
# Attendre la fin de l'application (pause de 4 min pour les captures).
docker compose exec jupyter /opt/spark/bin/spark-submit --jars /workspace/jars/hadoop-aws-3.3.4.jar,/workspace/jars/aws-java-sdk-bundle-1.12.262.jar /workspace/src/partie3/analyse_dataframe_sql.py
```
Les jobs utilisent les deux cœurs ; lancer les applications l'une après l'autre. La Partie 3 attend 8 minutes pour les captures. Pour supprimer uniquement la pause, ajouter `-e SAHLPAY_NO_PAUSE=1` à `docker compose exec` (avant `jupyter`).

## Résultats et critères d'acceptation
- P1 : 2 Workers, topic 3 partitions, bucket `lake`, test Spark 4950.
- P2 : 50 000 événements, 14 697 COMPLETED, 10 villes, top 5 M-029 (51), M-066 (50), M-079 (50), M-035 (49), M-300 (49). 5 jobs / 8 stages / 16 tasks lors de l'essai 17:56 ; shuffle du total : 580 octets.
- P3 : égalité exacte des totaux RDD/DataFrame/SQL, 10 247 P2M joints sur 10 247, 60 agrégats catégorie-ville, BroadcastHashJoin, tests de limites UDF réussis. 49 000 lignes Silver relues après suppression de 1 000 doublons, 10 préfixes `city=`. `results/partie3_results.json` est généré à chaque exécution de la Partie 3 (conserver le fichier réel de votre poste).
- Benchmarks (essai 18:05, 3 répétitions sur données en cache) : médianes RDD 0,6202 s ; DataFrame 0,3680 s ; SQL 0,4452 s ; UDF 0,6091 s ; expression native 0,3883 s. Les captures détaillées SQL ont été prises lors d'un autre essai à 18:30. Ne pas mélanger les durées des deux exécutions.

Les agrégats batch de référence conservent les doublons et incluent P2M/P2P COMPLETED ; ce ne sont pas des recettes nettes après annulation. Silver conserve tous les statuts, valide les champs, enrichit et dédoublonne sur `(tx_id,status)`. La réécriture en mode overwrite concerne uniquement le chemin Silver historique. Dataset typé comparé théoriquement, pas benchmarké.

## Jalon 2 — dépendances

Le Dockerfile Jupyter installe NumPy 1.26.4 et graphframes-py 0.12.3. Spark fournit PySpark et GraphX. Le premier lancement des commandes avec `--packages` nécessite un accès à Maven pour le connecteur Kafka, Delta Lake et GraphFrames. Les JAR S3A sont ceux téléchargés ci-dessus. Sur le poste hôte, utiliser un environnement Python activé pour le producteur Kafka.

```powershell
python -m pip install confluent-kafka
python -m pip show confluent-kafka
docker compose exec jupyter python3 -c "import numpy, pyspark.ml; from graphframes import GraphFrame"
```

### Préparer la session PowerShell

Conserver ces variables dans le terminal qui exécute Spark. Lancer un seul traitement Spark à la fois avec les deux workers disponibles.

```powershell
$jars = '/workspace/jars/hadoop-aws-3.3.4.jar,/workspace/jars/aws-java-sdk-bundle-1.12.262.jar'
$kafka = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7'
$delta = 'io.delta:delta-spark_2.12:3.2.1'
$gf = 'io.graphframes:graphframes-spark3_2.12:0.12.3'
$submit = '/opt/spark/bin/spark-submit'
```

### Partie 4 — ingestion

Vérifier que le topic existe et que le référentiel des 300 commerçants est présent dans `lake/bronze/reference/merchants.json`. Dans un deuxième terminal, depuis la racine avec le même environnement Python activé, lancer le producteur. Cette commande d'exemple ajoute 2 400 événements à un débit cible de 20 événements par seconde.

```powershell
python producer.py --mode kafka --rate 20 --n 2400
```

Dans le premier terminal, pendant la production, démarrer le flux. Observer plusieurs micro-lots puis arrêter avec Ctrl+C. Après la fin de la production, utiliser la seconde commande pour rattraper le stock restant. Pour un essai uniquement en mode borné, lancer directement la seconde commande après la production.

```powershell
docker compose exec jupyter $submit --packages $kafka --jars $jars /workspace/src/partie4/streaming_kafka.py
docker compose exec -T jupyter $submit --packages $kafka --jars $jars /workspace/src/partie4/streaming_kafka.py --once
```

### Partie 5 — Silver, fenêtres et Gold

Silver relit Kafka avec son propre checkpoint. Les fenêtres et Delta s'appuient sur les fichiers Silver. Attendre la fin de chaque commande.

```powershell
docker compose exec -T jupyter $submit --packages $kafka --jars $jars /workspace/src/partie5/pipeline_silver.py --once
docker compose exec -T jupyter $submit --jars $jars /workspace/src/partie5/fenetres.py
docker compose exec -T jupyter $submit --packages $delta --jars $jars /workspace/src/partie5/gold_delta.py
```

**Reprise facultative.** Après la fin de Silver, relever le nombre de clés et le dernier fichier numérique de `lake/checkpoints/partie5/silver/offsets/` correspondant à un lot validé dans `commits/`. Pendant l'arrêt, relancer le producteur borné de la partie 4 pendant environ deux minutes. Relever les offsets Kafka, puis relancer Silver avec la même commande et le même checkpoint. Comparer chaque partition, les entrées, les rejets et les clés nouvelles. Actualiser ensuite Bronze, les fenêtres et Gold si l'on veut inclure ces données dans toutes les couches.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic transactions
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --all-groups
```

Un affichage vide des groupes après arrêt est possible. Pour cette application, la progression est conservée dans les checkpoints Spark. La source Kafka doit encore contenir les offsets nécessaires. Conserver ensemble les checkpoints et les sorties correspondantes. Le sink console ne permet pas de dédupliquer un affichage rejoué.

### Partie 6 — graphes

Conserver le même instantané Silver pendant les quatre traitements. GraphX utilise les arêtes P2P agrégées et tous les comptes, y compris ceux de degré zéro. Le script Scala compare les degrés entrants, sortants et totaux aux exports GraphFrames.

```powershell
docker compose exec -T jupyter $submit --packages $gf --jars $jars /workspace/src/partie6/graphe_silver.py
docker compose exec -T jupyter $submit --packages $gf --jars $jars /workspace/src/partie6/motifs_graphframes.py
docker compose exec -T jupyter bash -c '/opt/spark/bin/spark-shell --master spark://spark-master:7077 --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --conf spark.executor.memory=768m --conf spark.cores.max=2 --conf spark.sql.shuffle.partitions=2 --conf spark.ui.showConsoleProgress=false --jars /workspace/jars/hadoop-aws-3.3.4.jar,/workspace/jars/aws-java-sdk-bundle-1.12.262.jar -i /workspace/src/partie6/analyse_graphx.scala < /dev/null'
docker compose exec -T jupyter $submit --jars $jars /workspace/src/partie6/restitution_graphes.py
Start-Process .\resultats\partie6\77_collecteur.svg
```

## Résultats du jalon 2

Les valeurs suivantes décrivent l'exécution du 19 décembre 2026. Le nombre de messages déjà présents, les horodatages, les doublons et les relances influencent les résultats. Un essai de 2 400 événements seul produit des volumes différents.

- Reprise Silver sur trois partitions de 5 415 / 5 133 / 5 112 à 6 256 / 5 911 / 5 893. Sur 2 400 événements, 47 doublons écartés, aucun rejet par watermark et 2 353 clés nouvelles. Total observé de 17 684 clés distinctes (tx_id, status).
- Graphe de 5 222 opérations COMPLETED brutes, 5 705 sommets et 7 042 arêtes. Les 2 859 comptes et 1 312 arêtes P2P donnent les mêmes degrés avec les deux outils. Calcul et mise en cache en 4,42 s avec GraphFrames et 1,594 s avec GraphX sur cet essai unique. Les coûts de préparation et les caches diffèrent.
- Appareil partagé par 12 comptes (seuil de 5), cycle dirigé de trois comptes et collecteur recevant 77 virements de 30 émetteurs pour 1 106 MAD (seuils de 20 virements et 10 émetteurs). Les trois scénarios injectés sont retrouvés sans autre alerte sur ces trois règles. Le seuil exploratoire de 25 comptes signale aussi la composante de 31 comptes du collecteur. Les quatre signaux recouvrent trois scénarios. L'absence de cas supplémentaire sur ces données ne mesure pas le taux de faux positifs en production.
- Dans la console MinIO, ouvrir le bucket privé `lake`. Sous `gold/`, consulter `kpi_city_10min/`, `graph_model/`, `graphframes/`, `graphx/` et `graph_analysis/`. Le dernier contient 5 583 lignes dans six partitions par type. Filtrer sur `alerte = true` pour isoler les signaux. Les chaînes et le PageRank sont des indicateurs structurels. Toute qualification de fraude nécessite une analyse complémentaire.

Les captures sont dans `captures/`. La visualisation locale se trouve dans `resultats/partie6/77_collecteur.svg`. Le répertoire `results/` contient les résultats batch du premier jalon.

## Arrêt et reprise
```powershell
docker compose stop
# Reprise ultérieure
docker compose start
```
Ne pas utiliser `docker compose down -v` : perte des volumes. Ne pas publier `.env`, les JAR, ou les fichiers synthétiques volumineux. L'accès HTTP local et les credentials de démonstration ne conviennent pas à la production.
