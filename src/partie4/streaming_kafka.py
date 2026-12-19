"""SahlPay P4. Flux Kafka, archive brute JSONL et trois vues console."""
import argparse, time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

credentials = {}
for line in Path('/workspace/.env').read_text(encoding='utf-8-sig').splitlines():
    if line.strip() and not line.strip().startswith('#'):
        key, sep, value = line.partition('=')
        if sep:
            credentials[key.strip()] = value.strip().strip('"').strip("'")

spark = (SparkSession.builder
    .appName('SahlPay_Jalon2_Partie4_Kafka')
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

tx_schema = T.StructType([
    T.StructField('tx_id', T.StringType()),
    T.StructField('type', T.StringType()),
    T.StructField('payer_wallet', T.StringType()),
    T.StructField('payee_id', T.StringType()),
    T.StructField('device_id', T.StringType()),
    T.StructField('city', T.StringType()),
    T.StructField('channel', T.StringType()),
    T.StructField('status', T.StringType()),
    T.StructField('amount_mad', T.DecimalType(12, 2)),
    T.StructField('event_time', T.TimestampType()),
])

parser = argparse.ArgumentParser()
parser.add_argument('--once', action='store_true', help='Traiter le stock Kafka puis quitter')
parser.add_argument('--expected', type=int, help='Vérifier le nombre total de lignes Bronze avec --once')
args = parser.parse_args()
bronze = 's3a://lake/bronze/transactions_raw'
checks = 's3a://lake/checkpoints/partie4'

# Chaque requête a ses propres offsets. earliest sert seulement au premier lancement.
source = (spark.readStream.format('kafka')
          .option('kafka.bootstrap.servers', 'kafka:19092')
          .option('subscribe', 'transactions')
          .option('startingOffsets', 'earliest')
          .option('failOnDataLoss', 'true').load())
raw = source.selectExpr('partition', 'offset', 'CAST(value AS STRING) AS value')
events = raw.select(F.from_json('value', tx_schema).alias('e')).select('e.*')
counts = events.groupBy('city', 'status').count()
# Le watermark agit sur le calcul fenêtré. Les compteurs cumulatifs gardent tout.
windows = (events.withWatermark('event_time', '10 minutes')
           .groupBy(F.window('event_time', '1 minute'), 'city').count())
queries = []


def start(df, name, mode, rows=5):
    writer = (df.writeStream.queryName(name).outputMode(mode)
              .option('checkpointLocation', f'{checks}/{name}'))
    if name == 'bronze':
        # Chaque ligne est exactement la chaîne JSON reçue, sans enveloppe value.
        writer = writer.format('text').option('path', bronze)
    else:
        writer = writer.format('console').option('truncate', False).option('numRows', rows)
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime='10 seconds')
    queries.append(writer.start())


try:
    start(raw.select('value'), 'bronze', 'append')
    start(raw, 'brut', 'append', 3)
    start(counts, 'ville_statut', 'complete', 50)
    start(windows, 'fenetres', 'update', 10)
    reported = {}
    while True:
        active = False
        for query in queries:
            if query.exception() is not None:
                raise query.exception()
            active |= query.isActive
            for p in query.recentProgress:
                if p['batchId'] <= reported.get(query.name, -1):
                    continue
                reported[query.name] = p['batchId']
                dropped = sum(x.get('numRowsDroppedByWatermark', 0) for x in p['stateOperators'])
                print(f"[{query.name}] batch={p['batchId']} entrees={p['numInputRows']} "
                      f"fin={p['sources'][0]['endOffset']} duree_ms={p['durationMs'].get('triggerExecution')} "
                      f"debit={p['processedRowsPerSecond']:.2f}/s "
                      f"watermark={p.get('eventTime', {}).get('watermark')} rejet_watermark={dropped}", flush=True)
        if not active:
            break
        time.sleep(2)
    if args.once:
        saved = spark.read.text(bronze)
        n = saved.count()
        print(f'BRONZE lignes relues = {n}', flush=True)
        if args.expected is not None and n != args.expected:
            raise ValueError(f'Bronze contient {n} lignes, attendu {args.expected}')
except KeyboardInterrupt:
    print('Arret du streaming')
finally:
    for query in queries:
        if query.isActive:
            query.stop()
    spark.stop()
