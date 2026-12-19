"""SahlPay P5 : Kafka vers Silver Parquet. --once utilise AvailableNow."""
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
    .appName('SahlPay_Jalon2_Partie5_Silver')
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
parser.add_argument('--once', action='store_true', help='Traiter les données disponibles puis vérifier Silver')
args = parser.parse_args()
silver = 's3a://lake/silver/transactions_clean'
checkpoint = 's3a://lake/checkpoints/partie5/silver'
reference = 's3a://lake/bronze/reference/merchants.json'


def prepare(source):
    # Conserver la provenance Kafka pour les contrôles de reprise.
    events = source.selectExpr("partition AS kafka_partition", "offset AS kafka_offset",
                               "CAST(value AS STRING) AS value").select(
        'kafka_partition', 'kafka_offset', F.from_json('value', tx_schema).alias('e')
    ).select('kafka_partition', 'kafka_offset', 'e.*')
    valid = events.na.drop().filter(
        (F.col('amount_mad') > 0) &
        F.col('status').isin('INITIATED','AUTHORIZED','COMPLETED','REJECTED','REVERSED') &
        F.col('type').isin('P2M','P2P') & F.col('channel').isin('QR','APP','USSD') &
        (F.length(F.trim('city')) > 0) & (F.length(F.trim('tx_id')) > 0)
    )
    # Clé exigée au §3.5.2. Le watermark filtre les retards, mais event_time
    # ne fait pas partie de la clé : l'état des clés peut croître au fil du temps.
    unique = valid.withWatermark('event_time','10 minutes').dropDuplicates(['tx_id','status'])
    merchants = spark.read.schema(
        'merchant_id STRING, name STRING, city STRING, category STRING, latitude DOUBLE, longitude DOUBLE'
    ).json(reference).selectExpr('merchant_id','name AS merchant_name','city AS merchant_city',
                                 'category','latitude','longitude')
    info = merchants.agg(F.count('*'), F.countDistinct('merchant_id')).first()
    if tuple(info) != (300,300):
        raise ValueError(f'Referentiel attendu : 300 commercants distincts. Recu : {info}')
    # Jointure gauche pour garder aussi tous les transferts P2P.
    joined = unique.join(F.broadcast(merchants),
                         (unique.type == 'P2M') & (unique.payee_id == merchants.merchant_id), 'left')
    return (joined.withColumn('date', F.to_date('event_time'))
            .withColumn('amount_band', F.when(F.col('amount_mad') < 50,'micro')
                        .when(F.col('amount_mad') <= 2000,'standard').otherwise('eleve')))


def verify():
    df = spark.read.parquet(silver).cache()
    try:
        n, keys, offsets = df.agg(F.count('*'), F.countDistinct('tx_id','status'),
                                  F.countDistinct('kafka_partition','kafka_offset')).first()
        missing = df.filter("type='P2M' AND merchant_id IS NULL").count()
        print(f'CONTROLE SILVER | lignes={n} cles_distinctes={keys} doublons_restants={n-keys} '
              f'positions_Kafka_distinctes={offsets} P2M_sans_commercant={missing}', flush=True)
        df.groupBy('type','amount_band').count().orderBy('type','amount_band').show()
        print('ENRICHISSEMENT P2M ET P2P')
        sample = df.filter("status='COMPLETED'").select(
            'type','payee_id','merchant_name','category','amount_mad','amount_band','city','date')
        sample.filter("type='P2M'").limit(5).unionByName(
            sample.filter("type='P2P'").limit(3)).show(8,False)
        if not n or n != keys or n != offsets or missing:
            raise ValueError('Echec des controles Silver')
        print('SILVER OK', flush=True)
    finally:
        df.unpersist()


def run(source):
    writer = (prepare(source).writeStream.queryName('silver').format('parquet')
              .outputMode('append').partitionBy('city','date')
              .option('path',silver).option('checkpointLocation',checkpoint))
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime='15 seconds')
    query = writer.start()
    last = -1
    try:
        while True:
            done = query.awaitTermination(2)
            for p in query.recentProgress:
                if p['batchId'] <= last or not p['numInputRows']:
                    continue
                last = p['batchId']
                state = p['stateOperators'][0]
                duplicates = state.get('customMetrics',{}).get('numDroppedDuplicateRows','indisponible')
                print(f"[silver] batch={last} entrees={p['numInputRows']} "
                      f"doublons_ecartes={duplicates} rejet_watermark={state['numRowsDroppedByWatermark']} "
                      f"nouvelles_cles={state['numRowsUpdated']} watermark={p.get('eventTime',{}).get('watermark')}",
                      flush=True)
                print('Offsets fin :', p['sources'][0]['endOffset'], flush=True)
            if done:
                break
    finally:
        if query.isActive:
            query.stop()
    if args.once:
        verify()


try:
    source = (spark.readStream.format('kafka')
              .option('kafka.bootstrap.servers','kafka:19092').option('subscribe','transactions')
              .option('startingOffsets','earliest').option('failOnDataLoss','true').load())
    run(source)
finally:
    spark.stop()
