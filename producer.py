"""SahlPay: generateur synthetique batch et Kafka (non fourni par le professeur).
Usage: python producer.py --mode file --n 50000
"""
import argparse
import json
import random
import time
from uuid import uuid4
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = {
    'Rabat': (34.0209, -6.8416), 'Casablanca': (33.5731, -7.5898),
    'Tanger': (35.7595, -5.8340), 'Fes': (34.0331, -5.0003),
    'Marrakech': (31.6295, -7.9811), 'Agadir': (30.4278, -9.5981),
    'Kenitra': (34.2610, -6.5802), 'Meknes': (33.8935, -5.5473),
    'Oujda': (34.6814, -1.9086), 'Tetouan': (35.5889, -5.3626),
}
CATEGORIES = ['epicerie', 'carburant', 'telecom', 'restauration', 'pharmacie', 'e-commerce']
START = datetime(2026, 11, 15, 8, tzinfo=timezone.utc)


def write_jsonl(path, rows):
    with path.open('w', encoding='utf-8', newline='\n') as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + '\n')


def generate(n, seed, output):
    if n < 200:
        raise ValueError('Utiliser au moins 200 evenements pour inclure les scenarios.')
    rng = random.Random(seed)
    if output is not None:
        output.mkdir(parents=True, exist_ok=True)
    merchants = []
    for i in range(1, 301):
        city = list(CITIES)[(i-1) % len(CITIES)]
        lat, lon = CITIES[city]
        cat = CATEGORIES[(i-1)//len(CITIES) % len(CATEGORIES)]
        merchants.append({'merchant_id':f'M-{i:03d}', 'name':f'{cat.title()} {i:03d}', 'city':city,
                          'category':cat, 'latitude':round(lat+rng.uniform(-.025,.025),6),
                          'longitude':round(lon+rng.uniform(-.025,.025),6)})
    if output is not None:
        write_jsonl(output/'merchants.json', merchants)
    duplicates = round(n*.02)
    base_count = n-duplicates
    events = []
    tx_num = 0
    truth = {'source':'synthetic fallback, not official professor files', 'seed':seed,
             'shared_device':{'device_id':'D-INJECT-SHARED','wallets':[]},
             'cycle':{'wallets':['W-CYCLE-A','W-CYCLE-B','W-CYCLE-C'],'tx_ids':[]},
             'collector':{'wallet':'W-COLLECTOR','tx_ids':[]}}

    def add_tx(payer, payee, typ, device, city, amount, statuses):
        nonlocal tx_num
        tx_num += 1
        txid = f'TX-{tx_num:08d}'
        common = {'tx_id':txid, 'type':typ, 'payer_wallet':payer, 'payee_id':payee,
                  'device_id':device, 'city':city, 'channel':'QR' if typ=='P2M' else 'APP',
                  'amount_mad':round(amount,2)}
        for status in statuses:
            t = START + timedelta(seconds=len(events)/20)
            events.append({**common, 'status':status, 'event_time':t.isoformat().replace('+00:00','Z')})
        return txid

    completed = ['INITIATED','AUTHORIZED','COMPLETED']
    for i in range(12):
        w=f'W-SHARED-{i:02d}'
        truth['shared_device']['wallets'].append(w)
        m=merchants[i]
        add_tx(w,m['merchant_id'],'P2M','D-INJECT-SHARED',m['city'],100+i,completed)
    for a,b in [('A','B'),('B','C'),('C','A')]:
        truth['cycle']['tx_ids'].append(add_tx(f'W-CYCLE-{a}',f'W-CYCLE-{b}','P2P',f'D-CYCLE-{a}','Rabat',500,completed))
    for i in range(30):
        truth['collector']['tx_ids'].append(add_tx(f'W-SENDER-{i:02d}','W-COLLECTOR','P2P',f'D-SENDER-{i:02d}','Rabat',10+i%10,completed))
    while len(events)<base_count:
        payer=f'W-{rng.randint(1,3500):05d}'
        typ=rng.choices(['P2M','P2P'],[.7,.3])[0]
        if typ=='P2M':
            merchant=rng.choice(merchants)
            payee,city=merchant['merchant_id'],merchant['city']
        else:
            payee=f'W-{rng.randint(1,3500):05d}'
            while payee==payer: payee=f'W-{rng.randint(1,3500):05d}'
            city=rng.choice(list(CITIES))
        states=rng.choices([completed,['INITIATED','REJECTED'],['INITIATED','AUTHORIZED','REJECTED'],completed+['REVERSED']], [84,9,5,2])[0]
        amount=round(rng.uniform(5,3500),2)
        # The final transaction may be incomplete at the end of the observation window.
        add_tx(payer,payee,typ,f'D-{payer[2:]}',city,amount,states[:base_count-len(events)])
    # Simulate delivery order separately from event time: selected events arrive late.
    late_indices=set(rng.sample(range(len(events)), round(n*.05)))
    if output is None:
        return events, late_indices, set(rng.sample(range(len(events)), duplicates))
    deliveries=[]
    for i,row in enumerate(events):
        delay=rng.uniform(60,900) if i in late_indices else 0
        deliveries.append((i/20+delay,i,row))
    for j,i in enumerate(rng.sample(range(len(events)),duplicates)):
        arrival,_,row=deliveries[i]
        deliveries.append((arrival+rng.uniform(.01,3),len(events)+j,row.copy()))
    deliveries.sort(key=lambda x:(x[0],x[1]))
    rows=[r for _,_,r in deliveries]
    write_jsonl(output/'transactions_history.jsonl',rows)
    truth.update({'event_count':len(rows),'unique_event_keys':len(events),'duplicate_events':duplicates,
                  'late_original_events':len(late_indices),'merchant_count':len(merchants)})
    (output/'synthetic_truth.json').write_text(json.dumps(truth,indent=2,ensure_ascii=False)+'\n',encoding='utf-8')
    assert len(rows)==n and len(merchants)==300
    assert len({(r['tx_id'],r['status']) for r in rows})==base_count
    print(f'Evenements : {len(rows)} | commerçants : {len(merchants)}')
    print(f'Doublons ajoutes : {duplicates} | evenements originaux retardes : {len(late_indices)}')
    print(f'Fichiers generes dans : {output.resolve()}')


def stream_events(seed):
    """Renouvelle les lots en mémoire. Les dates représentent le temps UTC réel."""
    run = uuid4().hex[:12]
    batch = 0
    while True:
        events, late, copies = generate(50000, seed + batch, None)
        rng = random.Random(seed + batch)
        for i, event in enumerate(events):
            # Simuler un événement ancien reçu maintenant, sans bloquer le flux.
            delay = rng.randint(60, 900) if i in late else 0
            timestamp = datetime.now(timezone.utc) - timedelta(seconds=delay)
            row = dict(event, tx_id=f"{event['tx_id']}-{run}-{batch}",
                       event_time=timestamp.isoformat(timespec='milliseconds').replace('+00:00', 'Z'))
            yield row
            if i in copies:
                yield row
        batch += 1


def publish(client, topic, seed, rate, limit):
    confirmed = 0
    errors = []
    sent = 0

    def report(error, message):
        nonlocal confirmed
        if error:
            errors.append(str(error))
            return
        confirmed += 1
        if confirmed <= 3 or confirmed % 100 == 0:
            print(f"Confirmes={confirmed} partition={message.partition()} offset={message.offset()}", flush=True)

    try:
        next_send = time.monotonic()
        for row in stream_events(seed):
            time.sleep(max(0, next_send - time.monotonic()))
            client.poll(0)
            if errors:
                break
            client.produce(topic, key=row['tx_id'].encode(), value=json.dumps(row).encode(),
                           on_delivery=report)
            sent += 1
            if sent == limit:
                break
            next_send = max(next_send + 1/rate, time.monotonic())
    except KeyboardInterrupt:
        print("Arret demande.")
    finally:
        remaining = client.flush(20)
        print(f"Envoyes={sent} Confirmes={confirmed} Erreurs={len(errors)} En attente={remaining}")
    if errors or remaining or confirmed != sent:
        raise SystemExit(errors[0] if errors else "Livraison incomplete, verifier Kafka.")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=['file', 'kafka'], default='file')
    parser.add_argument('--n', type=int, help="Fichier : 50000 par defaut. Kafka : sans limite par defaut.")
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--output-dir', type=Path, default=Path('.'))
    parser.add_argument('--bootstrap-servers', default='localhost:9092')
    parser.add_argument('--topic', default='transactions')
    parser.add_argument('--rate', type=int, default=20)
    args = parser.parse_args()
    if args.rate <= 0 or (args.n is not None and args.n <= 0):
        parser.error("--rate et --n doivent etre positifs")
    if args.mode == 'file':
        generate(args.n or 50000, args.seed, args.output_dir)
    else:
        from confluent_kafka import Producer
        client = Producer({'bootstrap.servers': args.bootstrap_servers,
                           'broker.address.family': 'v4',
                           'enable.idempotence': True,
                           'message.timeout.ms': 15000,
                           'allow.auto.create.topics': False})
        print(f"Kafka {args.bootstrap_servers} / {args.topic} / cible {args.rate} evenements/s")
        publish(client, args.topic, args.seed, args.rate, args.n)
