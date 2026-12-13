"""
Fase 1 (Streaming Ingestion): Generator transaksi e-commerce -> Kafka.
Menghasilkan event transaksi mirip skema Olist ke topic `ecommerce_transactions`,
dengan sengaja menyisipkan:
  - Data kotor (~3%): null customer_id, null category, atau price <= 0
    (untuk menguji pembersihan & tabel rejected/ di Fase 2)
  - Anomali/fraud (~5%): harga ekstrem (outlier), jumlah beli besar (qty_spike),
    dan burst transaksi cepat dari 1 customer (rapid_burst)
  - Label ground-truth `is_injected_anomaly` & `anomaly_type` untuk menghitung
    precision/recall deteksi anomali di Fase 2.

Jalankan dari container master:
    python3 /home/praktikan/miniproject/src/streaming/01_producer_transactions.py --count 1000
"""
import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

CATEGORIES = {
    "health_beauty": (45.0, 220.0),
    "watches_gifts": (80.0, 450.0),
    "bed_bath_table": (50.0, 260.0),
    "sports_leisure": (40.0, 300.0),
    "computers_accessories": (60.0, 500.0),
    "furniture_decor": (70.0, 420.0),
    "housewares": (35.0, 200.0),
    "telephony": (50.0, 350.0),
    "auto": (60.0, 380.0),
    "toys": (30.0, 180.0),
}
STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "PE"]
PAYMENTS = ["credit_card", "boleto", "voucher", "debit_card"]


def make_normal_event(rng, cust_pool, now_iso):
    cat = rng.choice(list(CATEGORIES.keys()))
    lo, hi = CATEGORIES[cat]
    price = round(rng.uniform(lo, hi), 2)
    qty = rng.choices([1, 2, 3], weights=[0.75, 0.2, 0.05])[0]
    return {
        "event_id": uuid.uuid4().hex,
        "event_timestamp": now_iso,
        "customer_id": rng.choice(cust_pool),
        "product_category": cat,
        "customer_state": rng.choice(STATES),
        "payment_type": rng.choices(PAYMENTS, weights=[0.72, 0.19, 0.06, 0.03])[0],
        "quantity": qty,
        "price": price,
        "freight_value": round(rng.uniform(8.0, 45.0), 2),
        "is_injected_anomaly": False,
        "anomaly_type": "normal",
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="ecommerce_transactions")
    ap.add_argument("--count", type=int, default=1000)
    ap.add_argument("--delay", type=float, default=0.002)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--log", default="/home/praktikan/miniproject/data/streaming_sent_log.jsonl")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    cust_pool = [f"cust_{i:05d}" for i in range(1, 301)]

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: (k or "null").encode("utf-8"),
        acks="all",
    )

    stats = {"sent": 0, "normal": 0, "dirty": 0, "anomaly": 0}
    i = 0
    while i < args.count:
        now_iso = datetime.now(timezone.utc).isoformat()
        roll = rng.random()

        # 1. Rapid burst anomaly (~1.5% trigger -> 6 events dari 1 customer)
        if roll < 0.012 and i + 6 <= args.count:
            burst_cust = f"cust_burst_{rng.randint(1, 20):02d}"
            for _ in range(6):
                ev = make_normal_event(rng, cust_pool, datetime.now(timezone.utc).isoformat())
                ev["customer_id"] = burst_cust
                ev["is_injected_anomaly"] = True
                ev["anomaly_type"] = "rapid_burst"
                producer.send(args.topic, key=ev["customer_id"], value=ev)
                stats["sent"] += 1
                stats["anomaly"] += 1
                i += 1
            continue

        ev = make_normal_event(rng, cust_pool, now_iso)

        # 2. Data kotor (~3%)
        if roll < 0.042:
            kind = rng.choice(["null_customer", "null_category", "negative_price"])
            if kind == "null_customer":
                ev["customer_id"] = None
            elif kind == "null_category":
                ev["product_category"] = None
            else:
                ev["price"] = round(-rng.uniform(10.0, 200.0), 2)
            ev["anomaly_type"] = f"dirty_{kind}"
            stats["dirty"] += 1
        # 3. High value outlier (~2.5%)
        elif roll < 0.067:
            ev["price"] = round(ev["price"] * rng.uniform(15.0, 35.0), 2)
            ev["is_injected_anomaly"] = True
            ev["anomaly_type"] = "high_value_outlier"
            stats["anomaly"] += 1
        # 4. Quantity spike (~1.5%)
        elif roll < 0.082:
            ev["quantity"] = rng.randint(20, 50)
            ev["is_injected_anomaly"] = True
            ev["anomaly_type"] = "qty_spike"
            stats["anomaly"] += 1
        else:
            stats["normal"] += 1

        producer.send(args.topic, key=ev["customer_id"], value=ev)
        stats["sent"] += 1
        i += 1
        if args.delay > 0:
            time.sleep(args.delay)

    producer.flush()
    producer.close()

    record = {"timestamp": datetime.now(timezone.utc).isoformat(), "topic": args.topic, **stats}
    os.makedirs(os.path.dirname(args.log), exist_ok=True)
    with open(args.log, "a") as fh:
        fh.write(json.dumps(record) + "\n")
    print(f"Producer selesai: {json.dumps(record)}")


if __name__ == "__main__":
    main()
