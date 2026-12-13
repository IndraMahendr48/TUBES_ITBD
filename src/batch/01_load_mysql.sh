#!/usr/bin/env bash
# Memuat dataset Olist ke MySQL lalu merekonsiliasi jumlah baris dengan CSV.
# Jalankan dari folder miniproject di Mac:   bash src/batch/01_load_mysql.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

echo "[1/4] Hitung record CSV (acuan rekonsiliasi)"
python3 src/batch/00_count_csv.py > /dev/null

echo "[2/4] Buat skema & LOAD DATA (8 tabel) ke MySQL (database ecommerce)"
docker exec -i mysql mysql -uroot -proot < src/batch/01_schema_load.sql
docker exec mysql mysql -uroot -proot -e \
  "GRANT ALL PRIVILEGES ON ecommerce.* TO 'praktikan'@'%'; FLUSH PRIVILEGES;"

echo "[3/4] Muat order_reviews via Python csv.reader (menangani komentar multi-baris)"
docker exec -i -u praktikan master python3 - <<'EOF'
import csv, pymysql

conn = pymysql.connect(host="mysql", user="praktikan", password="praktikan",
                       database="ecommerce", charset="utf8mb4")
cur = conn.cursor()
sql = """INSERT INTO order_reviews
         (review_id, order_id, review_score, review_comment_title,
          review_comment_message, review_creation_date, review_answer_timestamp)
         VALUES (%s,%s,%s,%s,%s,%s,%s)"""
batch = []
with open("/home/praktikan/miniproject/data/olist/olist_order_reviews_dataset.csv",
          newline="", encoding="utf-8-sig") as fh:
    r = csv.reader(fh)
    next(r)
    for row in r:
        batch.append((
            row[0], row[1], int(row[2]) if row[2] else None,
            row[3] or None, row[4] or None,
            row[5] or None, row[6] or None,
        ))
        if len(batch) >= 5000:
            cur.executemany(sql, batch)
            batch.clear()
    if batch:
        cur.executemany(sql, batch)
conn.commit()
cur.close()
conn.close()
print("order_reviews selesai dimuat.")
EOF

echo "[4/4] Rekonsiliasi CSV vs MySQL"
python3 - <<'EOF'
import json, subprocess
exp = json.load(open("data/olist/_expected_counts.json"))
ok = True
print(f"{'tabel':<22}{'CSV':>10}{'MySQL':>10}  status")
for t, n in exp.items():
    got = int(subprocess.check_output(
        ["docker", "exec", "mysql", "mysql", "-uroot", "-proot", "-N", "-e",
         f"SELECT COUNT(*) FROM ecommerce.{t}"], stderr=subprocess.DEVNULL).strip())
    st = "OK" if got == n else "MISMATCH"
    ok &= got == n
    print(f"{t:<22}{n:>10}{got:>10}  {st}")
print("SEMUA COCOK" if ok else "ADA SELISIH!")
raise SystemExit(0 if ok else 1)
EOF
