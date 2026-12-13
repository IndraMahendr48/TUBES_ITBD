"""
Hitung jumlah record setiap CSV Olist dengan parser CSV yang benar
(menangani field ber-kutip & komentar multi-baris). Hasilnya disimpan sebagai
acuan rekonsiliasi: MySQL == CSV, lalu HDFS raw == MySQL, dan seterusnya.

Jalankan:  python3 src/batch/00_count_csv.py
Output  :  data/olist/_expected_counts.json
"""
import csv, glob, json, os

BASE = os.path.join(os.path.dirname(__file__), "..", "..", "data", "olist")
TABLE = {
    "olist_customers_dataset.csv": "customers",
    "olist_sellers_dataset.csv": "sellers",
    "olist_products_dataset.csv": "products",
    "product_category_name_translation.csv": "category_translation",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_geolocation_dataset.csv": "geolocation",
}
counts = {}
for path in sorted(glob.glob(os.path.join(BASE, "*.csv"))):
    name = os.path.basename(path)
    with open(path, newline="", encoding="utf-8-sig") as fh:
        counts[TABLE[name]] = sum(1 for _ in csv.reader(fh)) - 1  # minus header
out = os.path.join(BASE, "_expected_counts.json")
json.dump(counts, open(out, "w"), indent=2)
print(json.dumps(counts, indent=2))
