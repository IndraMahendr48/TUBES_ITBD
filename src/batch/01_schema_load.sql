-- ===========================================================================
-- 01_schema_load.sql  |  Memuat dataset Olist (Kaggle) ke MySQL (database: ecommerce)
-- Dijalankan otomatis oleh src/batch/01_load_mysql.sh
--
-- Catatan desain:
--  * Setiap tabel besar diberi kolom surrogate `row_id` (BIGINT AUTO_INCREMENT).
--    Kolom ini dipakai sebagai partitionColumn saat ingestion PySpark JDBC,
--    sehingga pembacaan bisa paralel (id asli Olist berupa string hash).
--  * String kosong pada CSV diubah menjadi NULL (NULLIF) agar null-handling
--    di Spark (Fase 2) bekerja dengan benar.
--  * File CSV dibaca server-side dari /data/olist (di-mount read-only).
-- ===========================================================================
SET NAMES utf8mb4;
CREATE DATABASE IF NOT EXISTS ecommerce CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE ecommerce;

DROP TABLE IF EXISTS order_reviews, order_payments, order_items, orders,
                     products, sellers, customers, geolocation, category_translation;

-- ---------------------------------------------------------------- customers
CREATE TABLE customers (
  row_id                    BIGINT AUTO_INCREMENT PRIMARY KEY,
  customer_id               CHAR(32) NOT NULL UNIQUE,
  customer_unique_id        CHAR(32) NOT NULL,
  customer_zip_code_prefix  CHAR(5),
  customer_city             VARCHAR(64),
  customer_state            CHAR(2),
  INDEX (customer_unique_id)
);
LOAD DATA INFILE '/data/olist/olist_customers_dataset.csv' INTO TABLE customers
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\n' IGNORE 1 LINES
  (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state);

-- ---------------------------------------------------------------- sellers
CREATE TABLE sellers (
  row_id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
  seller_id               CHAR(32) NOT NULL UNIQUE,
  seller_zip_code_prefix  CHAR(5),
  seller_city             VARCHAR(64),
  seller_state            CHAR(2)
);
LOAD DATA INFILE '/data/olist/olist_sellers_dataset.csv' INTO TABLE sellers
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\n' IGNORE 1 LINES
  (seller_id, seller_zip_code_prefix, seller_city, seller_state);

-- ---------------------------------------------------------------- products
CREATE TABLE products (
  row_id                      BIGINT AUTO_INCREMENT PRIMARY KEY,
  product_id                  CHAR(32) NOT NULL UNIQUE,
  product_category_name       VARCHAR(64),
  product_name_length         INT,
  product_description_length  INT,
  product_photos_qty          INT,
  product_weight_g            INT,
  product_length_cm           INT,
  product_height_cm           INT,
  product_width_cm            INT
);
LOAD DATA INFILE '/data/olist/olist_products_dataset.csv' INTO TABLE products
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\n' IGNORE 1 LINES
  (product_id, @cat, @nl, @dl, @pq, @w, @l, @h, @wd)
  SET product_category_name      = NULLIF(@cat, ''),
      product_name_length        = NULLIF(@nl, ''),
      product_description_length = NULLIF(@dl, ''),
      product_photos_qty         = NULLIF(@pq, ''),
      product_weight_g           = NULLIF(@w, ''),
      product_length_cm          = NULLIF(@l, ''),
      product_height_cm          = NULLIF(@h, ''),
      product_width_cm           = NULLIF(@wd, '');

-- ---------------------------------------------------------------- category_translation
CREATE TABLE category_translation (
  product_category_name          VARCHAR(64) PRIMARY KEY,
  product_category_name_english  VARCHAR(64)
);
LOAD DATA INFILE '/data/olist/product_category_name_translation.csv' INTO TABLE category_translation
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\r\n' IGNORE 1 LINES
  (product_category_name, product_category_name_english);

-- ---------------------------------------------------------------- orders
CREATE TABLE orders (
  row_id                         BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_id                       CHAR(32) NOT NULL UNIQUE,
  customer_id                    CHAR(32) NOT NULL,
  order_status                   VARCHAR(16),
  order_purchase_timestamp       DATETIME,
  order_approved_at              DATETIME NULL,
  order_delivered_carrier_date   DATETIME NULL,
  order_delivered_customer_date  DATETIME NULL,
  order_estimated_delivery_date  DATETIME NULL,
  INDEX (customer_id),
  INDEX (order_purchase_timestamp)
);
LOAD DATA INFILE '/data/olist/olist_orders_dataset.csv' INTO TABLE orders
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\n' IGNORE 1 LINES
  (order_id, customer_id, order_status, @pt, @ap, @dc, @dd, @ed)
  SET order_purchase_timestamp      = NULLIF(@pt, ''),
      order_approved_at             = NULLIF(@ap, ''),
      order_delivered_carrier_date  = NULLIF(@dc, ''),
      order_delivered_customer_date = NULLIF(@dd, ''),
      order_estimated_delivery_date = NULLIF(@ed, '');

-- ---------------------------------------------------------------- order_items
CREATE TABLE order_items (
  row_id               BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_id             CHAR(32) NOT NULL,
  order_item_id        INT NOT NULL,
  product_id           CHAR(32) NOT NULL,
  seller_id            CHAR(32) NOT NULL,
  shipping_limit_date  DATETIME,
  price                DECIMAL(10,2),
  freight_value        DECIMAL(10,2),
  UNIQUE (order_id, order_item_id),
  INDEX (product_id), INDEX (seller_id)
);
LOAD DATA INFILE '/data/olist/olist_order_items_dataset.csv' INTO TABLE order_items
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\n' IGNORE 1 LINES
  (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value);

-- ---------------------------------------------------------------- order_payments
CREATE TABLE order_payments (
  row_id                BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_id              CHAR(32) NOT NULL,
  payment_sequential    INT,
  payment_type          VARCHAR(16),
  payment_installments  INT,
  payment_value         DECIMAL(10,2),
  INDEX (order_id)
);
LOAD DATA INFILE '/data/olist/olist_order_payments_dataset.csv' INTO TABLE order_payments
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\n' IGNORE 1 LINES
  (order_id, payment_sequential, payment_type, payment_installments, payment_value);

-- ---------------------------------------------------------------- order_reviews
-- review_id TIDAK unik di dataset asli (satu review bisa untuk beberapa order),
-- jadi tidak dijadikan primary key. File ini memakai CRLF + komentar multi-baris.
CREATE TABLE order_reviews (
  row_id                   BIGINT AUTO_INCREMENT PRIMARY KEY,
  review_id                CHAR(32) NOT NULL,
  order_id                 CHAR(32) NOT NULL,
  review_score             TINYINT,
  review_comment_title     VARCHAR(255) NULL,
  review_comment_message   TEXT NULL,
  review_creation_date     DATETIME,
  review_answer_timestamp  DATETIME,
  INDEX (order_id), INDEX (review_id)
);
-- order_reviews dimuat via Python csv.reader di 01_load_mysql.sh karena komentar
-- mengandung newline/kutip di dalam field CSV yang tidak didukung LOAD DATA INFILE.

-- ---------------------------------------------------------------- geolocation (1 juta baris)
CREATE TABLE geolocation (
  row_id                       BIGINT AUTO_INCREMENT PRIMARY KEY,
  geolocation_zip_code_prefix  CHAR(5),
  geolocation_lat              DOUBLE,
  geolocation_lng              DOUBLE,
  geolocation_city             VARCHAR(64),
  geolocation_state            CHAR(2),
  INDEX (geolocation_zip_code_prefix)
);
LOAD DATA INFILE '/data/olist/olist_geolocation_dataset.csv' INTO TABLE geolocation
  CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
  LINES TERMINATED BY '\n' IGNORE 1 LINES
  (geolocation_zip_code_prefix, geolocation_lat, geolocation_lng, geolocation_city, geolocation_state);
