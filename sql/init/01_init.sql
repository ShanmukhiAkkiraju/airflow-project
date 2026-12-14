-- Creates databases, grants for the app user, and the landing `raw` tables.
-- Raw tables are intentionally all VARCHAR so messy source data loads without
-- failing on type errors. Type-casting and validation happen in PySpark.

CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS clean;
CREATE DATABASE IF NOT EXISTS analytics;

GRANT ALL PRIVILEGES ON raw.*       TO 'retail'@'%';
GRANT ALL PRIVILEGES ON clean.*     TO 'retail'@'%';
GRANT ALL PRIVILEGES ON analytics.* TO 'retail'@'%';
FLUSH PRIVILEGES;

-- ---------------------------------------------------------------------------
-- RAW LANDING ZONE (strings only, append/replace-friendly)
-- ---------------------------------------------------------------------------
USE raw;

CREATE TABLE IF NOT EXISTS customers (
    customer_id  VARCHAR(64),
    first_name   VARCHAR(128),
    last_name    VARCHAR(128),
    email        VARCHAR(255),
    city         VARCHAR(128),
    state        VARCHAR(64),
    signup_date  VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS products (
    product_id    VARCHAR(64),
    product_name  VARCHAR(255),
    category      VARCHAR(128),
    unit_price    VARCHAR(32),
    cost          VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id    VARCHAR(64),
    customer_id VARCHAR(64),
    order_date  VARCHAR(32),
    status      VARCHAR(64),
    channel     VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id VARCHAR(64),
    order_id      VARCHAR(64),
    product_id    VARCHAR(64),
    quantity      VARCHAR(32),
    unit_price    VARCHAR(32)
);

-- ---------------------------------------------------------------------------
-- CLEAN ZONE (typed). The Spark job writes here with overwrite+truncate, so
-- these definitions mainly let dbt run before the first Spark execution.
-- ---------------------------------------------------------------------------
USE clean;

CREATE TABLE IF NOT EXISTS customers (
    customer_id VARCHAR(64),
    first_name  VARCHAR(128),
    last_name   VARCHAR(128),
    email       VARCHAR(255),
    city        VARCHAR(128),
    state       VARCHAR(64),
    signup_date DATE
);

CREATE TABLE IF NOT EXISTS products (
    product_id   VARCHAR(64),
    product_name VARCHAR(255),
    category     VARCHAR(128),
    unit_price   DECIMAL(12, 2),
    cost         DECIMAL(12, 2)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id    VARCHAR(64),
    customer_id VARCHAR(64),
    order_date  DATE,
    status      VARCHAR(64),
    channel     VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id VARCHAR(64),
    order_id      VARCHAR(64),
    product_id    VARCHAR(64),
    quantity      INT,
    unit_price    DECIMAL(12, 2),
    line_total    DECIMAL(14, 2)
);
