-- Sistema de vendas (PostgreSQL)

CREATE TABLE IF NOT EXISTS customers (
    customer_id              CHAR(32)     PRIMARY KEY,
    customer_unique_id       CHAR(32)     NOT NULL,
    customer_zip_code_prefix VARCHAR(5)   NOT NULL,
    customer_city            VARCHAR(50),
    customer_state           CHAR(2)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id                      CHAR(32)    PRIMARY KEY,
    customer_id                   CHAR(32)    NOT NULL REFERENCES customers (customer_id),
    order_status                  VARCHAR(20),
    order_purchase_timestamp      TIMESTAMP,
    order_approved_at             TIMESTAMP,
    order_delivered_carrier_date  TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP
);

CREATE TABLE IF NOT EXISTS order_items (
    order_id            CHAR(32)      NOT NULL REFERENCES orders (order_id),
    order_item_id       SMALLINT      NOT NULL,
    product_id          CHAR(32)      NOT NULL,
    seller_id           CHAR(32)      NOT NULL,
    shipping_limit_date TIMESTAMP,
    price               NUMERIC(10,2),
    freight_value       NUMERIC(10,2),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS order_payments (
    order_id             CHAR(32)      NOT NULL REFERENCES orders (order_id),
    payment_sequential   SMALLINT      NOT NULL,
    payment_type         VARCHAR(20),
    payment_installments SMALLINT,
    payment_value        NUMERIC(10,2),
    PRIMARY KEY (order_id, payment_sequential)
);

-- Sistema de logística (PostgreSQL)
CREATE TABLE IF NOT EXISTS geolocation (
    geolocation_zip_code_prefix VARCHAR(5)       NOT NULL,
    geolocation_lat             DOUBLE PRECISION,
    geolocation_lng             DOUBLE PRECISION,
    geolocation_city            VARCHAR(50),
    geolocation_state           CHAR(2)
);
