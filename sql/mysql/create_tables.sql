-- Sistema de catálogo (MySQL)

CREATE TABLE IF NOT EXISTS products (
    product_id                 CHAR(32)    PRIMARY KEY,
    product_category_name      VARCHAR(60),
    product_name_lenght        INT,
    product_description_lenght INT,
    product_photos_qty         INT,
    product_weight_g           INT,
    product_length_cm          INT,
    product_height_cm          INT,
    product_width_cm           INT
);

CREATE TABLE IF NOT EXISTS sellers (
    seller_id              CHAR(32)    PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(5)  NOT NULL,
    seller_city            VARCHAR(50),
    seller_state           CHAR(2)
);

CREATE TABLE IF NOT EXISTS product_category_name_translation (
    product_category_name         VARCHAR(60) PRIMARY KEY,
    product_category_name_english VARCHAR(60)
);
