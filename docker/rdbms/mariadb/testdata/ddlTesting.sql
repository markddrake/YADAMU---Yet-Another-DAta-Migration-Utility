--
-- DDL replay fixture for MariaDB: database (schema) t_mrddl.
-- One of each object type that YADAMU replays from the source DDL: a sequence used as a column default, tables (auto increment with a
-- gap, stored and virtual generated columns, expression defaults, an invisible column, enum, set and JSON columns, comments, a
-- non-default collation, a partitioned table), primary keys, unique and secondary indexes (descending, on a virtual column, fulltext,
-- spatial, ignored), check constraints, foreign keys (composite, cascading, self referencing), views (a view on a view, a view that
-- calls a function), functions, procedures and triggers (BEFORE and AFTER, two on one event with FOLLOWS).
-- The routines and triggers are created without ANSI_QUOTES and use double quoted string literals, so replaying them must restore the
-- sql_mode they were created with. The AFTER INSERT trigger writes audit rows, and the BEFORE INSERT trigger overwrites a column, so
-- loading data into tables whose triggers are active changes the data.
-- Requires MariaDB 10.8 or later.
--
SET SESSION sql_mode = 'STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION';
DROP DATABASE IF EXISTS t_mrddl;
CREATE DATABASE t_mrddl DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE t_mrddl;

CREATE SEQUENCE invoice_seq START WITH 1000 INCREMENT BY 10 CACHE 0;

CREATE TABLE customers (
  customer_id   INT UNSIGNED NOT NULL AUTO_INCREMENT
 ,email         VARCHAR(255) NOT NULL
 ,full_name     VARCHAR(100) NOT NULL COMMENT 'Display name'
 ,country_code  CHAR(2)      NOT NULL DEFAULT 'GB'
 ,status        ENUM('active','suspended','closed') NOT NULL DEFAULT 'active'
 ,tags          SET('vip','trade','staff') NULL
 ,created_at    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
 ,signup_year   SMALLINT     NOT NULL DEFAULT (YEAR(CURRENT_DATE))
 ,email_domain  VARCHAR(255) AS (SUBSTRING_INDEX(email,'@',-1)) VIRTUAL
 ,internal_note VARCHAR(100) NULL INVISIBLE
 ,PRIMARY KEY (customer_id)
 ,UNIQUE KEY uk_customers_email (email)
 ,KEY ix_customers_country_created (country_code, created_at DESC)
 ,KEY ix_customers_domain (email_domain)
 ,CONSTRAINT ck_customers_country CHECK (country_code REGEXP '^[A-Z]{2}$')
) ENGINE=InnoDB COMMENT='Customers, with a gap in the auto increment values';

CREATE TABLE products (
  sku           VARCHAR(20)  NOT NULL COLLATE utf8mb4_bin
 ,name          VARCHAR(200) NOT NULL
 ,description   TEXT         NULL
 ,unit_price    DECIMAL(10,2) NOT NULL
 ,weight_kg     DECIMAL(8,3) NULL
 ,price_band    VARCHAR(10)  AS (CASE WHEN unit_price < 10 THEN 'low' WHEN unit_price < 100 THEN 'mid' ELSE 'high' END) STORED
 ,attributes    JSON         NULL
 ,PRIMARY KEY (sku)
 ,FULLTEXT KEY ft_products_text (name, description)
 ,KEY ix_products_band (price_band) IGNORED
 ,CONSTRAINT ck_products_price CHECK (unit_price >= 0)
) ENGINE=InnoDB;

CREATE TABLE orders (
  order_id      BIGINT       NOT NULL AUTO_INCREMENT
 ,customer_id   INT UNSIGNED NOT NULL
 ,order_date    DATE         NOT NULL
 ,status        VARCHAR(10)  NOT NULL DEFAULT 'new'
 ,total         DECIMAL(12,2) NOT NULL DEFAULT 0
 ,last_changed  VARCHAR(30)  NULL
 ,PRIMARY KEY (order_id)
 ,KEY ix_orders_customer (customer_id, order_date)
 ,CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers (customer_id) ON UPDATE CASCADE
 ,CONSTRAINT ck_orders_status CHECK (status IN ('new','paid','shipped','cancelled'))
) ENGINE=InnoDB AUTO_INCREMENT=5000;

CREATE TABLE order_lines (
  order_id      BIGINT       NOT NULL
 ,line_no       SMALLINT     NOT NULL
 ,sku           VARCHAR(20)  NOT NULL COLLATE utf8mb4_bin
 ,qty           INT          NOT NULL
 ,unit_price    DECIMAL(10,2) NOT NULL
 ,line_total    DECIMAL(12,2) AS (qty * unit_price) STORED
 ,PRIMARY KEY (order_id, line_no)
 ,KEY ix_order_lines_sku (sku)
 ,CONSTRAINT fk_order_lines_order FOREIGN KEY (order_id) REFERENCES orders (order_id) ON DELETE CASCADE
 ,CONSTRAINT fk_order_lines_product FOREIGN KEY (sku) REFERENCES products (sku)
 ,CONSTRAINT ck_order_lines_qty CHECK (qty > 0)
) ENGINE=InnoDB;

CREATE TABLE shipments (
  order_id      BIGINT       NOT NULL
 ,line_no       SMALLINT     NOT NULL
 ,shipped_on    DATE         NOT NULL
 ,PRIMARY KEY (order_id, line_no, shipped_on)
 ,CONSTRAINT fk_shipments_line FOREIGN KEY (order_id, line_no) REFERENCES order_lines (order_id, line_no) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE employees (
  employee_id   INT          NOT NULL
 ,name          VARCHAR(100) NOT NULL
 ,manager_id    INT          NULL
 ,PRIMARY KEY (employee_id)
 ,CONSTRAINT fk_employees_manager FOREIGN KEY (manager_id) REFERENCES employees (employee_id)
) ENGINE=InnoDB;

CREATE TABLE order_audit (
  audit_id      INT          NOT NULL AUTO_INCREMENT
 ,order_id      BIGINT       NOT NULL
 ,action        VARCHAR(10)  NOT NULL
 ,note          VARCHAR(100) NULL
 ,PRIMARY KEY (audit_id)
) ENGINE=InnoDB;

CREATE TABLE invoices (
  invoice_no    BIGINT       NOT NULL DEFAULT (NEXT VALUE FOR invoice_seq)
 ,order_id      BIGINT       NOT NULL
 ,amount        DECIMAL(12,2) NOT NULL
 ,PRIMARY KEY (invoice_no)
) ENGINE=InnoDB;

CREATE TABLE stores (
  store_id      INT          NOT NULL
 ,name          VARCHAR(50)  CHARACTER SET latin1 COLLATE latin1_swedish_ci NOT NULL
 ,location      POINT        REF_SYSTEM_ID=4326 NOT NULL
 ,PRIMARY KEY (store_id)
 ,SPATIAL KEY sx_stores_location (location)
) ENGINE=InnoDB;

CREATE TABLE OrderHistory (
  order_id      BIGINT       NOT NULL
 ,order_year    SMALLINT     NOT NULL
 ,total         DECIMAL(12,2) NOT NULL
 ,PRIMARY KEY (order_id, order_year)
) ENGINE=InnoDB
PARTITION BY RANGE (order_year) (
  PARTITION p2024 VALUES LESS THAN (2025)
 ,PARTITION p2025 VALUES LESS THAN (2026)
 ,PARTITION pmax  VALUES LESS THAN MAXVALUE
);

DELIMITER $$

CREATE FUNCTION order_value_band(p_total DECIMAL(12,2)) RETURNS VARCHAR(10) DETERMINISTIC NO SQL
BEGIN
  -- Double quoted literals: valid only without ANSI_QUOTES.
  IF p_total >= 100 THEN
    RETURN "large";
  END IF;
  RETURN "small";
END$$

CREATE PROCEDURE close_customer(IN p_customer_id INT UNSIGNED, OUT p_orders INT)
  MODIFIES SQL DATA
  COMMENT 'Closes a customer and cancels their new orders'
BEGIN
  UPDATE customers SET status = "closed" WHERE customer_id = p_customer_id;
  UPDATE orders SET status = "cancelled" WHERE customer_id = p_customer_id AND status = "new";
  SELECT COUNT(*) INTO p_orders FROM orders WHERE customer_id = p_customer_id;
END$$

CREATE TRIGGER trg_orders_ai AFTER INSERT ON orders FOR EACH ROW
BEGIN
  INSERT INTO order_audit (order_id, action, note) VALUES (NEW.order_id, "insert", CONCAT("total ", NEW.total));
END$$

CREATE TRIGGER trg_orders_bi BEFORE INSERT ON orders FOR EACH ROW
BEGIN
  SET NEW.last_changed = "trigger";
END$$

CREATE TRIGGER trg_orders_bi_status BEFORE INSERT ON orders FOR EACH ROW FOLLOWS trg_orders_bi
BEGIN
  IF NEW.status IS NULL OR NEW.status = "" THEN
    SET NEW.status = "new";
  END IF;
END$$

CREATE TRIGGER trg_order_lines_bu BEFORE UPDATE ON order_lines FOR EACH ROW
BEGIN
  IF NEW.qty <> OLD.qty THEN
    INSERT INTO order_audit (order_id, action, note) VALUES (NEW.order_id, "update", CONCAT("line ", NEW.line_no));
  END IF;
END$$

DELIMITER ;

CREATE VIEW v_order_totals AS
  SELECT o.order_id, o.customer_id, SUM(l.line_total) AS lines_total, COUNT(*) AS line_count
    FROM orders o JOIN order_lines l ON l.order_id = o.order_id
   GROUP BY o.order_id, o.customer_id;

CREATE VIEW v_customer_orders AS
  SELECT c.customer_id, c.full_name, t.order_id, t.lines_total, order_value_band(t.lines_total) AS band
    FROM customers c JOIN v_order_totals t ON t.customer_id = c.customer_id;

CREATE ALGORITHM=MERGE SQL SECURITY INVOKER VIEW v_active_customers AS
  SELECT customer_id, email, full_name FROM customers WHERE status = 'active'
  WITH CHECK OPTION;

INSERT INTO customers (customer_id, email, full_name, country_code, status, tags, created_at, signup_year, internal_note) VALUES
  (1, 'ann@example.com',   'Ann Lee',     'GB', 'active',    'vip',       '2025-01-05 10:00:00.125', 2025, 'first')
 ,(2, 'bob@example.org',   'Bob Smith',   'US', 'active',    'trade,vip', '2025-02-11 09:30:00.000', 2025, NULL)
 ,(3, 'cy@example.net',    'Cy Young',    'FR', 'suspended', NULL,        '2025-03-20 14:15:30.500', 2024, NULL)
 ,(7, 'dee@example.com',   'Dee Brown',   'GB', 'active',    'staff',     '2025-06-01 08:00:00.000', 2025, 'gap before')
 ,(8, 'ed@example.com',    'Ed Green',    'DE', 'closed',    NULL,        '2025-07-15 16:45:00.000', 2025, NULL);
-- Leave the auto increment counter above the highest value.
INSERT INTO customers (customer_id, email, full_name) VALUES (20, 'tmp@example.com', 'Temporary');
DELETE FROM customers WHERE customer_id = 20;

INSERT INTO products (sku, name, description, unit_price, weight_kg, attributes) VALUES
  ('A-100', 'Widget',      'A small widget',            4.50,  0.200, '{"colour": "red", "sizes": ["S","M"]}')
 ,('a-100', 'Widget (lc)', 'Case sensitive key',        5.00,  0.210, NULL)
 ,('B-200', 'Gadget',      'A useful gadget',          49.99,  1.500, '{"colour": "blue"}')
 ,('C-300', 'Machine',     NULL,                      999.00, 85.000, '{"warranty": 3}');

INSERT INTO orders (customer_id, order_date, status, total) VALUES
  (1, '2025-01-10', 'paid',    54.49)
 ,(2, '2025-02-12', 'shipped', 999.00)
 ,(1, '2025-03-01', 'new',     9.00);
INSERT INTO orders (order_id, customer_id, order_date, status, total) VALUES (6000, 7, '2025-06-02', 'paid', 0);
DELETE FROM orders WHERE order_id = 6000;
INSERT INTO orders (customer_id, order_date, status, total) VALUES (7, '2025-06-03', 'cancelled', 4.50);

INSERT INTO order_lines (order_id, line_no, sku, qty, unit_price) VALUES
  (5000, 1, 'A-100', 1,   4.50)
 ,(5000, 2, 'B-200', 1,  49.99)
 ,(5001, 1, 'C-300', 1, 999.00)
 ,(5002, 1, 'a-100', 2,   4.50)
 ,(6001, 1, 'A-100', 1,   4.50);
UPDATE order_lines SET qty = 3 WHERE order_id = 5000 AND line_no = 1;

INSERT INTO shipments (order_id, line_no, shipped_on) VALUES
  (5000, 1, '2025-01-11'), (5000, 2, '2025-01-12'), (5001, 1, '2025-02-13');

INSERT INTO employees (employee_id, name, manager_id) VALUES
  (1, 'Chief', NULL), (2, 'Manager', 1), (3, 'Engineer', 2), (4, 'Analyst', 2);

-- The invoice numbers come from the sequence, which is left part way through its range.
INSERT INTO invoices (order_id, amount) VALUES (5000, 54.49), (5001, 999.00), (6001, 4.50);

-- Coordinates that a double holds exactly, so they survive a round trip through another database.
INSERT INTO stores (store_id, name, location) VALUES
  (1, 'Göteborg', ST_GeomFromText('POINT(57.6875 11.96875)', 4326))
 ,(2, 'London',   ST_GeomFromText('POINT(51.5 -0.125)', 4326));

INSERT INTO OrderHistory (order_id, order_year, total) VALUES
  (100, 2024, 10.00), (101, 2025, 20.00), (102, 2026, 30.00);
