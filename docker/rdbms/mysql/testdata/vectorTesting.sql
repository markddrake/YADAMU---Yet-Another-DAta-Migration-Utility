--
-- Vector test fixture for MySQL: database (schema) t_myvector. Requires MySQL 9.0 or later: every statement is an executable comment
-- (/*!90000 ... */), so nothing is installed on older versions.
-- VECTOR_TYPES: values that need all 9 significant digits of a float32, adjacent float32 values that the 6 digit text of VECTOR_TO_STRING cannot
-- tell apart, the largest finite float32 values, the smallest normal and subnormal float32 values, a vector with fewer values than its dimension
-- (VECTOR(N) holds up to N values), a vector with the default dimension, and nulls. STRING_TO_VECTOR rejects subnormal values, so the extremes are
-- written as their float32 bytes, little endian.
-- WIDEST_VECTOR: a vector of the largest dimension, 16383, whose elements need 9 significant digits.
-- EMBEDDINGS and SUMMARIES: embedding sized and small vectors of pseudo random values. MySQL Community has no vector index.
-- MySQL stores -0 as -0, but a copy through JSON writes it as 0, so the fixture has no -0.
--
/*!90000 DROP DATABASE IF EXISTS t_myvector */;
/*!90000 CREATE DATABASE t_myvector DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */;
/*!90000 USE t_myvector */;

/*!90000 CREATE TABLE vector_types (
  id            INT NOT NULL PRIMARY KEY
 ,small_col     VECTOR(3)
 ,adjacent_col  VECTOR(4)
 ,extremes_col  VECTOR(4)
 ,short_col     VECTOR(8)
 ,default_col   VECTOR
) */;

-- extremes_col: [3.4028235e38, -1.17549435e-38, 1.4e-45, 0], [-3.4028235e38, -1e-30, 3.39999849e-40, 0] and [1.17549421e-38, -5.87747175e-39, 9.8090893e-45, 2.5].
/*!90000 INSERT INTO vector_types VALUES
  (1, STRING_TO_VECTOR('[0.1,0.2,0.3]'), STRING_TO_VECTOR('[1023.99993896484375,1023.9998779296875,1000.00006103515625,1000.0001220703125]'), x'FFFF7F7F000080800100000000000000', STRING_TO_VECTOR('[1,2]'), STRING_TO_VECTOR('[1,2,3,4,5]'))
 ,(2, STRING_TO_VECTOR('[0.333333343,0.666666687,16777216]'), STRING_TO_VECTOR('[16777215,16777214,0.100000001,-0.100000001]'), x'FFFF7FFF6042A28DC8B3030000000000', STRING_TO_VECTOR('[0.333333343,0.666666687,0.111111112,0.222222224,0.444444448,0.555555582,0.777777791,0.888888896]'), STRING_TO_VECTOR('[-0.5]'))
 ,(3, NULL, NULL, NULL, NULL, NULL)
 ,(4, NULL, NULL, x'FFFF7F00000040800700000000002040', NULL, NULL) */;

/*!90000 CREATE TABLE widest_vector (
  id            INT NOT NULL PRIMARY KEY
 ,widest_col    VECTOR(16383)
) */;

/*!90000 SET SESSION group_concat_max_len = 4194304, cte_max_recursion_depth = 20000 */;

-- Element j is j / 7, so most elements need 9 significant digits.
/*!90000 INSERT INTO widest_vector WITH RECURSIVE d (seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM d WHERE seq < 16383) SELECT 1, STRING_TO_VECTOR(CONCAT('[',GROUP_CONCAT(CAST(seq / 7e0 AS DOUBLE) ORDER BY seq SEPARATOR ','),']')) FROM d */;

/*!90000 CREATE TABLE embeddings (
  id            INT NOT NULL PRIMARY KEY
 ,embedding     VECTOR(1536) NOT NULL
) */;

/*!90000 CREATE TABLE summaries (
  id            INT NOT NULL PRIMARY KEY
 ,label         VARCHAR(20) NOT NULL
 ,summary       VECTOR(8) NOT NULL
) */;

-- RAND(seed) is repeatable, so every installation holds the same values.
/*!90000 INSERT INTO embeddings WITH RECURSIVE e (seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM e WHERE seq < 100), d (seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM d WHERE seq < 1536) SELECT e.seq, STRING_TO_VECTOR(CONCAT('[',GROUP_CONCAT(CAST((RAND(e.seq * 10000 + d.seq) - 0.5) * e.seq AS DOUBLE) ORDER BY d.seq SEPARATOR ','),']')) FROM e CROSS JOIN d GROUP BY e.seq */;

/*!90000 INSERT INTO summaries WITH RECURSIVE e (seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM e WHERE seq < 100), d (seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM d WHERE seq < 8) SELECT e.seq, CONCAT('summary ',e.seq), STRING_TO_VECTOR(CONCAT('[',GROUP_CONCAT(CAST((RAND(e.seq * 100 + d.seq) - 0.5) * e.seq AS DOUBLE) ORDER BY d.seq SEPARATOR ','),']')) FROM e CROSS JOIN d GROUP BY e.seq */;

/*!90000 SELECT id, VECTOR_TO_STRING(small_col), VECTOR_TO_STRING(adjacent_col), HEX(extremes_col), VECTOR_DIM(short_col), VECTOR_DIM(default_col) FROM vector_types ORDER BY id */;
/*!90000 SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 't_myvector' AND DATA_TYPE = 'vector' ORDER BY TABLE_NAME, ORDINAL_POSITION */;
