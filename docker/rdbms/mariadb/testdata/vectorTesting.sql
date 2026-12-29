--
-- Vector test fixture for MariaDB: database (schema) t_mrvector. Requires MariaDB 11.7 or later: every statement is an executable comment
-- (/*M!110700 ... */), so nothing is installed on older versions.
-- VECTOR_TYPES: values that need all 9 significant digits of a float32, adjacent float32 values that the 6 digit text of VEC_ToText cannot tell
-- apart, the largest values MariaDB accepts (it rejects a vector whose sum of squares is not a finite float32, so one value can be just under 2^64),
-- the smallest normal and subnormal float32 values, and nulls.
-- WIDEST_VECTOR: a vector of 16000 dimensions, close to the largest that fits in a row, whose elements need 9 significant digits.
-- EMBEDDINGS and SUMMARIES: embedding sized and small vectors of pseudo random values, each with a vector index (MHNSW), with and without options.
-- MariaDB stores -0 as -0, but a copy through JSON writes it as 0, so the fixture has no -0.
--
/*M!110700 DROP DATABASE IF EXISTS t_mrvector */;
/*M!110700 CREATE DATABASE t_mrvector DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci */;
/*M!110700 USE t_mrvector */;

/*M!110700 CREATE TABLE vector_types (
  id            INT NOT NULL PRIMARY KEY
 ,small_col     VECTOR(3)
 ,adjacent_col  VECTOR(4)
 ,extremes_col  VECTOR(4)
) */;

/*M!110700 INSERT INTO vector_types VALUES
  (1, VEC_FromText('[0.1,0.2,0.3]'), VEC_FromText('[1023.99993896484375,1023.9998779296875,1000.00006103515625,1000.0001220703125]'), VEC_FromText('[18446742974197923840,-1.1754943508222875e-38,1.401298464324817e-45,0]'))
 ,(2, VEC_FromText('[0.333333343,0.666666687,16777216]'), VEC_FromText('[16777215,16777214,0.100000001,-0.100000001]'), VEC_FromText('[-18446742974197923840,-1e-30,3.4e-40,0]'))
 ,(3, NULL, NULL, NULL)
 ,(4, NULL, NULL, VEC_FromText('[1e19,-1e19,1e19,-1e18]')) */;

/*M!110700 CREATE TABLE widest_vector (
  id            INT NOT NULL PRIMARY KEY
 ,widest_col    VECTOR(16000)
) */;

/*M!110700 SET SESSION group_concat_max_len = 4194304 */;

-- Element j is j / 7, so most elements need 9 significant digits.
/*M!110700 INSERT INTO widest_vector SELECT 1, VEC_FromText(CONCAT('[',GROUP_CONCAT(CAST(seq / 7e0 AS DOUBLE) ORDER BY seq SEPARATOR ','),']')) FROM seq_1_to_16000 */;

/*M!110700 CREATE TABLE embeddings (
  id            INT NOT NULL PRIMARY KEY
 ,embedding     VECTOR(1536) NOT NULL
 ,VECTOR INDEX embeddings_cosine (embedding) M=16 DISTANCE=cosine
) */;

/*M!110700 CREATE TABLE summaries (
  id            INT NOT NULL PRIMARY KEY
 ,label         VARCHAR(20) NOT NULL
 ,summary       VECTOR(8) NOT NULL
 ,VECTOR KEY (summary)
) */;

-- RAND(seed) is repeatable, so every installation holds the same values.
/*M!110700 INSERT INTO embeddings SELECT e.seq, VEC_FromText(CONCAT('[',GROUP_CONCAT(CAST((RAND(e.seq * 10000 + d.seq) - 0.5) * e.seq AS DOUBLE) ORDER BY d.seq SEPARATOR ','),']')) FROM seq_1_to_100 e CROSS JOIN seq_1_to_1536 d GROUP BY e.seq */;

/*M!110700 INSERT INTO summaries SELECT e.seq, CONCAT('summary ',e.seq), VEC_FromText(CONCAT('[',GROUP_CONCAT(CAST((RAND(e.seq * 100 + d.seq) - 0.5) * e.seq AS DOUBLE) ORDER BY d.seq SEPARATOR ','),']')) FROM seq_1_to_100 e CROSS JOIN seq_1_to_8 d GROUP BY e.seq */;

/*M!110700 SELECT id, VEC_ToText(small_col), VEC_ToText(adjacent_col), VEC_ToText(extremes_col) FROM vector_types ORDER BY id */;
/*M!110700 SELECT TABLE_NAME, INDEX_NAME, COLUMN_NAME, INDEX_TYPE FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 't_mrvector' AND INDEX_TYPE = 'VECTOR' ORDER BY TABLE_NAME */;
