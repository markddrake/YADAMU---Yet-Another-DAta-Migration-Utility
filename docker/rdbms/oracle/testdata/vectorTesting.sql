--
-- Oracle VECTOR test schema T_ORAVECTOR. Requires Oracle 23ai (23.4) or later.
--
-- One column per format (FLOAT32, FLOAT64, INT8, BINARY), dense and sparse, plus flexible dimension and format columns, with values at the
-- extremes of each format. The HNSW index needs a vector pool (vector_memory_size > 0, see setup/configure_vector_memory.sql).
--
-- Flexible format columns hold FLOAT64 values: a copy through JSON loads a flexible format as FLOAT64, since the JSON form does not carry the format.
--
-- Nothing to install before 23ai, which has no VECTOR type.
--
whenever sqlerror exit success
begin
  if (DBMS_DB_VERSION.VERSION < 23) then
    RAISE_APPLICATION_ERROR(-20000,'T_ORAVECTOR requires Oracle 23ai or later. Skipped.');
  end if;
end;
/
whenever sqlerror exit failure rollback
--
declare
  V_COUNT NUMBER;
begin
  select count(*) into V_COUNT from ALL_USERS where USERNAME = 'T_ORAVECTOR';
  if (V_COUNT > 0) then
    execute immediate 'drop user T_ORAVECTOR cascade';
  end if;
end;
/
create user T_ORAVECTOR identified by oracle default tablespace USERS quota unlimited on USERS
/
create table T_ORAVECTOR.VECTOR_TYPES (
  ID                         NUMBER(4) primary key
 ,FLOAT32_COL                VECTOR(3,FLOAT32)
 ,FLOAT64_COL                VECTOR(3,FLOAT64)
 ,INT8_COL                   VECTOR(3,INT8)
 ,BINARY_COL                 VECTOR(16,BINARY)
 ,SPARSE_FLOAT32_COL         VECTOR(5,FLOAT32,SPARSE)
 ,SPARSE_FLOAT64_COL         VECTOR(5,FLOAT64,SPARSE)
 ,SPARSE_INT8_COL            VECTOR(5,INT8,SPARSE)
 ,FLEXIBLE_COL               VECTOR(*,*)
 ,FLEXIBLE_DIMENSION_COL     VECTOR(*,FLOAT32)
 ,FLEXIBLE_FORMAT_COL        VECTOR(4,*)
)
/
insert into T_ORAVECTOR.VECTOR_TYPES values (
  1
 ,TO_VECTOR('[0.1,0.2,0.3]',3,FLOAT32)
 ,TO_VECTOR('[0.1,0.2,0.3]',3,FLOAT64)
 ,TO_VECTOR('[1,2,3]',3,INT8)
 ,TO_VECTOR('[177,3]',16,BINARY)
 ,TO_VECTOR('[5,[0,2],[0.1,0.2]]',5,FLOAT32,SPARSE)
 ,TO_VECTOR('[5,[1,4],[0.1,0.2]]',5,FLOAT64,SPARSE)
 ,TO_VECTOR('[5,[0,4],[-1,1]]',5,INT8,SPARSE)
 ,TO_VECTOR('[1,2,3,4,5]',*,FLOAT64)
 ,TO_VECTOR('[0.5]',*,FLOAT32)
 ,TO_VECTOR('[1,2,3,4]',4,FLOAT64)
)
/
-- Extremes: largest and smallest normal float32, a subnormal float32, the extremes of float64 and int8, and all bits set or clear
insert into T_ORAVECTOR.VECTOR_TYPES values (
  2
 ,TO_VECTOR('[3.40282347E+038,-1.17549435E-038,1.40129846E-045]',3,FLOAT32)
 ,TO_VECTOR('[1.7976931348623157E+308,-2.2250738585072014E-308,4.9E-324]',3,FLOAT64)
 ,TO_VECTOR('[-128,127,0]',3,INT8)
 ,TO_VECTOR('[255,0]',16,BINARY)
 ,TO_VECTOR('[5,[],[]]',5,FLOAT32,SPARSE)
 ,TO_VECTOR('[5,[0,1,2,3,4],[1.7976931348623157E+308,-1,0.5,-0.25,4.9E-324]]',5,FLOAT64,SPARSE)
 ,TO_VECTOR('[5,[2],[-128]]',5,INT8,SPARSE)
 ,TO_VECTOR('[-0.000001]',*,FLOAT64)
 ,TO_VECTOR('[-0.000001,1,2,3,4,5,6,7]',*,FLOAT32)
 ,TO_VECTOR('[1.7976931348623157E+308,0,0,-1]',4,FLOAT64)
)
/
-- Values that need all 9 (float32) or 17 (float64) significant digits to round trip
insert into T_ORAVECTOR.VECTOR_TYPES values (
  3
 ,TO_VECTOR('[0.333333343,0.666666687,16777217]',3,FLOAT32)
 ,TO_VECTOR('[0.1,0.33333333333333331,9007199254740993]',3,FLOAT64)
 ,TO_VECTOR('[-1,0,1]',3,INT8)
 ,TO_VECTOR('[1,128]',16,BINARY)
 ,TO_VECTOR('[5,[4],[-0.333333343]]',5,FLOAT32,SPARSE)
 ,TO_VECTOR('[5,[3],[0.33333333333333331]]',5,FLOAT64,SPARSE)
 ,TO_VECTOR('[5,[0,1,2,3,4],[127,-128,1,-1,0]]',5,INT8,SPARSE)
 ,TO_VECTOR('[0.33333333333333331,0.1]',*,FLOAT64)
 ,TO_VECTOR('[1.17549435E-038,0.1]',*,FLOAT32)
 ,TO_VECTOR('[0.33333333333333331,0.1,0.2,0.3]',4,FLOAT64)
)
/
insert into T_ORAVECTOR.VECTOR_TYPES (ID) values (4)
/
--
-- Embedding sized vectors of random values, with an IVF and an HNSW index.
--
create table T_ORAVECTOR.EMBEDDINGS (
  ID                         NUMBER(4) primary key
 ,EMBEDDING                  VECTOR(1536,FLOAT32)
 ,SUMMARY                    VECTOR(8,FLOAT32)
)
/
declare
  V_EMBEDDING CLOB;
  V_SUMMARY   VARCHAR2(4000);
begin
  DBMS_RANDOM.SEED(1536);
  for i in 1 .. 100 loop
    V_EMBEDDING := '[';
    for j in 1 .. 1536 loop
      V_EMBEDDING := V_EMBEDDING || case when j > 1 then ',' end || TO_CHAR(CAST((DBMS_RANDOM.VALUE - 0.5) * i as BINARY_FLOAT),'TM9');
    end loop;
    V_EMBEDDING := V_EMBEDDING || ']';
    V_SUMMARY := '[';
    for j in 1 .. 8 loop
      V_SUMMARY := V_SUMMARY || case when j > 1 then ',' end || TO_CHAR(CAST((DBMS_RANDOM.VALUE - 0.5) * i as BINARY_FLOAT),'TM9');
    end loop;
    V_SUMMARY := V_SUMMARY || ']';
    insert into T_ORAVECTOR.EMBEDDINGS values (i, TO_VECTOR(V_EMBEDDING,1536,FLOAT32), TO_VECTOR(V_SUMMARY,8,FLOAT32));
  end loop;
  commit;
end;
/
create vector index T_ORAVECTOR.EMBEDDINGS_IVF_IDX on T_ORAVECTOR.EMBEDDINGS (EMBEDDING) organization neighbor partitions distance cosine with target accuracy 90
/
create vector index T_ORAVECTOR.EMBEDDINGS_HNSW_IDX on T_ORAVECTOR.EMBEDDINGS (SUMMARY) organization inmemory neighbor graph distance euclidean with target accuracy 95
/
select ID, FROM_VECTOR(FLOAT32_COL) FLOAT32_COL, FROM_VECTOR(SPARSE_FLOAT32_COL) SPARSE_FLOAT32_COL, FROM_VECTOR(BINARY_COL) BINARY_COL from T_ORAVECTOR.VECTOR_TYPES order by ID
/
select INDEX_NAME, INDEX_TYPE, INDEX_SUBTYPE from ALL_INDEXES where OWNER = 'T_ORAVECTOR' order by INDEX_NAME
/
exit
