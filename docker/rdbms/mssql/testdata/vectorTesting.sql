--
-- Vector test fixture for SQL Server: database YADAMU_VECTOR, schema t_msvector. Requires SQL Server 2025 or later; nothing is installed on older versions.
-- VECTOR_TYPES: float32 and float16 columns, with values at the extremes of each base type, values that need all 9 significant digits of a float32,
-- adjacent float32 values that the 8 digit text form of a vector cannot tell apart, a column of the largest float32 dimension (1998), and nulls.
-- EMBEDDINGS: embedding sized float32 vectors and float16 summaries of random values, each with a DiskANN vector index.
-- float16 vectors and vector indexes need the database scoped configuration PREVIEW_FEATURES. A table with a vector index is read only, so the indexes
-- are created after the rows are loaded.
--
set nocount on
set quoted_identifier on
set ansi_nulls on
go
if cast(serverproperty('ProductMajorVersion') as int) < 17
begin
  print 'YADAMU_VECTOR requires SQL Server 2025 or later. Skipped.'
  set noexec on
end
go
if db_id('YADAMU_VECTOR') is not null
begin
  alter database YADAMU_VECTOR set single_user with rollback immediate;
  drop database YADAMU_VECTOR;
end
go
create database YADAMU_VECTOR
go
use YADAMU_VECTOR
go
alter database scoped configuration set preview_features = on
go
create schema t_msvector
go
create table t_msvector.vector_types (
  id                         int primary key
 ,float32_col                vector(3)
 ,float16_col                vector(3, float16)
 ,adjacent_col               vector(4)
 ,widest_col                 vector(1998)
)
go
insert into t_msvector.vector_types (id, float32_col, float16_col, adjacent_col) values
  (1, '[0.1,0.2,0.3]', '[0.1,0.2,0.3]', '[1023.99993896484375,1023.9998779296875,1000.00006103515625,1000.0001220703125]')
  -- Extremes: largest, smallest normal and smallest subnormal float32 and float16 values
, (2, '[3.40282347E+38,-1.17549435E-38,1.40129846E-45]', '[65504,-6.103515625E-05,5.9604644775390625E-08]', '[-3.40282347E+38,1.17549435E-38,-1.40129846E-45,0]')
  -- Values that need all 9 significant digits of a float32, and float16 values with every significant digit
, (3, '[0.333333343,0.666666687,16777216]', '[0.333251953125,2050,-0.0009765625]', '[16777215,16777214,0.100000001,-0.100000001]')
, (4, NULL, NULL, NULL)
go
-- The widest float32 vector: element j is j / 7, so most elements need 9 significant digits.
with n as (select top (1998) row_number() over (order by (select null)) j from sys.all_objects a cross join sys.all_objects b)
update t_msvector.vector_types
   set widest_col = cast((select concat('[', string_agg(cast(convert(varchar(30), cast(n.j / 7.0e0 as real), 3) as varchar(max)), ',') within group (order by n.j), ']') from n) as vector(1998))
 where id = 1
go
create table t_msvector.embeddings (
  id                         int primary key
 ,embedding                  vector(1536)
)
go
create table t_msvector.summaries (
  id                         int primary key
 ,summary                    vector(8, float16)
)
go
declare @SEED float = rand(1536)
declare @I int = 1
declare @J int
declare @EMBEDDING varchar(max)
declare @SUMMARY varchar(max)
while @I <= 100
begin
  set @EMBEDDING = '['
  set @J = 1
  while @J <= 1536
  begin
    set @EMBEDDING = @EMBEDDING + case when @J > 1 then ',' else '' end + convert(varchar(30), cast((rand() - 0.5) * @I as real), 3)
    set @J = @J + 1
  end
  set @SUMMARY = '['
  set @J = 1
  while @J <= 8
  begin
    set @SUMMARY = @SUMMARY + case when @J > 1 then ',' else '' end + convert(varchar(30), cast((rand() - 0.5) * @I as real), 3)
    set @J = @J + 1
  end
  insert into t_msvector.embeddings values (@I, cast(@EMBEDDING + ']' as vector(1536)))
  insert into t_msvector.summaries values (@I, cast(@SUMMARY + ']' as vector(8, float16)))
  set @I = @I + 1
end
go
create vector index embeddings_diskann on t_msvector.embeddings (embedding) with (metric = 'cosine', type = 'diskann')
go
create vector index summaries_diskann on t_msvector.summaries (summary) with (metric = 'euclidean', type = 'diskann')
go
select id, cast(float32_col as varchar(max)) float32_col, cast(float16_col as varchar(max)) float16_col, cast(adjacent_col as varchar(max)) adjacent_col from t_msvector.vector_types order by id
go
select object_name(object_id) table_name, name, vector_index_type, distance_metric from sys.vector_indexes order by name
go
set noexec off
go
