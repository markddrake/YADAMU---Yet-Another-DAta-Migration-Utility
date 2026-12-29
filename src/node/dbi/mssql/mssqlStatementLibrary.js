
import YadamuConstants from '../../lib/yadamuConstants.js';

/*
**
** Markers on the DDL statements that must be deferred until the data has been loaded. They are SQL comments, so the DDL remains valid SQL.
**
*/

const _POST_DATA_MARKER = '/* YADAMU:POST_DATA */ '
const _DATA_MARKER      = '/* YADAMU:DATA */ '


class MsSQLStatementLibrary {

  static get SQL_SYSTEM_INFORMATION()         { return _SQL_SYSTEM_INFORMATION }
  static get SQL_GET_DDL_STATEMENTS()         { return _SQL_GET_DDL_STATEMENTS }
  static get POST_DATA_MARKER()               { return _POST_DATA_MARKER }
  static get DATA_MARKER()                    { return _DATA_MARKER }
  static get SQL_TARGET_TABLE_RESTRICTIONS()  { return _SQL_TARGET_TABLE_RESTRICTIONS }
  static get SQL_ENABLED_CONSTRAINTS()        { return _SQL_ENABLED_CONSTRAINTS }
  static get SQL_VECTOR_INDEXES()             { return _SQL_VECTOR_INDEXES }
  static get SQL_CREATE_SAVE_POINT()          { return _SQL_CREATE_SAVE_POINT }  
  static get SQL_RESTORE_SAVE_POINT()         { return _SQL_RESTORE_SAVE_POINT }
  
  // The DDL query for a given server version: SQL Server 2025 (17) adds vector columns, vector indexes and preview features.
  
  static getDDLStatements(databaseVersion) {
    return databaseVersion >= 17 ? _SQL_GET_DDL_STATEMENTS.replace('/*%%VECTOR_COLUMN_TYPE%%*/',_VECTOR_COLUMN_TYPE).replace('/*%%PREVIEW_FEATURES%%*/',_PREVIEW_FEATURES).replace('/*%%VECTOR_INDEXES%%*/',_VECTOR_INDEXES) : _SQL_GET_DDL_STATEMENTS
  }
  
  /*
  **
  ** The driver has no vector type, so SQL Server sends a vector as text, with 8 significant digits, which does not identify every float32 value. Each element is
  ** read instead as the dot product of the vector with a basis vector, a float printed with 17 significant digits (style 3), which is exact for float32 and float16.
  ** The select list of a vector column refers to a table variable of basis vectors, @YADAMU_VECTOR_<dimensions>_<base type>. These are its declarations.
  ** A dot product of zeros is +0, so -0 is read as 0.
  **
  */
  
  static vectorBasis(sqlStatement) {
    const digits = `(values (0),(0),(0),(0),(0),(0),(0),(0),(0),(0))`
    return [...new Set(sqlStatement.match(/@YADAMU_VECTOR_\d+_float(?:16|32)\b/g) || [])].map((name) => {
      const [dimensions,baseType] = name.split('_').slice(-2)
      const vectorType = `vector(${dimensions}${baseType === 'float32' ? '' : `,${baseType}`})`
      return `declare ${name} table (i int primary key, u ${vectorType}); insert into ${name} select n.i, cast(concat('[',replicate(cast('0,' as varchar(max)),n.i-1),'1',replicate(cast(',0' as varchar(max)),${dimensions}-n.i),']') as ${vectorType}) from (select top (${dimensions}) row_number() over (order by (select null)) i from ${digits} a(x) cross join ${digits} b(x) cross join ${digits} c(x) cross join ${digits} d(x)) n;`
    }).join(' ')
  }

  get SQL_SCHEMA_INFORMATION() {
     this._SQL_SCHEMA_INFORMATION = this._SQL_SCHEMA_INFORMATION || (() => { 
       // SQL Server 2025 (17) or later: the dimensions and base type of a vector column come from sys.columns. Its size constraint is [dimensions] for float32 and [dimensions,"float16"].
       const vectorColumns = this.dbi.DATABASE_VERSION >= 17
       const vectorSize = vectorColumns ? `when "DATA_TYPE" = 'vector' then
                                      concat(sc."vector_dimensions", iif(sc."vector_base_type_desc" = 'float32', '', concat(',"', sc."vector_base_type_desc" collate database_default, '"')))
                                    ` : ''
       const vectorSelect = vectorColumns ? `when "DATA_TYPE" = 'vector' then
                                    concat('case when t."',c."COLUMN_NAME",'" is null then null else concat(''['',(select string_agg(d.x,'','') within group (order by d.i) from (select b.i, cast(convert(varchar(30),-VECTOR_DISTANCE(''dot'',t."',c."COLUMN_NAME",'",b.u),3) as varchar(max)) x from @YADAMU_VECTOR_',sc."vector_dimensions",'_',sc."vector_base_type_desc" collate database_default,' b) d),'']'') end "',c."COLUMN_NAME",'"')
                                  ` : ''
       const vectorJoin = vectorColumns ? `left join sys.columns sc
                        on sc.object_id = object_id(concat(quotename(c."TABLE_SCHEMA"),'.',quotename(c."TABLE_NAME")))
                       and sc.name = c."COLUMN_NAME"
                    ` : ''
       const spatialClause = this.dbi.SPATIAL_MAKE_VALID === true ? `concat('case when "',c."COLUMN_NAME",'".STIsValid() = 0 then "',c."COLUMN_NAME",'".MakeValid().${this.dbi.SPATIAL_SERIALIZER} else "',c."COLUMN_NAME",'".${this.dbi.SPATIAL_SERIALIZER} end "',c."COLUMN_NAME",'"')` : `concat('"',c."COLUMN_NAME",'".${this.dbi.SPATIAL_SERIALIZER} "',c."COLUMN_NAME",'"')`
    
       return `select t."TABLE_SCHEMA" "TABLE_SCHEMA"
                     ,t."TABLE_NAME"   "TABLE_NAME"
                     ,concat('[',string_agg(concat('"',c."COLUMN_NAME",'"'),',') within group (order by "ORDINAL_POSITION"),']') "COLUMN_NAME_ARRAY"
                     ,concat('[',string_agg(case
                                            when cc."CONSTRAINT_NAME" is not NULL then 
                                              '"JSON"'
                                            when "DATA_TYPE" = 'timestamp' then
                                              -- INFORMATION_SCHEMA reports a rowversion column by its deprecated name, timestamp, which is not a date-time type.
                                              '"rowversion"'
                                            else
                                              concat('"',"DATA_TYPE",'"')
                                            end
                                          ,',') within group (order by "ORDINAL_POSITION"),']') "DATA_TYPE_ARRAY"
                   ,concat('[',string_agg(concat('"',c."COLLATION_NAME",'"'),',') within group (order by "ORDINAL_POSITION"),']') "COLLATION_NAME_ARRAY"
                   ,concat('[',string_agg(
                                concat('[',
                                  case
                                    ${vectorSize}when ("NUMERIC_PRECISION" is not null) and ("NUMERIC_SCALE" is not null) then
                                      concat(cast("NUMERIC_PRECISION" as VARCHAR(16)),',',cast("NUMERIC_SCALE" as VARCHAR(16)))
                                    when ("NUMERIC_PRECISION" is not null) then
                                       cast("NUMERIC_PRECISION" as VARCHAR(16))
                                    when ("DATETIME_PRECISION" is not null)then
                                      cast("DATETIME_PRECISION" as VARCHAR(16))
                                    when ("CHARACTER_MAXIMUM_LENGTH" is not null) and("CHARACTER_MAXIMUM_LENGTH"  > -1) then
                                      cast("CHARACTER_MAXIMUM_LENGTH" as VARCHAR(16))
                                  end
                                  ,']'
                                )
                               ,','
                              )
                     within group (order by "ORDINAL_POSITION"),']') "SIZE_CONSTRAINT_ARRAY"
                    ,string_agg(case 
                                  ${vectorSelect}when "DATA_TYPE" = 'hierarchyid' then
                                    concat('cast("',c."COLUMN_NAME",'" as NVARCHAR(4000)) "',c."COLUMN_NAME",'"') 
                                  when "DATA_TYPE" in ('geometry','geography') then
                                    ${spatialClause}
                                  when "DATA_TYPE" = 'time' then
                                    concat('convert(VARCHAR(33),dateadd(year,70,convert(datetime2,"',c."COLUMN_NAME",'")),127) "',c."COLUMN_NAME",'"') 
                                  when "DATA_TYPE" = 'datetime2' then
                                    concat('convert(VARCHAR(33),"',c."COLUMN_NAME",'",127) "',c."COLUMN_NAME",'"') 
                                  when "DATA_TYPE" = 'datetimeoffset' then
                                    concat('convert(VARCHAR(33),"',c."COLUMN_NAME",'",127) "',c."COLUMN_NAME",'"') 
                                  when "DATA_TYPE" = 'xml' then
                                    concat('convert(NVARCHAR(MAX),"',c."COLUMN_NAME",'") "',c."COLUMN_NAME",'"') 
                                  when "DATA_TYPE" in ('numeric','decimal') and ("NUMERIC_PRECISION" > 15) then
                                    -- Force Results to be returned as String
                                    case 
                                      when "NUMERIC_SCALE" > 0 then
                                        -- Retrieve as Text with Trailing Zeros: 
                                        -- WorldWideImportersDW.Fact.Order: Rows 231412. Reader Elapsed Time: 00:00:05.113s. 
                                        -- concat('concat('''',"',c."COLUMN_NAME",'") "',c."COLUMN_NAME",'"')
                                        -- Replace all zeros with spaces, remove trailing spaces and convert remaining spaces back to zeros.
                                        -- WorldWideImportersDW.Fact.Order: Rows 231412. Reader Elapsed Time: 00:00:05.064s. 
                                      concat('case when "',c."COLUMN_NAME",'" is NULL then NULL else replace(rtrim(replace("',c."COLUMN_NAME",'",''0'','' '')),'' '',''0'') end "',c."COLUMN_NAME",'"')
                                        -- Use SQL Format operator - Format is painfully slow
                                        -- WorldWideImportersDW.Fact.Order: Rows 231412. Reader Elapsed Time: 00:03:24.503s. 
                                        -- concat('format("',c."COLUMN_NAME",'",''g',"NUMERIC_PRECISION",''') "',c."COLUMN_NAME",'"') 
                                      else 
                                        concat('case when "',c."COLUMN_NAME",'" is NULL then NULL else concat('''',"',c."COLUMN_NAME",'") end "',c."COLUMN_NAME",'"')
                                    end 
                                  when "DATA_TYPE" in ('money') and ("NUMERIC_PRECISION" > 15) then
                                    concat('case when "',c."COLUMN_NAME",'" is NULL then NULL else replace(rtrim(replace(convert(VARCHAR,"',c."COLUMN_NAME",'",2),''0'','' '')),'' '',''0'') end"',c."COLUMN_NAME",'"')
                                  when "DATA_TYPE" in ('float','real') then
                                    concat('convert(VARCHAR,"',c."COLUMN_NAME",'",3) "',c."COLUMN_NAME",'"')
                                  else 
                                    concat('"',c."COLUMN_NAME",'"') 
                                end
                               ,','
                               ) 
                      within group (order by "ORDINAL_POSITION") "CLIENT_SELECT_LIST"
               from "INFORMATION_SCHEMA"."COLUMNS" c
                    left join "INFORMATION_SCHEMA"."TABLES" t
                        on t."TABLE_CATALOG" = c."TABLE_CATALOG"
                       and t."TABLE_SCHEMA" = c."TABLE_SCHEMA"
                       and t."TABLE_NAME" = c."TABLE_NAME"
                     left outer join (
                        "INFORMATION_SCHEMA"."CONSTRAINT_COLUMN_USAGE" ccu
                        left join "INFORMATION_SCHEMA"."CHECK_CONSTRAINTS" cc
                          on cc."CONSTRAINT_CATALOG" = ccu."CONSTRAINT_CATALOG"
                         and cc."CONSTRAINT_SCHEMA" = ccu."CONSTRAINT_SCHEMA"
                         and cc."CONSTRAINT_NAME" = ccu."CONSTRAINT_NAME"
                        )
                        on ccu."TABLE_CATALOG" = c."TABLE_CATALOG"
                       and ccu."TABLE_SCHEMA" = c."TABLE_SCHEMA"
                       and ccu."TABLE_NAME" = c."TABLE_NAME"
                       and ccu."COLUMN_NAME" = c."COLUMN_NAME"
                       and UPPER("CHECK_CLAUSE") like '(ISJSON(%)>(0))'
                    ${vectorJoin}where t."TABLE_TYPE" = 'BASE TABLE'
                and t."TABLE_SCHEMA" = @SCHEMA
              group by t."TABLE_SCHEMA", t."TABLE_NAME"`;  
    })();
    return this._SQL_SCHEMA_INFORMATION
  }     
  
  constructor(dbi) {
    this.dbi = dbi
  }
  
}

export { MsSQLStatementLibrary as default }

const _SQL_SYSTEM_INFORMATION = 
`select db_Name() "DATABASE_NAME", 
       current_user "CURRENT_USER", 
       session_user "SESSION_USER", 
       (
         select
           SERVERPROPERTY('BuildClrVersion') AS "BuildClrVersion"
          ,SERVERPROPERTY('Collation') AS "Collation"
          ,SERVERPROPERTY('CollationID') AS "CollationID"
          ,SERVERPROPERTY('ComparisonStyle') AS "ComparisonStyle"
          ,SERVERPROPERTY('ComputerNamePhysicalNetBIOS') AS "ComputerNamePhysicalNetBIOS"
          ,SERVERPROPERTY('Edition') AS "Edition"
          ,SERVERPROPERTY('EditionID') AS "EditionID"
          ,SERVERPROPERTY('EngineEdition') AS "EngineEdition"
          ,SERVERPROPERTY('HadrManagerStatus') AS "HadrManagerStatus"
          ,SERVERPROPERTY('InstanceDefaultDataPath') AS "InstanceDefaultDataPath"
          ,SERVERPROPERTY('InstanceDefaultLogPath') AS "InstanceDefaultLogPath"
          ,SERVERPROPERTY('InstanceName') AS "InstanceName"
          ,SERVERPROPERTY('IsAdvancedAnalyticsInstalled') AS "IsAdvancedAnalyticsInstalled"
          ,SERVERPROPERTY('IsBigDataCluster') AS "IsBigDataCluster"
          ,SERVERPROPERTY('IsClustered') AS "IsClustered"
          ,SERVERPROPERTY('IsFullTextInstalled') AS "IsFullTextInstalled"
          ,SERVERPROPERTY('IsHadrEnabled') AS "IsHadrEnabled"
          ,SERVERPROPERTY('IsIntegratedSecurityOnly') AS "IsIntegratedSecurityOnly"
          ,SERVERPROPERTY('IsLocalDB') AS "IsLocalDB"
          ,SERVERPROPERTY('IsPolyBaseInstalled') AS "IsPolyBaseInstalled"
          ,SERVERPROPERTY('IsSingleUser') AS "IsSingleUser"
          ,SERVERPROPERTY('IsXTPSupported') AS "IsXTPSupported"
          ,SERVERPROPERTY('LCID') AS "LCID"
          ,SERVERPROPERTY('LicenseType') AS "LicenseType"
          ,SERVERPROPERTY('MachineName') AS "MachineName"
          ,SERVERPROPERTY('NumLicenses') AS "NumLicenses"
          ,SERVERPROPERTY('ProcessID') AS "ProcessID"
          ,SERVERPROPERTY('ProductBuild') AS "ProductBuild"
          ,SERVERPROPERTY('ProductBuildType') AS "ProductBuildType"
          ,SERVERPROPERTY('ProductLevel') AS "ProductLevel"
          ,SERVERPROPERTY('ProductMajorVersion') AS "ProductMajorVersion"
          ,SERVERPROPERTY('ProductMinorVersion') AS "ProductMinorVersion"
          ,SERVERPROPERTY('ProductUpdateLevel') AS "ProductUpdateLevel"
          ,SERVERPROPERTY('ProductUpdateReference') AS "ProductUpdateReference"
          ,SERVERPROPERTY('ProductVersion') AS "ProductVersion"
          ,SERVERPROPERTY('ResourceLastUpdateDateTime') AS "ResourceLastUpdateDateTime"
          ,SERVERPROPERTY('ResourceVersion') AS "ResourceVersion"
          ,SERVERPROPERTY('ServerName') AS "ServerName"
          ,SERVERPROPERTY('SqlCharSet') AS "SqlCharSet"
          ,SERVERPROPERTY('SqlCharSetName') AS "SqlCharSetName"
          ,SERVERPROPERTY('SqlSortOrder') AS "SqlSortOrder"
          ,SERVERPROPERTY('SqlSortOrderName') AS "SqlSortOrderName"
          ,SERVERPROPERTY('FilestreamShareName') AS "FilestreamShareName"
          ,SERVERPROPERTY('FilestreamConfiguredLevel') AS "FilestreamConfiguredLevel"
          ,SERVERPROPERTY('FilestreamEffectiveLevel') AS "FilestreamEffectiveLevel"
         FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
       ) "SERVER_PROPERTIES",
       (
         select
           DATABASEPROPERTYEX(DB_NAME(),'Collation') AS "Collation"
          ,DATABASEPROPERTYEX(DB_NAME(),'ComparisonStyle') AS "ComparisonStyle"
          ,DATABASEPROPERTYEX(DB_NAME(),'Edition') AS "Edition"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAnsiNullDefault') AS "IsAnsiNullDefault"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAnsiNullsEnabled') AS "IsAnsiNullsEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAnsiPaddingEnabled') AS "IsAnsiPaddingEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAnsiWarningsEnabled') AS "IsAnsiWarningsEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsArithmeticAbortEnabled') AS "IsArithmeticAbortEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAutoClose') AS "IsAutoClose"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAutoCreateStatistics') AS "IsAutoCreateStatistics"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAutoCreateStatisticsIncremental') AS "IsAutoCreateStatisticsIncremental"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAutoShrink') AS "IsAutoShrink"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsAutoUpdateStatistics') AS "IsAutoUpdateStatistics"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsClone') AS "IsClone"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsCloseCursorsOnCommitEnabled') AS "IsCloseCursorsOnCommitEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsFulltextEnabled') AS "IsFulltextEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsInStandBy') AS "IsInStandBy"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsLocalCursorsDefault') AS "IsLocalCursorsDefault"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsMemoryOptimizedElevateToSnapshotEnabled') AS "IsMemoryOptimizedElevateToSnapshotEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsMergePublished') AS "IsMergePublished"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsNullConcat') AS "IsNullConcat"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsNumericRoundAbortEnabled') AS "IsNumericRoundAbortEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsParameterizationForced') AS "IsParameterizationForced"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsQuotedIdentifiersEnabled') AS "IsQuotedIdentifiersEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsPublished') AS "IsPublished"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsRecursiveTriggersEnabled') AS "IsRecursiveTriggersEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsSubscribed') AS "IsSubscribed"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsSyncWithBackup') AS "IsSyncWithBackup"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsTornPageDetectionEnabled') AS "IsTornPageDetectionEnabled"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsVerifiedClone') AS "IsVerifiedClone"
          ,DATABASEPROPERTYEX(DB_NAME(),'IsXTPSupported') AS "IsXTPSupported"
          ,DATABASEPROPERTYEX(DB_NAME(),'LastGoodCheckDbTime') AS "LastGoodCheckDbTime"
          ,DATABASEPROPERTYEX(DB_NAME(),'LCID') AS "LCID"
          ,DATABASEPROPERTYEX(DB_NAME(),'MaxSizeInBytes') AS "MaxSizeInBytes"
          ,DATABASEPROPERTYEX(DB_NAME(),'Recovery') AS "Recovery"
          ,DATABASEPROPERTYEX(DB_NAME(),'ServiceObjective') AS "ServiceObjective"
          ,DATABASEPROPERTYEX(DB_NAME(),'ServiceObjectiveId') AS "ServiceObjectiveId"
          ,DATABASEPROPERTYEX(DB_NAME(),'SQLSortOrder') AS "SQLSortOrder"
          ,DATABASEPROPERTYEX(DB_NAME(),'Status') AS "Status"
          ,DATABASEPROPERTYEX(DB_NAME(),'Updateability') AS "Updateability"
          ,DATABASEPROPERTYEX(DB_NAME(),'UserAccess') AS "UserAccess"
          ,DATABASEPROPERTYEX(DB_NAME(),'Version') AS "Version"
          FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
        ) "DATABASE_PROPERTIES",
        master.dbo.sp_YADAMU_INSTANCE_ID() "YADAMU_INSTANCE_ID",
        master.dbo.sp_YADAMU_INSTALLATION_TIMESTAMP() "YADAMU_INSTALLATION_TIMESTAMP"`;
       
const _SQL_CREATE_SAVE_POINT  = `SAVE TRANSACTION ${YadamuConstants.SAVE_POINT_NAME}`;

const _SQL_RESTORE_SAVE_POINT = `ROLLBACK TRANSACTION ${YadamuConstants.SAVE_POINT_NAME}`;

/*
**
** The DDL that creates the objects in a schema (SQL Server 2017 or later), one row per statement, in the order the statements must run.
** POST_DATA statements (indexes, foreign keys and triggers) and DATA statements (sequence and identity values) are deferred until the data has been loaded.
** The schema's own name is returned as [%%SCHEMA%%]; MsSQLDBI.generateDDL() rewrites the references inside module bodies and definitions.
** Out of scope: temporal tables and memory-optimized tables are replayed as ordinary tables, partitioned tables and indexes as unpartitioned ones,
** natively compiled modules are skipped, and full-text indexes, extended properties and permissions are not exported.
**
*/

const _SQL_GET_DDL_STATEMENTS = `with
-- References to another schema or database cannot be replayed into a different schema (the target of a copy is usually another database).
-- Modules, triggers and foreign keys with such references are not exported; defaults and check constraints are left out, and a computed column becomes an ordinary column.
external_dependencies as (
  select d.referencing_id, d.referencing_minor_id
    from sys.sql_expression_dependencies d
   where d.referenced_database_name is not null
      or (d.referenced_schema_name is not null and d.referenced_schema_name not in (@SCHEMA, 'sys'))
      or (d.referenced_id is not null and d.referenced_schema_name is null and object_schema_name(d.referenced_id) not in (@SCHEMA, 'sys'))
),
external_references as (
  select distinct referencing_id object_id from external_dependencies
),
-- Column definitions shared by tables and table types. An alias type in another schema is replaced by its base type.
column_types as (
  select c.object_id, c.column_id, c.name column_name,
         case
           when t.is_user_defined = 1 and schema_name(t.schema_id) = @SCHEMA then concat('[%%SCHEMA%%].', quotename(t.name))
           when t.is_user_defined = 1 and t.is_assembly_type = 0 and t.is_table_type = 0 then null
           when t.is_user_defined = 1 and schema_name(t.schema_id) <> 'sys' then concat(quotename(schema_name(t.schema_id)), '.', quotename(t.name))
           else ''
         end user_type,
         case
           when bt.name = 'timestamp' then 'rowversion'
           when bt.name in ('varchar','char','varbinary','binary') then concat(bt.name, '(', iif(c.max_length = -1, 'max', cast(c.max_length as varchar(8))), ')')
           when bt.name in ('nvarchar','nchar') then concat(bt.name, '(', iif(c.max_length = -1, 'max', cast(c.max_length / 2 as varchar(8))), ')')
           when bt.name in ('decimal','numeric') then concat(bt.name, '(', c.precision, ',', c.scale, ')')
           when bt.name in ('datetime2','time','datetimeoffset') then concat(bt.name, '(', c.scale, ')')
           when bt.name = 'float' then concat(bt.name, '(', c.precision, ')')
           /*%%VECTOR_COLUMN_TYPE%%*/
           else bt.name
         end base_type
    from sys.columns c
    join sys.types t on t.user_type_id = c.user_type_id
    -- The system type of an alias type; other types are their own base type.
    join sys.types bt on bt.user_type_id = iif(t.is_user_defined = 1 and t.is_assembly_type = 0 and t.is_table_type = 0, t.system_type_id, t.user_type_id)
),
column_definitions as (
  select c.object_id, c.column_id,
         concat(quotename(c.name), ' ',
           case
             when cc.object_id is not null and ec.referencing_id is null then
               concat('as ', cc.definition, iif(cc.is_persisted = 1, ' persisted', ''), iif(cc.is_persisted = 1 and c.is_nullable = 0, ' not null', ''))
             else
               concat(coalesce(nullif(ct.user_type, ''), ct.base_type),
                      iif(c.collation_name is not null and isnull(ct.user_type, '') = '', concat(' collate ', c.collation_name), ''),
                      iif(c.is_sparse = 1, ' sparse', ''),
                      iif(ic.object_id is not null, concat(' identity(', cast(ic.seed_value as varchar(40)), ',', cast(ic.increment_value as varchar(40)), ')'), ''),
                      iif(c.is_rowguidcol = 1, ' rowguidcol', ''),
                      iif(c.is_nullable = 1, ' null', ' not null'),
                      iif(dc.object_id is not null and dc.object_id not in (select object_id from external_references),
                          concat(iif(dc.is_system_named = 1, '', concat(' constraint ', quotename(dc.name))), ' default ', dc.definition), ''))
           end) column_definition
    from sys.columns c
    join column_types ct on ct.object_id = c.object_id and ct.column_id = c.column_id
    left join sys.computed_columns cc on cc.object_id = c.object_id and cc.column_id = c.column_id
    left join (select distinct referencing_id, referencing_minor_id from external_dependencies) ec on ec.referencing_id = c.object_id and ec.referencing_minor_id = c.column_id
    left join sys.identity_columns ic on ic.object_id = c.object_id and ic.column_id = c.column_id
    left join sys.default_constraints dc on dc.parent_object_id = c.object_id and dc.parent_column_id = c.column_id
),
-- Primary key and unique constraints, declared inside create table / create type.
key_constraints as (
  select kc.parent_object_id object_id, concat(kc.type collate database_default, iif(kc.is_system_named = 1, '~', kc.name)) sort_key,
         concat(iif(kc.is_system_named = 1, '', concat('constraint ', quotename(kc.name), ' ')),
                iif(kc.type = 'PK', 'primary key ', 'unique '),
                case i.type when 1 then 'clustered ' when 2 then 'nonclustered ' when 7 then 'nonclustered ' else '' end,
                '(',
                (select string_agg(concat(quotename(col_name(ic.object_id, ic.column_id)), iif(ic.is_descending_key = 1, ' desc', '')), ', ') within group (order by ic.key_ordinal)
                   from sys.index_columns ic
                  where ic.object_id = i.object_id and ic.index_id = i.index_id and ic.key_ordinal > 0),
                ')') constraint_definition
    from sys.key_constraints kc
    join sys.indexes i on i.object_id = kc.parent_object_id and i.index_id = kc.unique_index_id
),
check_constraints as (
  select cc.parent_object_id object_id, iif(cc.is_system_named = 1, concat('~', cc.definition), cc.name) sort_key,
         concat(iif(cc.is_system_named = 1, '', concat('constraint ', quotename(cc.name), ' ')), 'check ', cc.definition) constraint_definition
    from sys.check_constraints cc
   where cc.object_id not in (select object_id from external_references)
),
relational_body as (
  select o.object_id,
         concat('(', char(10), '  ',
                (select string_agg(cast(cd.column_definition as nvarchar(max)), concat(char(10), ' ,')) within group (order by cd.column_id)
                   from column_definitions cd
                  where cd.object_id = o.object_id),
                isnull((select string_agg(cast(concat(char(10), ' ,', k.constraint_definition) as nvarchar(max)), '') within group (order by k.sort_key)
                          from key_constraints k
                         where k.object_id = o.object_id), ''),
                isnull((select string_agg(cast(concat(char(10), ' ,', k.constraint_definition) as nvarchar(max)), '') within group (order by k.sort_key)
                          from check_constraints k
                         where k.object_id = o.object_id), ''),
                char(10), ')') body
    from sys.objects o
),
schema_modules as (
  select o.object_id, o.name, o.type, m.definition
    from sys.objects o
    join sys.sql_modules m on m.object_id = o.object_id
   where o.schema_id = schema_id(@SCHEMA)
     and o.type in ('V','FN','IF','TF','P')
     and isnull(m.uses_native_compilation, 0) = 0
),
module_edges as (
  select distinct d.referencing_id, d.referenced_id
    from sys.sql_expression_dependencies d
    join schema_modules r on r.object_id = d.referencing_id
    join schema_modules m on m.object_id = d.referenced_id
   where d.referencing_id <> d.referenced_id
),
module_chain as (
  select referencing_id object_id, referenced_id, 1 depth from module_edges
  union all
  select c.object_id, e.referenced_id, c.depth + 1 from module_chain c join module_edges e on e.referencing_id = c.referenced_id where c.depth < 32
),
module_depth as (
  select m.object_id, isnull(max(c.depth), 0) depth from schema_modules m left join module_chain c on c.object_id = m.object_id group by m.object_id
),
-- Scalar functions used by a computed column, a default or a check constraint are created before the tables.
table_functions as (
  select distinct d.referenced_id object_id
    from sys.sql_expression_dependencies d
    join sys.objects r on r.object_id = d.referencing_id
    join schema_modules m on m.object_id = d.referenced_id
   where r.type in ('U','C','D')
),
tables as (
  -- Temporal history tables and memory-optimized tables are replayed as ordinary tables (temporal and In-Memory OLTP are out of scope).
  select t.object_id, t.name from sys.tables t where t.schema_id = schema_id(@SCHEMA) and t.is_ms_shipped = 0
),
ddl_statements as (
  -- 10: alias types
  select 10 phase, 0 sub_order, t.name object_name,
         concat('create type [%%SCHEMA%%].', quotename(t.name), ' from ',
                case
                  when bt.name in ('varchar','char','varbinary','binary') then concat(bt.name, '(', iif(t.max_length = -1, 'max', cast(t.max_length as varchar(8))), ')')
                  when bt.name in ('nvarchar','nchar') then concat(bt.name, '(', iif(t.max_length = -1, 'max', cast(t.max_length / 2 as varchar(8))), ')')
                  when bt.name in ('decimal','numeric') then concat(bt.name, '(', t.precision, ',', t.scale, ')')
                  when bt.name in ('datetime2','time','datetimeoffset') then concat(bt.name, '(', t.scale, ')')
                  else bt.name
                end,
                iif(t.is_nullable = 1, ' null', ' not null')) ddl
    from sys.types t
    join sys.types bt on bt.user_type_id = t.system_type_id
   where t.schema_id = schema_id(@SCHEMA) and t.is_user_defined = 1 and t.is_table_type = 0 and t.is_assembly_type = 0
  /*%%PREVIEW_FEATURES%%*/
  union all
  -- 12: table types
  select 12, 0, tt.name, concat('create type [%%SCHEMA%%].', quotename(tt.name), ' as table ', rb.body)
    from sys.table_types tt
    join relational_body rb on rb.object_id = tt.type_table_object_id
   where tt.schema_id = schema_id(@SCHEMA)
  union all
  -- 15: sequences
  select 15, 0, s.name,
         concat('create sequence [%%SCHEMA%%].', quotename(s.name), ' as ', type_name(s.user_type_id),
                ' start with ', cast(s.start_value as varchar(40)), ' increment by ', cast(s.increment as varchar(40)),
                ' minvalue ', cast(s.minimum_value as varchar(40)), ' maxvalue ', cast(s.maximum_value as varchar(40)),
                iif(s.is_cycling = 1, ' cycle', ' no cycle'),
                iif(s.is_cached = 0, ' no cache', iif(s.cache_size is null, ' cache', concat(' cache ', s.cache_size))))
    from sys.sequences s
   where s.schema_id = schema_id(@SCHEMA)
  union all
  -- 20: scalar functions used by tables
  select 20, md.depth, m.name, m.definition
    from schema_modules m
    join module_depth md on md.object_id = m.object_id
   where m.object_id in (select object_id from table_functions)
     and m.object_id not in (select object_id from external_references)
  union all
  -- 30: tables
  select 30, 0, t.name, concat('create table [%%SCHEMA%%].', quotename(t.name), ' ', rb.body)
    from tables t
    join relational_body rb on rb.object_id = t.object_id
  union all
  -- 40: views, functions and procedures, in dependency order
  select 40, md.depth, m.name, m.definition
    from schema_modules m
    join module_depth md on md.object_id = m.object_id
   where m.object_id not in (select object_id from table_functions)
     and m.object_id not in (select object_id from external_references)
  union all
  -- 50: synonyms
  select 50, 0, sn.name, concat('create synonym [%%SCHEMA%%].', quotename(sn.name), ' for ', sn.base_object_name)
    from sys.synonyms sn
   where sn.schema_id = schema_id(@SCHEMA)
  union all
  -- 60: indexes that are not constraints, clustered first
  select 60, iif(i.type in (1,5), 0, 1), i.name,
         concat('create ', iif(i.is_unique = 1, 'unique ', ''),
                case i.type when 1 then 'clustered ' when 2 then 'nonclustered ' when 5 then 'clustered columnstore ' when 6 then 'nonclustered columnstore ' end,
                'index ', quotename(i.name), ' on [%%SCHEMA%%].', quotename(t.name),
                iif(i.type = 5, '', concat(' (',
                  (select string_agg(concat(quotename(col_name(ic.object_id, ic.column_id)), iif(ic.is_descending_key = 1, ' desc', '')), ', ') within group (order by ic.key_ordinal, ic.index_column_id)
                     from sys.index_columns ic
                    where ic.object_id = i.object_id and ic.index_id = i.index_id and (ic.key_ordinal > 0 or i.type = 6)),  -- a nonclustered columnstore index lists its columns as included columns
                  ')')),
                isnull((select concat(' include (', string_agg(quotename(col_name(ic.object_id, ic.column_id)), ', ') within group (order by ic.index_column_id), ')')
                          from sys.index_columns ic
                         where ic.object_id = i.object_id and ic.index_id = i.index_id and ic.is_included_column = 1 and i.type in (1,2)
                        having count(*) > 0), ''),
                iif(i.has_filter = 1, concat(' where ', i.filter_definition), '')) ddl
    from sys.indexes i
    join tables t on t.object_id = i.object_id
   where i.is_primary_key = 0 and i.is_unique_constraint = 0 and i.type in (1,2,5,6) and i.is_hypothetical = 0
  /*%%VECTOR_INDEXES%%*/
  union all
  -- 70: foreign keys
  select 70, 0, fk.name,
         concat('alter table [%%SCHEMA%%].', quotename(t.name), iif(fk.is_not_trusted = 1, ' with nocheck', ' with check'),
                ' add ', iif(fk.is_system_named = 1, '', concat('constraint ', quotename(fk.name), ' ')), 'foreign key (',
                (select string_agg(quotename(col_name(fkc.parent_object_id, fkc.parent_column_id)), ', ') within group (order by fkc.constraint_column_id)
                   from sys.foreign_key_columns fkc where fkc.constraint_object_id = fk.object_id),
                ') references [%%SCHEMA%%].', quotename(object_name(fk.referenced_object_id)), ' (',
                (select string_agg(quotename(col_name(fkc.referenced_object_id, fkc.referenced_column_id)), ', ') within group (order by fkc.constraint_column_id)
                   from sys.foreign_key_columns fkc where fkc.constraint_object_id = fk.object_id),
                ')',
                iif(fk.delete_referential_action = 0, '', concat(' on delete ', lower(replace(fk.delete_referential_action_desc collate database_default, '_', ' ')))),
                iif(fk.update_referential_action = 0, '', concat(' on update ', lower(replace(fk.update_referential_action_desc collate database_default, '_', ' ')))),
                iif(fk.is_not_for_replication = 1, ' not for replication', ''))
    from sys.foreign_keys fk
    join tables t on t.object_id = fk.parent_object_id
   where object_schema_name(fk.referenced_object_id) = @SCHEMA
  union all
  -- 75: disabled foreign keys and check constraints
  select 75, 0, k.name, concat('alter table [%%SCHEMA%%].', quotename(t.name), ' nocheck constraint ', quotename(k.name))
    from (select name, parent_object_id, is_disabled from sys.foreign_keys where object_schema_name(referenced_object_id) = @SCHEMA
          union all
          select name, parent_object_id, is_disabled from sys.check_constraints) k
    join tables t on t.object_id = k.parent_object_id
   where k.is_disabled = 1
  union all
  -- 80: triggers on tables and views in the schema
  select 80, 0, tr.name, m.definition
    from sys.triggers tr
    join sys.sql_modules m on m.object_id = tr.object_id
    join sys.objects p on p.object_id = tr.parent_id
   where tr.parent_class = 1 and p.schema_id = schema_id(@SCHEMA)
     and isnull(m.uses_native_compilation, 0) = 0
     and tr.object_id not in (select object_id from external_references)
  union all
  select 81, 0, tr.name, concat('disable trigger [%%SCHEMA%%].', quotename(tr.name), ' on [%%SCHEMA%%].', quotename(p.name))
    from sys.triggers tr
    join sys.objects p on p.object_id = tr.parent_id
   where tr.parent_class = 1 and p.schema_id = schema_id(@SCHEMA) and tr.is_disabled = 1
  union all
  -- 85: sequence values. Restart the sequence at its start value (loading the data can use values, e.g. through a default), then use as many values as the source sequence
  -- has returned since it started: restart with the current value would also change the start value. The count assumes the sequence wrapped around at most once.
  select 85, 0, s.name,
         concat('alter sequence [%%SCHEMA%%].', quotename(s.name), ' restart with ', cast(s.start_value as varchar(40)), '; ',
                'declare @range_first_value sql_variant; exec sp_sequence_get_range @range_first_value = @range_first_value output, @sequence_name = N''[%%SCHEMA%%].', replace(quotename(s.name), '''', ''''''), ''', @range_size = ',
                cast(case
                       when v.inc > 0 and v.cur >= v.st then floor((v.cur - v.st) / v.inc) + 1
                       when v.inc > 0                   then floor((v.mx - v.st) / v.inc) + 1 + floor((v.cur - v.mn) / v.inc) + 1
                       when v.cur <= v.st               then floor((v.st - v.cur) / -v.inc) + 1
                       else floor((v.st - v.mn) / -v.inc) + 1 + floor((v.mx - v.cur) / -v.inc) + 1
                     end as varchar(40)))
    from sys.sequences s
   cross apply (select cast(s.current_value as decimal(38,0)) cur, cast(s.start_value as decimal(38,0)) st, cast(s.increment as decimal(38,0)) inc,
                       cast(s.minimum_value as decimal(38,0)) mn, cast(s.maximum_value as decimal(38,0)) mx) v
   where s.schema_id = schema_id(@SCHEMA)
     and s.last_used_value is not null
  union all
  -- 86: identity values
  select 86, 0, t.name, concat('dbcc checkident (''[%%SCHEMA%%].', quotename(t.name), ''', reseed, ', cast(ic.last_value as varchar(40)), ') with no_infomsgs')
    from tables t
    join sys.identity_columns ic on ic.object_id = t.object_id
   where ic.last_value is not null
)
select phase, sub_order, object_name,
       concat(case when phase in (85,86) then '${_DATA_MARKER}' when phase >= 60 then '${_POST_DATA_MARKER}' else '' end, ddl) ddl
  from ddl_statements
 order by phase, sub_order, object_name
option (maxrecursion 64)`

/*
**
** SQL Server 2025 additions to the DDL query (MsSQLStatementLibrary.getDDLStatements()).
** A vector column carries its dimensions and base type, e.g. vector(1536) or vector(1536, float16).
** float16 vectors and vector indexes need the database scoped configuration PREVIEW_FEATURES. When the source database has it on and the schema needs it,
** the DDL starts by turning it on in the target database (MsSQLDBI.applyDDL() runs that statement, and create vector index, outside the transaction).
** A table with a vector index is read only, so vector indexes are POST_DATA statements, created after the other indexes.
**
*/

const _VECTOR_COLUMN_TYPE = `when bt.name = 'vector' then concat('vector(', c.vector_dimensions, iif(c.vector_base_type_desc = 'float32', '', concat(', ', c.vector_base_type_desc collate database_default)), ')')`

const _PREVIEW_FEATURES = `union all
  -- 5: preview features, for float16 vectors and vector indexes
  select 5, 0, 'PREVIEW_FEATURES', 'alter database scoped configuration set preview_features = on'
   where exists (select 1 from sys.database_scoped_configurations where name = 'PREVIEW_FEATURES' and cast(value as nvarchar(16)) in ('1','ON'))
     and (exists (select 1 from sys.vector_indexes vi join tables t on t.object_id = vi.object_id)
          or exists (select 1 from sys.columns c join tables t on t.object_id = c.object_id where c.vector_base_type_desc = 'float16'))`

const _VECTOR_INDEXES = `union all
  -- 60: vector indexes, after the other indexes
  select 60, 2, vi.name,
         concat('create vector index ', quotename(vi.name), ' on [%%SCHEMA%%].', quotename(t.name), ' (',
                (select quotename(col_name(ic.object_id, ic.column_id)) from sys.index_columns ic where ic.object_id = vi.object_id and ic.index_id = vi.index_id),
                ') with (metric = ''', lower(vi.distance_metric collate database_default), ''', type = ''', lower(vi.vector_index_type collate database_default), ''')')
    from sys.vector_indexes vi
    join tables t on t.object_id = vi.object_id`

/*
**
** For the tables in a schema: the computed and rowversion columns, which cannot be inserted, the identity columns, and the columns that do not accept nulls.
**
*/

const _SQL_TARGET_TABLE_RESTRICTIONS = `select t.name "TABLE_NAME"
      ,c.name "COLUMN_NAME"
      ,case when c.is_computed = 1 or type_name(c.system_type_id) = 'timestamp' then 1 else 0 end "IS_GENERATED"
      ,cast(c.is_identity as int) "IS_IDENTITY"
      ,cast(c.is_nullable as int) "IS_NULLABLE"
  from sys.tables t
  join sys.columns c
    on c.object_id = t.object_id
 where t.schema_id = schema_id(@SCHEMA)
   and (c.is_computed = 1 or c.is_identity = 1 or c.is_nullable = 0 or type_name(c.system_type_id) = 'timestamp')`

/*
**
** For the tables in a schema: the enabled foreign keys, check constraints and triggers, which a load into tables that already exist suspends until finalizeData().
**
*/

const _SQL_ENABLED_CONSTRAINTS = `select t.name "TABLE_NAME"
      ,k.name "OBJECT_NAME"
      ,'CONSTRAINT' "OBJECT_TYPE"
      ,cast(k.is_not_trusted as int) "IS_NOT_TRUSTED"
  from sys.tables t
  join (select name, parent_object_id, is_disabled, is_not_trusted from sys.foreign_keys
        union all
        select name, parent_object_id, is_disabled, is_not_trusted from sys.check_constraints) k
    on k.parent_object_id = t.object_id
 where t.schema_id = schema_id(@SCHEMA)
   and k.is_disabled = 0
union all
select t.name "TABLE_NAME"
      ,tr.name "OBJECT_NAME"
      ,'TRIGGER' "OBJECT_TYPE"
      ,0 "IS_NOT_TRUSTED"
  from sys.tables t
  join sys.triggers tr
    on tr.parent_id = t.object_id
 where t.schema_id = schema_id(@SCHEMA)
   and tr.is_disabled = 0`

/*
**
** For the tables in a schema (SQL Server 2025 or later): the vector indexes, which make a table read only. A load into tables that already exist drops them,
** and finalizeData() recreates them with CREATE_STATEMENT.
**
*/

const _SQL_VECTOR_INDEXES = `select t.name "TABLE_NAME"
      ,vi.name "OBJECT_NAME"
      ,'VECTOR INDEX' "OBJECT_TYPE"
      ,0 "IS_NOT_TRUSTED"
      ,concat('create vector index ', quotename(vi.name), ' on ', quotename(schema_name(t.schema_id)), '.', quotename(t.name), ' (',
              (select quotename(col_name(ic.object_id, ic.column_id)) from sys.index_columns ic where ic.object_id = vi.object_id and ic.index_id = vi.index_id),
              ') with (metric = ''', lower(vi.distance_metric collate database_default), ''', type = ''', lower(vi.vector_index_type collate database_default), ''')') "CREATE_STATEMENT"
  from sys.vector_indexes vi
  join sys.tables t
    on t.object_id = vi.object_id
 where t.schema_id = schema_id(@SCHEMA)`
