
import YadamuConstants                from '../../lib/yadamuConstants.js';
import MySQLConstants                 from './mysqlConstants.js'

class MySQLStatementLibrary {

  static get SQL_CONFIGURE_CONNECTION()                       { return SQL_CONFIGURE_CONNECTION }
  static get SQL_GET_CONNECTION_INFORMATION()                 { return SQL_GET_CONNECTION_INFORMATION }
  static get SQL_SHOW_SYSTEM_VARIABLES()                      { return SQL_SHOW_SYSTEM_VARIABLES }
  static get SQL_SYSTEM_INFORMATION()                         { return SQL_SYSTEM_INFORMATION }
  static get SQL_INFORMATION_SCHEMA_FROM_CLAUSE()             { return SQL_INFORMATION_SCHEMA_FROM_CLAUSE }
  static get SQL_CREATE_SAVE_POINT()                          { return SQL_CREATE_SAVE_POINT }  
  static get SQL_RESTORE_SAVE_POINT()                         { return SQL_RESTORE_SAVE_POINT }
  static get SQL_RELEASE_SAVE_POINT()                         { return SQL_RELEASE_SAVE_POINT }

  static get SQL_GET_MAX_ALLOWED_PACKET()                     { return SQL_GET_MAX_ALLOWED_PACKET }
  static get SQL_SET_MAX_ALLOWED_PACKET()                     { return SQL_SET_MAX_ALLOWED_PACKET }

  static get POST_DATA_MARKER()                               { return POST_DATA_MARKER }
  static get DATA_MARKER()                                    { return DATA_MARKER }
  static get SQL_MODE_MARKER()                                { return SQL_MODE_MARKER }
  static get SQL_DDL_TABLES()                                 { return SQL_DDL_TABLES }
  static get SQL_DDL_VIEWS()                                  { return SQL_DDL_VIEWS }
  static get SQL_DDL_ROUTINES()                               { return SQL_DDL_ROUTINES }
  static get SQL_DDL_TRIGGERS()                               { return SQL_DDL_TRIGGERS }
  static get SQL_TARGET_TABLE_RESTRICTIONS()                  { return SQL_TARGET_TABLE_RESTRICTIONS }
  static get SQL_TARGET_TABLE_RESTRICTIONS_57()               { return SQL_TARGET_TABLE_RESTRICTIONS_57 }

  static get SQL_MYSQL2_DOUBLE_ISSUE()                        { return SQL_MYSQL2_DOUBLE_ISSUE }
   
  get SCHEMA_INFORMATION_SELECT_CLAUSE() {
    this._SCHEMA_INFORMATION_SELECT_CLAUSE = this._SCHEMA_INFORMATION_SELECT_CLAUSE || (() => {       
      return `select c.table_schema "TABLE_SCHEMA"
                    ,c.table_name "TABLE_NAME"
                    ,concat('[',group_concat(concat('"',column_name,'"') order by ordinal_position separator ','),']')  "COLUMN_NAME_ARRAY"
                    ,concat('[',group_concat(case 
                                               when column_type = 'tinyint(1)' then 
                                                 json_quote('${this.dbi.DATA_TYPES.storageOptions.TINYINT1_IS_BOOLEAN ? 'boolean' : 'tinyint(1)'}')
                                               when column_type = 'bit(1)' then 
                                                 json_quote('${this.dbi.DATA_TYPES.storageOptions.BIT1_IS_BOOLEAN ? 'boolean' : 'bit(1)'}')
                                               else 
                                                 json_quote(data_type)
                                             end 
                                             order by ordinal_position separator ','),']')  "DATA_TYPE_ARRAY"
                    ,concat('[',group_concat(case 
                                               when data_type = 'vector' then
                                                 -- The size constraint of a vector is its dimension. CHARACTER_MAXIMUM_LENGTH is its size in bytes, 4 per float32 value.
                                                 json_array(character_maximum_length div 4)
                                               when column_type = 'tinyint(1)' then
                                                 ${this.dbi.DATA_TYPES.storageOptions.TINYINT1_IS_BOOLEAN ? 'json_array()' : 'json_array(3)'}
                                               when column_type = 'bit(1)' then
                                                 ${this.dbi.DATA_TYPES.storageOptions.BIT1_IS_BOOLEAN ? 'json_array()' : 'json_array(1)'}
                                               when (numeric_precision is not null) and (numeric_scale is not null) then
                                                 json_array(numeric_precision,numeric_scale) 
                                               when (numeric_precision is not null) then
                                                 case
                                                   when data_type = 'bit' then
                                                     json_array(numeric_precision)
                                                   when column_type like '%unsigned' then 
                                                     json_array(numeric_precision)
                                                   else
                                                     json_array(numeric_precision+1)
                                                 end
                                               when (datetime_precision is not null) then
                                                 json_array(datetime_precision)
                                               when (character_maximum_length is not null) then
                                                 json_array(character_maximum_length)
                                               else   
                                                 json_array()
                                             end order by ordinal_position separator ','
                                            ),']') "SIZE_CONSTRAINT_ARRAY"
                    ,group_concat(
                          case 
                            when data_type in ('time') then
                              -- Force ISO 8601 rendering of value 
                              concat('DATE_FORMAT(convert_tz(addtime(''1970-01-01 00:00:00'',"', column_name, '"), @@session.time_zone, ''+00:00''),''%Y-%m-%dT%T.%fZ'')',' "',column_name,'"')
                            when data_type in ('date','datetime','timestamp') then
                              -- Force ISO 8601 rendering of value 
                              concat('DATE_FORMAT(convert_tz("', column_name, '", @@session.time_zone, ''+00:00''),''%Y-%m-%dT%T.%fZ'')',' "',column_name,'"')
                            when data_type = 'bit' then 
                              concat('conv("', column_name, '",10,2) "',column_name,'"')
                            when data_type = 'year' then
                              -- Prevent rendering of value as base64:type13: 
                              concat('CAST("', column_name, '"as DECIMAL) "',column_name,'"')
                            when data_type in ('point','linestring','polygon','geometry','multipoint','multilinestring','multipolygon','geomcollection') then
                              -- Force ${this.spatialFormat} rendering of value
                              concat('${this.dbi.SPATIAL_SERIALIZER}"', column_name, '") "',column_name,'"')
                            when data_type = 'float' then
                              -- Render Floats with greatest possible precision 
                             concat('cast("',column_name,'" as DOUBLE) "',column_name,'"')
						    ${ this.dbi.MYSQL2_DOUBLE_ISSUE ? 
                            `when data_type = 'double' then
                              -- Render Double as CHAR
							concat('cast("',column_name,'" as char(64)) "',column_name,'"')` : ''
							}
                            else
                              concat('"',column_name,'"')
                          end
                          order by ordinal_position separator ','
                     ) "CLIENT_SELECT_LIST"`;
    })();
    return this._SCHEMA_INFORMATION_SELECT_CLAUSE
  }   
  
  get SQL_INFORMATION_SCHEMA_FROM_CLAUSE() { return MySQLStatementLibrary.SQL_INFORMATION_SCHEMA_FROM_CLAUSE }
  
  get SQL_SCHEMA_INFORMATION() {
    this._SQL_SCHEMA_INFORMATION = this._SQL_SCHEMA_INFORMATION || (() => {       
      return `${this.SCHEMA_INFORMATION_SELECT_CLAUSE}${this.SQL_INFORMATION_SCHEMA_FROM_CLAUSE}` 
    })();
    return this._SQL_SCHEMA_INFORMATION
  }   

  constructor(dbi) {
    this.dbi = dbi
  }
  

}  

export { MySQLStatementLibrary as default }

const SQL_CONFIGURE_CONNECTION       = `SET AUTOCOMMIT = 0, TIME_ZONE = '+00:00',SESSION INTERACTIVE_TIMEOUT = 600000, WAIT_TIMEOUT = 600000, SQL_MODE='ANSI_QUOTES,PAD_CHAR_TO_FULL_LENGTH', GROUP_CONCAT_MAX_LEN = 1024000, GLOBAL LOCAL_INFILE = 'ON'`

const SQL_GET_CONNECTION_INFORMATION = `select version() "DATABASE_VERSION"`

const SQL_SHOW_SYSTEM_VARIABLES      = `show variables where Variable_name='lower_case_table_names'`;

const SQL_SYSTEM_INFORMATION         = `select database() "DATABASE_NAME", current_user() "CURRENT_USER", session_user() "SESSION_USER", version() "DATABASE_VERSION", @@version_comment "SERVER_VENDOR_ID", @@session.time_zone "SESSION_TIME_ZONE", @@character_set_server "SERVER_CHARACTER_SET", @@character_set_database "DATABASE_CHARACTER_SET", YADAMU_INSTANCE_ID() "YADAMU_INSTANCE_ID", YADAMU_INSTALLATION_TIMESTAMP() "YADAMU_INSTALLATION_TIMESTAMP"`;                     

const SQL_INFORMATION_SCHEMA_FROM_CLAUSE =
`   from information_schema.columns c, information_schema.tables t
  where t.table_name = c.table_name 
    and c.extra <> 'VIRTUAL GENERATED'
    and t.table_schema = c.table_schema
    and t.table_type = 'BASE TABLE'
    and t.table_schema = ?
      group by t.table_schema, t.table_name`;
     
 const SQL_CREATE_SAVE_POINT  = `SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

 const SQL_RESTORE_SAVE_POINT = `ROLLBACK TO SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

 const SQL_RELEASE_SAVE_POINT = `RELEASE SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

 const SQL_GET_MAX_ALLOWED_PACKET = `SELECT @@MAX_ALLOWED_PACKET`

 const SQL_SET_MAX_ALLOWED_PACKET = `SET GLOBAL MAX_ALLOWED_PACKET=${MySQLConstants.MAX_ALLOWED_PACKET}`
    
 const SQL_MYSQL2_DOUBLE_ISSUE = `select ? as "DOUBLE_VALUE"`

/*
**
** DDL replay. Statements marked POST_DATA (foreign keys and triggers) are applied after the data is loaded. DATA is not used by MySQL: the auto increment
** value is part of the table's DDL. A routine or trigger is created with the sql_mode and collation_connection it was created with, which the SQL_MODE marker records.
**
** The queries below are run without ANSI_QUOTES, so that SHOW CREATE quotes identifiers with backquotes, and use no double quotes.
**
*/

const POST_DATA_MARKER = '/* YADAMU:POST_DATA */ '
const DATA_MARKER      = '/* YADAMU:DATA */ '
const SQL_MODE_MARKER  = '/* YADAMU:SQL_MODE='

const SQL_DDL_TABLES =
`select TABLE_NAME
   from information_schema.TABLES
  where TABLE_SCHEMA = ?
    and TABLE_TYPE = 'BASE TABLE'
  order by TABLE_NAME`

// A view that uses another view in the same schema is created after it.
const SQL_DDL_VIEWS =
`select v.TABLE_NAME, u.TABLE_NAME DEPENDS_ON
   from information_schema.VIEWS v
   left join information_schema.VIEW_TABLE_USAGE u
     on u.VIEW_SCHEMA = v.TABLE_SCHEMA
    and u.VIEW_NAME = v.TABLE_NAME
    and u.TABLE_SCHEMA = v.TABLE_SCHEMA
    and exists (select 1 from information_schema.VIEWS d where d.TABLE_SCHEMA = u.TABLE_SCHEMA and d.TABLE_NAME = u.TABLE_NAME)
  where v.TABLE_SCHEMA = ?
  order by v.TABLE_NAME`

const SQL_DDL_ROUTINES =
`select ROUTINE_TYPE, ROUTINE_NAME
   from information_schema.ROUTINES
  where ROUTINE_SCHEMA = ?
  order by ROUTINE_TYPE, ROUTINE_NAME`

// Triggers are created in the order in which they fire, which recreates their action order.
const SQL_DDL_TRIGGERS =
`select TRIGGER_NAME, EVENT_OBJECT_TABLE
   from information_schema.TRIGGERS
  where TRIGGER_SCHEMA = ?
  order by EVENT_OBJECT_TABLE, ACTION_TIMING, EVENT_MANIPULATION, ACTION_ORDER`

// For the tables in a schema: the generated columns, which cannot be inserted, the spatial columns that are restricted to a spatial reference system, and the set columns,
// whose values are written as a comma separated list rather than as JSON.

// VECTOR_DIMENSIONS: a vector's CHARACTER_MAXIMUM_LENGTH is its size in bytes, 4 per float32 value.

const SQL_TARGET_TABLE_RESTRICTIONS =
`select c.TABLE_NAME, c.COLUMN_NAME, case when c.EXTRA in ('VIRTUAL GENERATED','STORED GENERATED') then 1 else 0 end IS_GENERATED, g.SRS_ID, case when c.DATA_TYPE = 'set' then 1 else 0 end IS_SET, case when c.DATA_TYPE = 'vector' then c.CHARACTER_MAXIMUM_LENGTH div 4 end VECTOR_DIMENSIONS
   from information_schema.COLUMNS c
   left join information_schema.ST_GEOMETRY_COLUMNS g
     on g.TABLE_SCHEMA = c.TABLE_SCHEMA
    and g.TABLE_NAME = c.TABLE_NAME
    and g.COLUMN_NAME = c.COLUMN_NAME
  where c.TABLE_SCHEMA = ?
    and (c.EXTRA in ('VIRTUAL GENERATED','STORED GENERATED') or g.SRS_ID is not null or c.DATA_TYPE in ('set','vector'))`

const SQL_TARGET_TABLE_RESTRICTIONS_57 =
`select c.TABLE_NAME, c.COLUMN_NAME, case when c.EXTRA in ('VIRTUAL GENERATED','STORED GENERATED') then 1 else 0 end IS_GENERATED, NULL SRS_ID, case when c.DATA_TYPE = 'set' then 1 else 0 end IS_SET, NULL VECTOR_DIMENSIONS
   from information_schema.COLUMNS c
  where c.TABLE_SCHEMA = ?
    and (c.EXTRA in ('VIRTUAL GENERATED','STORED GENERATED') or c.DATA_TYPE = 'set')`
