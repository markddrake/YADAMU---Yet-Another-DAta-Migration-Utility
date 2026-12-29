
import YadamuConstants                from '../../lib/yadamuConstants.js';
import MariadbConstants               from './mariadbConstants.js'

class MariadbStatementLibrary {
    
  // Until we have static constants

  static get SQL_CONFIGURE_CONNECTION()                       { return _SQL_CONFIGURE_CONNECTION }
  static get SQL_GET_CONNECTION_INFORMATION()                 { return _SQL_GET_CONNECTION_INFORMATION }
  static get SQL_SHOW_SYSTEM_VARIABLES()                      { return _SQL_SHOW_SYSTEM_VARIABLES }
  static get SQL_SYSTEM_INFORMATION()                         { return _SQL_SYSTEM_INFORMATION }
  static get SQL_GET_DLL_STATEMENTS()                         { return _SQL_GET_DLL_STATEMENTS }
  static get SQL_CREATE_SAVE_POINT()                          { return _SQL_CREATE_SAVE_POINT }  
  static get SQL_RESTORE_SAVE_POINT()                         { return _SQL_RESTORE_SAVE_POINT }
  static get SQL_RELEASE_SAVE_POINT()                         { return _SQL_RELEASE_SAVE_POINT }

  static get SQL_GET_MAX_ALLOWED_PACKET()                     { return _SQL_GET_MAX_ALLOWED_PACKET }
  static get SQL_SET_MAX_ALLOWED_PACKET()                     { return _SQL_SET_MAX_ALLOWED_PACKET }

  static get POST_DATA_MARKER()                               { return _POST_DATA_MARKER }
  static get DATA_MARKER()                                    { return _DATA_MARKER }
  static get SQL_MODE_MARKER()                                { return _SQL_MODE_MARKER }
  static get SQL_DDL_SEQUENCES()                              { return _SQL_DDL_SEQUENCES }
  static get SQL_DDL_TABLES()                                 { return _SQL_DDL_TABLES }
  static get SQL_DDL_SPATIAL_COLUMNS()                        { return _SQL_DDL_SPATIAL_COLUMNS }
  static get SQL_DDL_VIEWS()                                  { return _SQL_DDL_VIEWS }
  static get SQL_DDL_ROUTINES()                               { return _SQL_DDL_ROUTINES }
  static get SQL_DDL_TRIGGERS()                               { return _SQL_DDL_TRIGGERS }
  static get SQL_TARGET_TABLE_RESTRICTIONS()                  { return _SQL_TARGET_TABLE_RESTRICTIONS }

  get SQL_SCHEMA_INFORMATION() {
     this._SQL_SCHEMA_INFORMATION = this._SQL_SCHEMA_INFORMATION || (() => { 
       return `select c.table_schema "TABLE_SCHEMA"   
              ,c.table_name "TABLE_NAME"
              ,concat('[',group_concat(concat('"',column_name,'"') order by ordinal_position separator ','),']')  "COLUMN_NAME_ARRAY"
              ,concat(
                '[',
                 group_concat(
                   json_quote(case 
                                when cc.check_clause is not null then 
                                  'json'
                                when column_type = 'tinyint(1)' then 
                                  -- json_quote('${this.dbi.DATA_TYPES.storageOptions.TINYINT1_IS_BOOLEAN ? 'boolean' : 'tinyint(1)'}')
                                  '${this.dbi.DATA_TYPES.storageOptions.TINYINT1_IS_BOOLEAN ? 'boolean' : 'tinyint(1)'}'
                                when column_type = 'bit(1)' then 
                                  '${this.dbi.DATA_TYPES.storageOptions.BIT1_IS_BOOLEAN ? 'boolean' : 'bit(1)'}'
                                else 
                                  data_type
                              end
                             ) 
                    order by ordinal_position separator ','
                 ),
                 ']'
               ) "DATA_TYPE_ARRAY"
              ,concat(
                '[',
                group_concat(case 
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
                ),
                ']'
               ) "SIZE_CONSTRAINT_ARRAY"
              ,group_concat(
                    case 
                      when data_type in ('time') then
                         -- Force ISO 8601 rendering of value 
                         concat('DATE_FORMAT(convert_tz(addtime(''1970-01-01 00:00:00'',"', column_name, '"), @@session.time_zone, ''+00:00''),''%Y-%m-%dT%T.%fZ'')',' "',column_name,'"')
                      when data_type in ('date','datetime') then
                        -- Force ISO 8601 rendering of value 
                        concat('DATE_FORMAT(convert_tz("', column_name, '", @@session.time_zone, ''+00:00''),''%Y-%m-%dT%T.%fZ'')',' "',column_name,'"')
                      when data_type in ('date','datetime','timestamp') then
                        -- Force ISO 8601 rendering of value 
                        concat('case when "', column_name, '" is not null and convert_tz("', column_name, '", @@session.time_zone, ''+00:00'') is null then ''1970-01-01T00:00:00.000000Z''else DATE_FORMAT(convert_tz("', column_name, '", @@session.time_zone, ''+00:00''),''%Y-%m-%dT%T.%fZ'') end',' "',column_name,'"')
  					  when data_type = 'bit' then 
						concat('BIN("', column_name, '") "',column_name,'"')
                      when data_type = 'year' then
                        -- Prevent rendering of value as base64:type13: 
                        concat('CAST("', column_name, '"as DECIMAL) "',column_name,'"')
                      when data_type in ('geometry','point','linestring','polygon','multipoint','multilinestring','multipolygon','geometrycollection','geomcollection') then
                        -- Force ${this.spatialFormat} rendering of value
                        concat('${this.dbi.SPATIAL_SERIALIZER}"', column_name, '") "',column_name,'"')
                      when data_type in ('float') then
                        -- Render Floats with greatest possible precision 
                        -- Render Floats and Double as String 
                        concat('cast(cast("',column_name,'" as DOUBLE) as CHAR)"',column_name,'"')						
                      when data_type in ('double','bigint') then
                        -- Render Floats and Double as String 
                        concat('CAST("', column_name, '" as CHAR) "',column_name,'"')
                      -- when data_type in ('decimal') then
                        -- Render Decimals without trailing '0's
                        -- concat('CONVERT(0 + trim("',column_name,'"),CHAR) "',column_name,'"')
                      else
                        concat('"',column_name,'"')
                    end
                    order by ordinal_position separator ','
               ) "CLIENT_SELECT_LIST"
                from information_schema.columns c
                     left join information_schema.tables t
                        on t.table_name = c.table_name 
                       and t.table_schema = c.table_schema
                     left outer join information_schema.check_constraints cc
                        on cc.table_name = c.table_name 
                       and cc.constraint_schema = c.table_schema
                       and check_clause = concat('json_valid("',column_name,'")')  
               where c.extra <> 'VIRTUAL GENERATED'
                 and t.table_type = 'BASE TABLE'
                 and t.table_schema = ?
            group by t.table_schema, t.table_name`;
    })();
    return this._SQL_SCHEMA_INFORMATION
  }     

  constructor(dbi) {
    this.dbi = dbi
  }
}

export { MariadbStatementLibrary as default }

const _SQL_CONFIGURE_CONNECTION       = `SET AUTOCOMMIT = 0, TIME_ZONE = '+00:00',SESSION INTERACTIVE_TIMEOUT = 600000, WAIT_TIMEOUT = 600000, SQL_MODE='ANSI_QUOTES,PAD_CHAR_TO_FULL_LENGTH', GROUP_CONCAT_MAX_LEN = 1024000, GLOBAL LOCAL_INFILE = 'ON'`

const _SQL_GET_CONNECTION_INFORMATION = `select substring(version(),1,instr(version(),'-Maria')-1) "DATABASE_VERSION"`

const _SQL_SHOW_SYSTEM_VARIABLES      = `show variables where Variable_name='lower_case_table_names'`;

const _SQL_SYSTEM_INFORMATION         = `select database() "DATABASE_NAME", current_user() "CURRENT_USER", session_user() "SESSION_USER", version() "DATABASE_VERSION", @@version_comment "SERVER_VENDOR_ID", @@session.time_zone "SESSION_TIME_ZONE", @@character_set_server "SERVER_CHARACTER_SET", @@character_set_database "DATABASE_CHARACTER_SET", YADAMU_INSTANCE_ID() "YADAMU_INSTANCE_ID", YADAMU_INSTALLATION_TIMESTAMP() "YADAMU_INSTALLATION_TIMESTAMP"`;                     
 
const _SQL_CREATE_SAVE_POINT          = `SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

const _SQL_RESTORE_SAVE_POINT         = `ROLLBACK TO SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

const _SQL_RELEASE_SAVE_POINT         = `RELEASE SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

const _SQL_GET_MAX_ALLOWED_PACKET = `SELECT @@MAX_ALLOWED_PACKET`

const _SQL_SET_MAX_ALLOWED_PACKET = `SET GLOBAL MAX_ALLOWED_PACKET=${MariadbConstants.MAX_ALLOWED_PACKET}`

/*
**
** DDL generation (MariadbDBI.generateDDL). The driver returns each row as an array, so the columns are read by position.
**
*/

// A statement marked POST_DATA is applied after the data is loaded, one marked DATA after the data is loaded and never by a DDL_ONLY operation.

const _POST_DATA_MARKER = '/* YADAMU:POST_DATA */ '

const _DATA_MARKER      = '/* YADAMU:DATA */ '

// A statement marked '/* YADAMU:SQL_MODE=<sql_mode> COLLATION=<collation_connection> */ ' is executed with that sql_mode and collation_connection.

const _SQL_MODE_MARKER  = '/* YADAMU:SQL_MODE='

// [SEQUENCE_NAME]

const _SQL_DDL_SEQUENCES = `select TABLE_NAME from information_schema.TABLES where TABLE_SCHEMA = ? and TABLE_TYPE = 'SEQUENCE' order by TABLE_NAME`

// [TABLE_NAME]

const _SQL_DDL_TABLES = `select TABLE_NAME from information_schema.TABLES where TABLE_SCHEMA = ? and TABLE_TYPE = 'BASE TABLE' order by TABLE_NAME`

// [TABLE_NAME, COLUMN_NAME, SRID]: SHOW CREATE TABLE leaves out a spatial column's REF_SYSTEM_ID. GEOMETRY_COLUMNS reports the column's name as G_GEOMETRY_COLUMN.

const _SQL_DDL_SPATIAL_COLUMNS = `select G_TABLE_NAME, G_GEOMETRY_COLUMN, SRID from information_schema.GEOMETRY_COLUMNS where G_TABLE_SCHEMA = ? and SRID <> 0`

// [VIEW_NAME, VIEW_DEFINITION]: VIEW_DEFINITION qualifies a reference to a view with its schema, which is how the views a view uses are found.

const _SQL_DDL_VIEWS = `select TABLE_NAME, VIEW_DEFINITION from information_schema.VIEWS where TABLE_SCHEMA = ? order by TABLE_NAME`

// [ROUTINE_TYPE, ROUTINE_NAME]: packages exist only in Oracle mode, and are not exported.

const _SQL_DDL_ROUTINES = `select ROUTINE_TYPE, ROUTINE_NAME from information_schema.ROUTINES where ROUTINE_SCHEMA = ? and ROUTINE_TYPE in ('FUNCTION','PROCEDURE') order by ROUTINE_TYPE, ROUTINE_NAME`

// [TRIGGER_NAME, EVENT_OBJECT_TABLE]: SHOW CREATE TRIGGER leaves out FOLLOWS and PRECEDES, so the triggers are created in the order in which they fire.

const _SQL_DDL_TRIGGERS = `select TRIGGER_NAME, EVENT_OBJECT_TABLE from information_schema.TRIGGERS where TRIGGER_SCHEMA = ? order by EVENT_OBJECT_TABLE, ACTION_TIMING, EVENT_MANIPULATION, ACTION_ORDER`

// [TABLE_NAME, COLUMN_NAME, IS_GENERATED, SRID, IS_SET, VECTOR_DIMENSIONS]: a vector's CHARACTER_MAXIMUM_LENGTH is its size in bytes, 4 per float32 value.

const _SQL_TARGET_TABLE_RESTRICTIONS =
`select c.TABLE_NAME, c.COLUMN_NAME, case when c.IS_GENERATED = 'ALWAYS' then 1 else 0 end IS_GENERATED, g.SRID, case when c.DATA_TYPE = 'set' then 1 else 0 end IS_SET, case when c.DATA_TYPE = 'vector' then c.CHARACTER_MAXIMUM_LENGTH div 4 end VECTOR_DIMENSIONS
   from information_schema.COLUMNS c
        join information_schema.TABLES t
          on t.TABLE_SCHEMA = c.TABLE_SCHEMA and t.TABLE_NAME = c.TABLE_NAME and t.TABLE_TYPE = 'BASE TABLE'
        left join information_schema.GEOMETRY_COLUMNS g
          on g.G_TABLE_SCHEMA = c.TABLE_SCHEMA and g.G_TABLE_NAME = c.TABLE_NAME and g.G_GEOMETRY_COLUMN = c.COLUMN_NAME and g.SRID <> 0
  where c.TABLE_SCHEMA = ?
    and (c.IS_GENERATED = 'ALWAYS' or g.SRID is not null or c.DATA_TYPE in ('set','vector'))`
