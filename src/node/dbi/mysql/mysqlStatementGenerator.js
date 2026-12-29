
import path                     from 'path';

import YadamuLibrary            from '../../lib/yadamuLibrary.js'

import YadamuDataTypes          from '../base/yadamuDataTypes.js'
import YadamuStatementGenerator from '../base/yadamuStatementGenerator.js'

class MySQLStatementGenerator extends YadamuStatementGenerator {
  
  constructor(dbi, vendor, targetSchema, metadata, yadamuLogger) {  
    super(dbi, vendor, targetSchema, metadata, yadamuLogger)
  }

  async generateStatementCache() {    

    await this.init()

	/*
	**
	** Tables that already exist in the target schema, e.g. tables created from the source DDL, can have generated columns, which MySQL fills in, and spatial columns
	** restricted to a spatial reference system. The statements are generated without the generated columns, and includeColumn tells the output manager which of the
	** source's values to write. A value for a restricted spatial column is created with the column's SRID.
	**
	*/

	const restrictions = (this.targetSchema === '%%SCHEMA%%') ? {} : await this.dbi.getTargetTableRestrictions(this.targetSchema)
	const includeColumns = {}
	this.metadata = Object.fromEntries(Object.entries(this.metadata).map(([key,tableMetadata]) => {
	  const generatedColumns = restrictions[tableMetadata.tableName]?.generatedColumns || []
	  if (!tableMetadata.columnNames.some((columnName) => { return generatedColumns.includes(columnName) })) {
		return [key,tableMetadata]
	  }
	  const includeColumn = tableMetadata.columnNames.map((columnName) => { return !generatedColumns.includes(columnName) })
	  includeColumns[tableMetadata.tableName] = includeColumn
	  const writableColumns = {...tableMetadata}
	  Object.keys(writableColumns).forEach((key) => {
		if (Array.isArray(writableColumns[key]) && (writableColumns[key].length === includeColumn.length)) {
		  writableColumns[key] = writableColumns[key].filter((value,idx) => { return includeColumn[idx] })
		}
	  })
	  return [key,writableColumns]
	}))
	
	/*
	**
	** The VECTOR type was added in MySQL 9.0. An older version stores a MySQL vector as JSON. A copy from MySQL creates the table with the source's own type names, so the
	** type is changed in the metadata.
	**
	*/

	if (!this.dbi.VECTOR_SUPPORTED) {
	  const isVector = (dataType) => { return YadamuDataTypes.decomposeDataType(dataType).type.toLowerCase() === 'vector' }
	  this.metadata = Object.fromEntries(Object.entries(this.metadata).map(([key,tableMetadata]) => {
	    if ((tableMetadata.vendor !== this.dbi.DATABASE_VENDOR) || !tableMetadata.dataTypes.some(isVector)) {
		  return [key,tableMetadata]
		}
		return [key,{
		  ...tableMetadata
		, dataTypes       : tableMetadata.dataTypes.map((dataType) => { return isVector(dataType) ? this.dbi.DATA_TYPES.JSON_TYPE : dataType })
		, sizeConstraints : tableMetadata.sizeConstraints.map((sizeConstraint,idx) => { return isVector(tableMetadata.dataTypes[idx]) ? [] : sizeConstraint })
		}]
	  }))
	}

    const options = {
	  spatialFormat        : this.SPATIAL_FORMAT
	, circleFormat         : this.dbi.INBOUND_CIRCLE_FORMAT
	, booleanStorageOption : this.dbi.DATA_TYPES.storageOptions.BOOLEAN_TYPE
	, xmlStorageOption     : this.dbi.DATA_TYPES.storageOptions.XML_TYPE
	}

	const vendorTypeMappings = Array.from(this.TYPE_MAPPINGS.entries())
	
	const sqlStatement = `SET @RESULTS = '{}'; CALL GENERATE_STATEMENTS(?,?,?,?,@RESULTS); SELECT @RESULTS "INSERT_INFORMATION"`;                       
    let results = await this.dbi.executeSQL(sqlStatement,[JSON.stringify({metadata : this.metadata}),JSON.stringify(vendorTypeMappings),this.targetSchema, JSON.stringify(options)]);

    // this.debugStatementGenerator(options,null)

    results = results.pop();
    let statementCache = JSON.parse(results[0].INSERT_INFORMATION)

    // this.debugStatementGenerator(options,statementCache)

	if (statementCache === null) {
      statementCache = {}      
    }
    else {
      const tables = Object.keys(this.metadata); 
      const ddlStatements = tables.map((table,idx) => {
        const tableMetadata = this.metadata[table];
        this.SPATIAL_FORMAT = this.getSpatialFormat(tableMetadata)

		const tableName = tableMetadata.tableName;
        const tableInfo = statementCache[tableName];
		tableInfo.columnNames = tableMetadata.columnNames
        tableInfo.columnMappings = tableMetadata.source?.columnMappings || {}
		if (includeColumns[tableName]) {
		  // Rows still arrive with a value for every source column.
		  tableInfo.includeColumn = includeColumns[tableName]
		}
		const srids = restrictions[tableName]?.srids || {}
		const setColumns = restrictions[tableName]?.setColumns || []
		tableInfo.targetDataTypes = tableInfo.targetDataTypes.map((dataType,idx) => { return setColumns.includes(tableInfo.columnNames[idx]) ? this.dbi.DATA_TYPES.MYSQL_SET_TYPE : dataType })
		// A vector column in a table that already exists decides the type, so a vector that arrives as JSON, e.g. from a database that stores vectors as JSON, is written as a vector.
		const vectorColumns = restrictions[tableName]?.vectorColumns || {}
		tableInfo.targetDataTypes = tableInfo.targetDataTypes.map((dataType,idx) => { return vectorColumns.hasOwnProperty(tableInfo.columnNames[idx]) ? `${this.dbi.DATA_TYPES.MYSQL_VECTOR_TYPE}(${vectorColumns[tableInfo.columnNames[idx]]})` : dataType })
		const srid = (idx) => { return srids.hasOwnProperty(tableInfo.columnNames[idx]) ? `,${srids[tableInfo.columnNames[idx]]}` : '' }
		
		const dataTypes = YadamuDataTypes.decomposeDataTypes(tableInfo.targetDataTypes)
		// The output manager checks that a vector has no more values than its dimension.
		tableInfo.vectorDimensions = dataTypes.map((dataType) => { return ((dataType.type.toLowerCase() === this.dbi.DATA_TYPES.MYSQL_VECTOR_TYPE) && (Number(dataType.length) > 0)) ? Number(dataType.length) : undefined })
		
        tableInfo.insertMode      = 'Batch';
        tableInfo._BATCH_SIZE     = this.dbi.BATCH_SIZE
        tableInfo._SPATIAL_FORMAT = this.SPATIAL_FORMAT

        /*
        **
        ** Avoid use of Iterative Mode where possible due to significant performance impact.
        **
        */

        const setOperators = dataTypes.map((dataType,idx) => {
	      if (YadamuLibrary.compareVersions(this.dbi.DATABASE_VERSION,'8.0.19') < 0) {
            switch (dataType.type) {
              case this.dbi.DATA_TYPES.POINT_TYPE:
			  case this.dbi.DATA_TYPES.LINE_TYPE:
			  case this.dbi.DATA_TYPES.POLYGON_TYPE:
			  case this.dbi.DATA_TYPES.GEOMETRY_TYPE:
			  case this.dbi.DATA_TYPES.MULTIPOINT_TYPE:
			  case this.dbi.DATA_TYPES.MULTILINE_TYPE:
			  case this.dbi.DATA_TYPES.MULTPOLYGON_TYPE:
			  case this.dbi.DATA_TYPES.GEOMETRY_COLLECTION_TYPE:
			  case this.dbi.DATA_TYPES.SPATIAL_TYPE:
                tableInfo.insertMode = 'Iterative'; 
                switch (this.SPATIAL_FORMAT) {
                  case "WKB":
                  case "EWKB":
                    return ' "' + tableInfo.columnNames[idx] + '"' + ` = ST_GeomFromWKB(?${srid(idx)})`;
                    break;
                  case "WKT":
                  case "EWRT":
                    return ' "' + tableInfo.columnNames[idx] + '"' + ` = ST_GeomFromText(?${srid(idx)})`;
                    break;
                  case "GeoJSON":
                    return ' "' + tableInfo.columnNames[idx] + '"' + ` = ST_GeomFromGeoJSON(?${srid(idx) ? `,1${srid(idx)}` : ''})`;
                    break;
                  default:
                    return ' "' + tableInfo.columnNames[idx] + '"' + ` = ST_GeomFromWKB(?${srid(idx)})`;
                }              
			  case 'bit':
                this.tableInfo.insertMode = 'Iterative';
      	        return 'conv(?,2,10)+0';
              default:
                return ' "' + tableInfo.columnNames[idx] + '" = ?'
            }
          }
          else {
            switch (dataType.type) {
              case this.dbi.DATA_TYPES.POINT_TYPE:
			  case this.dbi.DATA_TYPES.LINE_TYPE:
			  case this.dbi.DATA_TYPES.POLYGON_TYPE:
			  case this.dbi.DATA_TYPES.GEOMETRY_TYPE:
			  case this.dbi.DATA_TYPES.MULTIPOINT_TYPE:
			  case this.dbi.DATA_TYPES.MULTILINE_TYPE:
			  case this.dbi.DATA_TYPES.MULTPOLYGON_TYPE:
			  case this.dbi.DATA_TYPES.GEOMETRY_COLLECTION_TYPE:
			  case this.dbi.DATA_TYPES.SPATIAL_TYPE:
                tableInfo.insertMode = 'Rows';  
                switch (this.SPATIAL_FORMAT) {
                  case "WKB":
                  case "EWKB":
                    return `ST_GeomFromWKB(?${srid(idx)})`;
                    break;
                  case "WKT":
                  case "EWRT":
                    return `ST_GeomFromText(?${srid(idx)})`;
                    break;			
                  case "GeoJSON":
				    // GeojSON recoded as WKB inMySQLOutput Manager
 				    /*
                    return 'ST_GeomFromGeoJSON(?)';
                    break;
				    */
                  default:
                    return `ST_GeomFromWKB(?${srid(idx)})`;
                }              
			  case 'bit':
                tableInfo.insertMode = 'Rows';  
      	        return `conv(rpad(?,${dataType.length},'0'),2,10)+0`;
              default:
                return '?'
            }
          }
        }) 

        tableInfo.rowConstructor = `(${setOperators.join(',')})`
        switch (tableInfo.insertMode) {
          case 'Batch':
            tableInfo.dml = tableInfo.dml.substring(0,tableInfo.dml.indexOf(') select')+1) + `  values `;
            break;
          case 'Rows':
            tableInfo.dml = tableInfo.dml.substring(0,tableInfo.dml.indexOf(') select')+1) + `  values `;
            break;
          case 'Iterative':
            tableInfo.dml = tableInfo.dml.substring(0,tableInfo.dml.indexOf('(')) + ` set ` + setOperators.join(',');
            break;
        }

     
        if (tableMetadata.dataFile) {
		  const loadColumnNames = []
		  const setOperations = []
          const copyOperators = dataTypes.map((dataType,idx) => {
			const psuedoColumnName = `@YADAMU_${String(idx+1).padStart(3,"0")}`
   	        loadColumnNames.push(psuedoColumnName);
		    setOperations.push(`"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, ${psuedoColumnName})`)
			switch (dataType.type.toLowerCase()) {
              case this.dbi.DATA_TYPES.POINT_TYPE:
			  case this.dbi.DATA_TYPES.LINE_TYPE:
			  case this.dbi.DATA_TYPES.POLYGON_TYPE:
			  case this.dbi.DATA_TYPES.GEOMETRY_TYPE:
			  case this.dbi.DATA_TYPES.MULTIPOINT_TYPE:
			  case this.dbi.DATA_TYPES.MULTILINE_TYPE:
			  case this.dbi.DATA_TYPES.MULTPOLYGON_TYPE:
			  case this.dbi.DATA_TYPES.GEOMETRY_COLLECTION_TYPE:
			  case this.dbi.DATA_TYPES.SPATIAL_TYPE:
			    let spatialFunction
                switch (this.SPATIAL_FORMAT) {
                  case "WKB":
                  case "EWKB":
                    spatialFunction = `ST_GeomFromWKB(UNHEX(${psuedoColumnName})${srid(idx)})`;
                    break;
                  case "WKT":
                  case "EWRT":
                    spatialFunction = `ST_GeomFromText(${psuedoColumnName}${srid(idx)})`;
                    break;
                  case "GeoJSON":
                    spatialFunction = `ST_GeomFromGeoJSON(${psuedoColumnName}${srid(idx) ? `,1${srid(idx)}` : ''})`;
                    break;
                  default:
                    return `ST_GeomFromWKB(UNHEX(${psuedoColumnName})${srid(idx)})`;
				}
                setOperations[idx] = `"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, ${spatialFunction})`
			    break
              case this.dbi.DATA_TYPES.BINARY_TYPE:
              case this.dbi.DATA_TYPES.VARBINARY_TYPE:
              case this.dbi.DATA_TYPES.BLOB_TYPE:
              case this.dbi.DATA_TYPES.MYSQL_TINYBLOB_TYPE:
              case this.dbi.DATA_TYPES.MYSQL_MEDIUMBLOB_TYPE:
              case this.dbi.DATA_TYPES.MYSQL_BLOB_TYPE:
              case this.dbi.DATA_TYPES.MYSQL_LONGBLOB_TYPE:
                setOperations[idx] = `"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, UNHEX(${psuedoColumnName}))`
			    break;
              case this.dbi.DATA_TYPES.MYSQL_VECTOR_TYPE: {
                // A vector is staged as the text of a JSON array. STRING_TO_VECTOR reads a normal value exactly, but rejects a subnormal value, so a subnormal value's
                // float32 bits are made from the value: its sign and its value in units of 2^-149, reversed to little endian. The values are joined in their order in the array.
                // The subquery reads JSON_TABLE directly: LOAD DATA would build a derived table over the row's variable only once, and give every row the first row's vector.
                // Without strict mode MySQL stores a vector with more values than the column's dimension as an empty value, with only a warning, so such a vector is sent
                // to STRING_TO_VECTOR('[]'), which fails the load.
                const vector = `(select cast(group_concat(case when x = 0 or abs(x) >= 1.1754943508222875e-38 then cast(STRING_TO_VECTOR(concat('[',s,']')) as binary) else reverse(unhex(lpad(hex(round(abs(x) * pow(2,149)) + if(x < 0, 2147483648, 0)),8,'0'))) end order by n separator '') as binary) from JSON_TABLE(${psuedoColumnName},'$[*]' columns (n for ordinality, s varchar(64) path '$', x double path '$')) jt)`
                const dimensions = tableInfo.vectorDimensions[idx]
                setOperations[idx] = `"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, ${(dimensions === undefined) ? vector : `IF(JSON_LENGTH(${psuedoColumnName}) > ${dimensions}, cast(STRING_TO_VECTOR('[]') as binary), ${vector})`})`
			    break;
              }
              case this.dbi.DATA_TYPES.MYSQL_SET_TYPE:
                // The members of a set are staged as a JSON array, or as a comma separated list. CAST AS JSON normalizes the white space between the array's strings. A member cannot contain a
                // comma, so joining the strings with a comma leaves one JSON string. An empty array is the empty set, which is not the same as null.
                setOperations[idx] = `"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, IF(LEFT(TRIM(${psuedoColumnName}),1) = '[' AND JSON_VALID(${psuedoColumnName}), JSON_UNQUOTE(REPLACE(SUBSTRING(CAST(CAST(${psuedoColumnName} AS JSON) AS CHAR),2,CHAR_LENGTH(CAST(CAST(${psuedoColumnName} AS JSON) AS CHAR))-2),'", "',',')), ${psuedoColumnName}))`
			    break;
              case this.dbi.DATA_TYPES.TIME_TYPE:
                setOperations[idx] = `"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, IF(INSTR(${psuedoColumnName},'.') > 0,str_to_date(${psuedoColumnName},'%Y-%m-%dT%T.%f'),str_to_date(${psuedoColumnName},'%Y-%m-%dT%T')))`
			    break;
              case this.dbi.DATA_TYPES.DATETIME_TYPE:
              case this.dbi.DATA_TYPES.TIMESTAMP_TYPE:
                setOperations[idx] = `"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, IF(INSTR(${psuedoColumnName},'.') > 0,str_to_date(${psuedoColumnName},'%Y-%m-%dT%T.%f'),str_to_date(${psuedoColumnName},'%Y-%m-%dT%T')))`
			    break;
              case this.dbi.DATA_TYPES.TINYINT_TYPE:
                switch (true) {
                  case ((dataType.length === 1) && this.dbi.DATA_TYPES.storageOptions.TINYINT1_IS_BOOLEAN):
                    setOperations[idx] = `"${tableInfo.columnNames[idx]}" = IF(CHAR_LENGTH(${psuedoColumnName}) = 0, NULL, IF(${psuedoColumnName} = 'true',1,0))`
				    break;
				}
                break;				 
	          default:
			}
		  })
		  
		  if (tableInfo.includeColumn) {
		    // The data file has a value for every source column: read the values of the generated columns into variables that are not used.
		    let next = 0
		    loadColumnNames.splice(0,loadColumnNames.length,...tableInfo.includeColumn.map((include,idx) => { return include ? loadColumnNames[next++] : `@YADAMU_SKIP_${String(idx+1).padStart(3,"0")}` }))
		  }

		  // Partitioned Tables need one entry per partition 
		  
          if (tableMetadata.hasOwnProperty('partitionCount')) {
	  	    tableInfo.copy = tableMetadata.dataFile.map((filename,idx) => {
			  return  {
	            dml             : `load data infile '${filename.split(path.sep).join(path.posix.sep)}' into table "${this.targetSchema}"."${tableName}" character set UTF8 fields terminated by ',' optionally enclosed by '"' ESCAPED BY '"' lines terminated by '\n' (${loadColumnNames.join(",")}) SET ${setOperations.join(",")}`
			  , partitionCount  : tableMetadata.partitionCount
			  , partitionID     : idx+1
	          }
			})
		  }
		  else {
	    	tableInfo.copy = {
	           dml         : `load data infile '${tableMetadata.dataFile.split(path.sep).join(path.posix.sep)}' into table "${this.targetSchema}"."${tableName}" character set UTF8 fields terminated by ',' optionally enclosed by '"' ESCAPED BY '"' lines terminated by '\n' (${loadColumnNames.join(",")}) SET ${setOperations.join(",")}`
	        }
		  }
        }       
        return tableInfo.ddl;
      });
    }
	return statementCache;
  }
 
}

export { MySQLStatementGenerator as default }