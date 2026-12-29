
import path                     from 'path';

import sql                      from 'mssql';

import YadamuDataTypes          from '../base/yadamuDataTypes.js'
import YadamuStatementGenerator from '../base/yadamuStatementGenerator.js'

class MsSQLStatementGenerator extends YadamuStatementGenerator {
  
  constructor(dbi, vendor, targetSchema, metadata, yadamuLogger) {  
    super(dbi, vendor, targetSchema, metadata, yadamuLogger)
  }

  // SQL Server's tinyint is unsigned (0 to 255). Teradata's BYTEINT is signed (-128 to 127), so it becomes a smallint.

  get TYPE_MAPPINGS() {
    if (this._TYPE_MAPPINGS === undefined) {
      const typeMappings = super.TYPE_MAPPINGS
      if (this.SOURCE_VENDOR === 'Teradata') {
        typeMappings.set(this.SOURCE_DATA_TYPES.TINYINT_TYPE,this.dbi.DATA_TYPES.SMALLINT_TYPE)
      }
    }
    return this._TYPE_MAPPINGS
  }
    
  bulkSupported(dataTypes) {
    
	for (const dataType of dataTypes) {
      switch (dataType.type.toLowerCase()) {
        case this.dbi.DATA_TYPES.GEOGRAPHY_TYPE:
          // TypeError: parameter.type.validate is not a function
          return false;
	    case this.dbi.DATA_TYPES.GEOMETRY_TYPE:
          // TypeError: parameter.type.validate is not a function
          return false;
	    case this.dbi.DATA_TYPES.XML_TYPE:1
          // Unsupported Data Type for BCP
          return false;		
        /*
 	    ** Upload images as VarBinary(MAX). Convert data to Buffer. This enables bulk upload and avoids Collation issues...
	    **
		
        case this.dbi.DATA_TYPES.image':
           return false;
		  
	    **
        */
      }
    }
    return true
   
  }
  
  /*
  **
  ** BULK INSERT cannot convert some of the values in the data file: 'true' and 'false' to bit, WKT or WKB to geography and geometry, and a path to hierarchyid.
  ** It also discards the white space in an XML document. A table with one of these columns is loaded into a staging table, where they are text, and inserted
  ** from there with the conversions that the prepared statements use.
  **
  ** The data files are UTF-8. Which code page BULK INSERT assumes depends on the version and the operating system, and CODEPAGE = '65001' is not supported on
  ** Linux. CODEPAGE = 'RAW' loads the bytes as they are into a column with a UTF-8 collation, so a table with character columns is also loaded through a staging
  ** table. SQL Server 2017 and earlier do not have UTF-8 collations.
  **
  ** Any other table is loaded directly.
  **
  */

  isCharacterType(dataType) {
	return /^n?(?:var)?char\b|^n?text\b/i.test(dataType)
  }

  getCopyConversion(dataTypeDefinition,columnName) {
	const column = `"${columnName}"`
	switch (dataTypeDefinition.type.toLowerCase()) {
	  case this.dbi.DATA_TYPES.BOOLEAN_TYPE:
	    return `cast(nullif(${column},'') as bit)`
	  case this.dbi.DATA_TYPES.MSSQL_HIERARCHY_ID_TYPE:
	    return `cast(${column} as hierarchyid)`
	  case this.dbi.DATA_TYPES.XML_TYPE:
	    return `convert(xml,cast(${column} as nvarchar(max)),1)`
	  case this.dbi.DATA_TYPES.GEOGRAPHY_TYPE:
	  case this.dbi.DATA_TYPES.GEOMETRY_TYPE:
	    const spatialType = dataTypeDefinition.type.toLowerCase()
		switch (this.SPATIAL_FORMAT) {
		  case "WKT":
		  case "EWKT":
		    return `${spatialType}::STGeomFromText(nullif(${column},''),4326)`
		  default:
		    return `${spatialType}::STGeomFromWKB(convert(varbinary(max),nullif(${column},''),2),4326)`
		}
	  default:
	    return undefined
	}
  }

  generateCopyStatement(tableName,tableInfo,dataTypeDefinitions,dataFileColumns,dataFile) {

	const targetTable = `"${this.targetSchema}"."${tableName}"`
	const utf8Staging = this.dbi.DATABASE_VERSION >= 15
	const codepage = utf8Staging ? `, CODEPAGE = 'RAW'` : ''
	// KEEPIDENTITY: an existing table, e.g. one created from the source's DDL, can have an identity column, which takes the values in the data file.
	const bulkInsert = (table) => { return `bulk insert ${table} from '${dataFile.split(path.sep).join(path.posix.sep)}' WITH ( MAXERRORS = ${this.dbi.TABLE_MAX_ERRORS}, KEEPNULLS, KEEPIDENTITY, FORMAT = 'CSV', FIELDTERMINATOR = ',', ROWTERMINATOR = '\n'${codepage})` }

	const conversions = dataTypeDefinitions.map((dataTypeDefinition,idx) => { return this.getCopyConversion(dataTypeDefinition,tableInfo.columnNames[idx]) })
	const isText = (idx) => { return (idx < 0) || (conversions[idx] !== undefined) || (tableInfo.targetDataTypes[idx].toLowerCase() === this.dbi.DATA_TYPES.JSON_TYPE) || this.isCharacterType(tableInfo.targetDataTypes[idx]) }
	if (conversions.every((conversion,idx) => { return conversion === undefined && !(utf8Staging && isText(idx)) })) {
	  return bulkInsert(targetTable)
	}

	// The staging table has every column in the data file, including any that SQL Server fills in in the target table.
	const stagingColumns = dataFileColumns.map((columnName) => {
	  const idx = tableInfo.columnNames.indexOf(columnName)
	  const dataType = !isText(idx)
	                 ? tableInfo.targetDataTypes[idx]
					 : utf8Staging
					 ? 'varchar(max) collate Latin1_General_100_CS_AS_SC_UTF8'
					 : `${(idx >= 0) && this.isCharacterType(tableInfo.targetDataTypes[idx]) ? tableInfo.targetDataTypes[idx] : 'nvarchar(max)'} collate database_default`
	  // An empty value is loaded as NULL into a column that accepts nulls, and as an empty string into a column that does not.
	  return `"${columnName}" ${dataType} ${(conversions[idx] === undefined) && tableInfo.notNullColumns.includes(columnName) ? 'not null' : 'null'}`
	})
	const columnList = tableInfo.columnNames.map((columnName) => { return `"${columnName}"` }).join(',')
	const selectList = tableInfo.columnNames.map((columnName,idx) => { return conversions[idx] || `"${columnName}"` }).join(',')
	const insert = `insert into ${targetTable} (${columnList}) select ${selectList} from "#YADAMU_COPY"`
	return [
	  `set nocount on`
	, `create table "#YADAMU_COPY" (${stagingColumns.join(',')})`
	, bulkInsert('"#YADAMU_COPY"')
	, `set nocount off`
	, tableInfo.identityInsertTable ? `set identity_insert ${targetTable} on; ${insert}; set identity_insert ${targetTable} off` : insert
	, `drop table "#YADAMU_COPY"`
	].join('; ')
  }

  getMetadata() {
	return JSON.stringify({metadata : this.metadata})
  }

  getSourceTypeMappings() {
	 return JSON.stringify(Array.from(this.TYPE_MAPPINGS.entries()))
  }
  
  async generateStatementCache () {

    await this.init()

	/*
	**
	** Tables that already exist in the target schema, e.g. tables created from the source DDL, can have computed and rowversion columns, which SQL Server fills in,
	** and identity columns. The statements are generated without the computed and rowversion columns, and includeColumn tells the output manager which of the
	** source's values to write.
	**
	*/

	const restrictions = (this.targetSchema === '%%SCHEMA%%') ? {} : await this.dbi.getTargetTableRestrictions(this.targetSchema)
	const includeColumns = {}
	const dataFileColumns = Object.fromEntries(Object.values(this.metadata).map((tableMetadata) => { return [tableMetadata.tableName,tableMetadata.columnNames] }))
	this.metadata = Object.fromEntries(Object.entries(this.metadata).map(([key,tableMetadata]) => {
	  const generatedColumns = restrictions[tableMetadata.tableName]?.generatedColumns || []
	  if (generatedColumns.length === 0) {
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

    const args = {
	        inputs: [{
              name: 'METADATA',        type: sql.NVARCHAR, value: this.getMetadata()
			},{
              name: 'TYPE_MAPPINGS',   type: sql.NVARCHAR, value: this.getSourceTypeMappings()
			},{
			  name: 'TARGET_DATABASE', type: sql.VARCHAR,  value: this.targetSchema
			},{
              name: 'SPATIAL_FORMAT',  type: sql.NVARCHAR, value: this.SPATIAL_FORMAT
	        },{ 
			  name: 'DB_COLLATION',    type: sql.NVARCHAR, value: this.dbi.DB_COLLATION
			}]
	      }
    
	// console.log(args)

    let results = await this.dbi.execute('master.dbo.sp_GENERATE_STATEMENTS',args,'SQL_STATEMENTS')
    results = results.output[Object.keys(results.output)[0]]
	const statementCache = JSON.parse(results)
	
    // this.debugStatementGenerator(null,statementCache)

	const tables = Object.keys(this.metadata); 
    const ddlStatements = tables.map((table,idx) => {
      const tableMetadata = this.metadata[table];
      this.SPATIAL_FORMAT = this.getSpatialFormat(tableMetadata)
	  
      const tableName = tableMetadata.tableName;
      statementCache[tableName] = statementCache[tableName]
      const tableInfo = statementCache[tableName]; 

      tableInfo.columnNames = tableMetadata.columnNames
	  tableInfo.notNullColumns = restrictions[tableName]?.notNullColumns || []
	  if (includeColumns[tableName]) {
		tableInfo.includeColumn = includeColumns[tableName]
		// Rows still arrive with a value for every source column.
		tableInfo.columnCount = tableInfo.includeColumn.length
	  }
	  // A table that does not exist yet is created here with the source's rowversion columns, which SQL Server fills in: the DDL keeps them and the inserts leave them out.
	  const isRowVersion = (dataType) => { return dataType.toLowerCase() === this.dbi.DATA_TYPES.MSSQL_ROWVERSION_TYPE }
	  if (!tableInfo.includeColumn && tableInfo.targetDataTypes.some(isRowVersion)) {
		tableInfo.includeColumn = tableInfo.targetDataTypes.map((dataType) => { return !isRowVersion(dataType) })
		tableInfo.columnCount = tableInfo.includeColumn.length
		tableInfo.columnNames = tableInfo.columnNames.filter((columnName,idx) => { return tableInfo.includeColumn[idx] })
		tableInfo.targetDataTypes = tableInfo.targetDataTypes.filter((dataType,idx) => { return tableInfo.includeColumn[idx] })
		tableInfo.dml = `insert into "${this.targetSchema}"."${tableName}" (${tableInfo.columnNames.map((columnName) => { return `"${columnName}"` }).join(',')}) select`
	  }
      // msssql requires type and length information when generating a prepared statement.
      const dataTypeDefinitions  = YadamuDataTypes.decomposeDataTypes(tableInfo.targetDataTypes)
      tableInfo.columnMappings = tableMetadata.source?.columnMappings || {}

      tableInfo._BATCH_SIZE     = this.dbi.BATCH_SIZE
      tableInfo._SPATIAL_FORMAT = this.SPATIAL_FORMAT
	  
      // Create table before attempting to Prepare Statement..
      tableInfo.dml = tableInfo.dml.substring(0,tableInfo.dml.indexOf(') select')+1) + "\nVALUES (";
      dataTypeDefinitions.forEach((dataTypeDefinition,idx) => {
        switch(dataTypeDefinition.type) {
          case this.dbi.DATA_TYPES.IMAGE_TYPE:
		    // Upload images as VarBinary(MAX). Convert data to Buffer. This enables BCP Operations and avoids Collation issues...
            tableInfo.dml = tableInfo.dml + 'convert(image,@C' + idx + ')' + ','
            break;
          case this.dbi.DATA_TYPES.XML_TYPE:
            tableInfo.dml = tableInfo.dml + 'convert(XML,@C' + idx + ',1)' + ','
            break;
          case this.dbi.DATA_TYPES.GEOGRAPHY_TYPE:
            switch (this.SPATIAL_FORMAT) {
               case "WKT":
               case "EWKT":
                 tableInfo.dml = tableInfo.dml + 'geography::STGeomFromText(@C' + idx + ',4326)' + ','
                 break
               case "WKB":
               case "EWKB":
                 tableInfo.dml = tableInfo.dml + 'geography::STGeomFromWKB(@C' + idx + ',4326)' + ','
                 break
			   case "GeoJSON":
                 tableInfo.dml = tableInfo.dml + 'geography::STGeomFromText(@C' + idx + ',4326)' + ','
                 break
               default:
                 tableInfo.dml = tableInfo.dml + 'geography::STGeomFromWKB(@C' + idx + ',4326)' + ','
            }    
            break;          
          case this.dbi.DATA_TYPES.GEOMETRY_TYPE:
            switch (this.SPATIAL_FORMAT) {
               case "WKT":
               case "EWKT":
                 tableInfo.dml = tableInfo.dml + 'geometry::STGeomFromText(@C' + idx + ',4326)' + ','
                 break
               case "WKB":
               case "EWKB":
                 tableInfo.dml = tableInfo.dml + 'geometry::STGeomFromWKB(@C' + idx + ',4326)' + ','
                 break
			   case "GeoJSON":
                 tableInfo.dml = tableInfo.dml + 'geometry::STGeomFromText(@C' + idx + ',4326)' + ','
                 break			   
               default:
                 tableInfo.dml = tableInfo.dml + 'geometry::STGeomFromWKB(@C' + idx + ',4326)' + ','
            }      
            break;            
    	  case this.dbi.DATA_TYPES.NUMERIC_TYPE:
		  case this.dbi.DATA_TYPES.DECIMAL_TYPE:
		    if ((dataTypeDefinition.length || 18) > 15) {
              tableInfo.dml = tableInfo.dml + 'cast(@C' + idx+ ` as ${tableInfo.targetDataTypes[idx]}),`
			  break;
		    }
            tableInfo.dml = tableInfo.dml + '@C' + idx+ ','
			break;
		  case this.dbi.DATA_TYPES.BIGINT_TYPE:
		    tableInfo.dml = tableInfo.dml + 'cast(@C' + idx+ ` as ${tableInfo.targetDataTypes[idx]}),`
			break;
          default: 
             tableInfo.dml = tableInfo.dml + '@C' + idx+ ','
        }
      })
	  
      tableInfo.dml = tableInfo.dml.slice(0,-1) + ")";
	  if (restrictions[tableName]?.identity) {
		// Inserts supply the source's identity values: a bulk insert keeps them without IDENTITY_INSERT (MsSQLDBI.bulkInsert turns it off after a failed one), iterative inserts set it in the statement.
		tableInfo.identityInsertTable = `"${this.targetSchema}"."${tableName}"`
		tableInfo.dml =`set identity_insert "${this.targetSchema}"."${tableName}" on; ${tableInfo.dml}; set identity_insert "${this.targetSchema}"."${tableName}" off`
	  }
 	  tableInfo.dataTypeDefinitions = dataTypeDefinitions
	  tableInfo.insertMode = this.bulkSupported(dataTypeDefinitions) ? 'BCP' : 'Iterative'

	  try {
	
		if (tableMetadata.dataFile) {
		  // A partitioned table has a data file, and a copy operation, for each partition.
		  const copyStatement = (dataFile) => { return this.generateCopyStatement(tableName,tableInfo,dataTypeDefinitions,dataFileColumns[tableName],dataFile) }
		  tableInfo.copy = Array.isArray(tableMetadata.dataFile)
		                 ? tableMetadata.dataFile.map((dataFile,idx) => { return { dml : copyStatement(dataFile), partitionCount : tableMetadata.dataFile.length, partitionID : idx+1 } })
		                 : { dml : copyStatement(tableMetadata.dataFile) }
        }  
        return tableInfo.ddl;
      } catch (e) {
        this.LOGGER.logException([`${this.constructor.name}`],e)
        this.LOGGER.writeDirect(`${tableInfo.ddl}`)
      } 
    });
    return statementCache;
  }
}

export { MsSQLStatementGenerator as default }
