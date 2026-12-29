
import { 
  performance 
}                               from 'perf_hooks';

						
import YadamuLibrary            from '../../lib/yadamuLibrary.js'
import YadamuSpatialLibrary     from '../../lib/yadamuSpatialLibrary.js'

import {
  DatabaseError,
  RejectedColumnValue
}                               from '../../core/yadamuException.js'

import YadamuDataTypes          from '../base/yadamuDataTypes.js'
import YadamuOutputManager      from '../base/yadamuOutputManager.js'

class MySQLOutputManager extends YadamuOutputManager {

  constructor(dbi,tableName,pipelineState,status,yadamuLogger) {
    super(dbi,tableName,pipelineState,status,yadamuLogger)
  }
   
  generateTransformations(dataTypes) {

    // Set up Transformation functions to be applied to the incoming rows
	
    let spatialFormat = this.SPATIAL_FORMAT	
	
    return dataTypes.map((dataType,idx) => { 
      const dataTypeDefinition = YadamuDataTypes.decomposeDataType(dataType);
      switch (dataTypeDefinition.type.toLowerCase()) {
        case this.dbi.DATA_TYPES.JSON_TYPE :
          return (col,idx) => {
            return typeof col === 'object' ? JSON.stringify(col) : col
          }
          break;
        case this.dbi.DATA_TYPES.MYSQL_VECTOR_TYPE: {
          // A vector is written as MySQL stores it, float32 values, little endian, which keeps every value exact: VECTOR_TO_STRING prints 6 significant digits, and
          // STRING_TO_VECTOR rejects subnormal values. It arrives as an array of numbers, or as the text of a JSON array, e.g. from a database that stores vectors as JSON.
          // MySQL rejects a vector with a value that is not finite, and without strict mode it stores a vector with more values than the column's dimension as an empty
          // value, with only a warning, so such rows are rejected instead. A vector can have fewer values than the dimension.
          const dimensions = this.tableInfo.vectorDimensions?.[idx]
          return (col,idx) => {
            let vector = col
            if (typeof col === 'string') {
              try {
                vector = JSON.parse(col)
              } catch (e) {
                throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col)
              }
            }
            if (!(Array.isArray(vector) || ArrayBuffer.isView(vector)) || Buffer.isBuffer(vector) || (vector.length === 0) || ((dimensions !== undefined) && (vector.length > dimensions))) {
              throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col)
            }
            const buffer = Buffer.alloc(vector.length * 4)
            for (let i = 0; i < vector.length; i++) {
              const value = (typeof vector[i] === 'number') ? Math.fround(vector[i]) : NaN
              if (!Number.isFinite(value)) {
                throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col)
              }
              buffer.writeFloatLE(value,i * 4)
            }
            return buffer
          }
        }
        case this.dbi.DATA_TYPES.MYSQL_SET_TYPE :
          // A set column in a table that already exists: the members arrive as a JSON array, or as its text, e.g. from a database that stores the set as a JSON string.
          return (col,idx) => {
            if ((typeof col === 'string') && col.startsWith('[')) {
              try {
                col = JSON.parse(col)
              } catch (e) {}
            }
            return Array.isArray(col) ? col.join(',') : col
          }
          break;
        case this.dbi.DATA_TYPES.GEOMETRY_TYPE:
  	    case this.dbi.DATA_TYPES.POINT_TYPE:
		case this.dbi.DATA_TYPES.LINE_TYPE:
		case this.dbi.DATA_TYPES.POLYGON_TYPE:
		case this.dbi.DATA_TYPES.MULTI_POINT_TYPE:
		case this.dbi.DATA_TYPES.MULTI_LINE_TYPE:
		case this.dbi.DATA_TYPES.MULTI_POLYGON_TYPE:
		case this.dbi.DATA_TYPES.GEOMETRY_COLLECTION_TYPE:
	      if (this.SPATIAL_FORMAT === 'GeoJSON') {
			/*
            return (col,idx) => {
              return typeof col === 'object' ? JSON.stringify(col) : col
            }
			*/
   		    // Row Mode operations have issues with GeoJSON content.
		    // Convert GeoJSON to WKB and change SpatialFormat to WKB.
			spatialFormat = 'WKB';
			return (col,idx) => {
              return YadamuSpatialLibrary.geoJSONtoWKB(col)
            }
          }
          return null;
        case this.dbi.DATA_TYPES.BOOLEAN_TYPE:
	      switch (this.dbi.DATA_TYPES.storageOptions.BOOLEAN_TYPE) {
			case 'tinyint(1)':
              return (col,idx) => {
                return YadamuLibrary.booleanToInt(col)
              }
			case 'bit(1)':
			default:
              return (col,idx) => {
                return YadamuLibrary.booleanToBit(col)
              }
		  }
          break; 
        case this.dbi.DATA_TYPES.DATE_TYPE:
        case this.dbi.DATA_TYPES.TIME_TYPE:
        case this.dbi.DATA_TYPES.DATETIME_TYPE:
        case this.dbi.DATA_TYPES.TIMESTAMP_TYPE:
          return (col,idx) => {
            // If the the input is a string, assume 8601 Format with "T" seperating Date and Time and Timezone specified as 'Z' or +00:00
            // Neeed to convert it into a format that avoiods use of convert_tz and str_to_date, since using these operators prevents the use of Bulk Insert.
            // Session is already in UTC so we safely strip UTC markers from timestamps
            if (col instanceof Date) {
              col = col.toISOString();
            }             
            col = col.substring(0,10) + ' '  + (col.endsWith('Z') ? col.substring(11).slice(0,-1) : (col.endsWith('+00:00') ? col.substring(11).slice(0,-6) : col.substring(11)))
            // Truncate fractional values to 6 digit precision
            // ### Consider rounding, but what happens at '9999-12-31 23:59:59.999999
			// Avoid Trailing spaces - Warning 4096 Details: Delimiter ' ' in position 10 in datetime value '2011-03-03 ' at row 1 is superfluous and is deprecated. Please remove.
            return col.substring(0,26).trim();
 		  }
 		  break;
        case this.dbi.DATA_TYPES.YEAR_TYPE:
          // A YEAR stored in an interval type arrives as a duration, P2026Y. Without strict mode MySQL stores a value outside 1901 to 2155 as 0, so the row is rejected instead.
          return (col,idx) => {
            if ((typeof col === 'string') && col.includes('P')) {
              const year = col.match(/^P(\d{4})Y$/)?.[1]
              if ((year === undefined) || (year < 1901) || (year > 2155)) {
                throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col)
              }
              return parseInt(year)
            }
            return col
          }
 		case this.dbi.DATA_TYPES.FLOAT_TYPE:
        case this.dbi.DATA_TYPES.DOUBLE_TYPE:
		  switch (this.dbi.INFINITY_MANAGEMENT) {
		    case 'REJECT':
              return (col, idx) => {
			    if (!isFinite(col)) {
			      throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col);
			    }
				return col;
		      }
		    case 'NULLIFY':
			  return (col, idx) => {
			    if (!isFinite(col)) {
                  this.LOGGER.warning([this.dbi.DATABASE_VENDOR,this.tableName],`Column "${this.tableInfo.columnNames[idx]}" contains unsupported value "${col}". Column nullified.`);
	  		      return null;
				}
			    return col
		      }   
			default:
			  return null;
	      }
 		case this.dbi.DATA_TYPES.VARCHAR_TYPE:
		case this.dbi.DATA_TYPES.MYSQL_TINYTEXT_TYPE:
		case this.dbi.DATA_TYPES.MYSQL_TEXT_TYPE:
		case this.dbi.DATA_TYPES.MYSQL_MEDIUMTEXT_TYPE:
		case this.dbi.DATA_TYPES.MYSQL_LONGTEXT_TYPE:
		  return (col,idx) => {
			if (typeof col === 'object') {
			  this.transformations[idx] = (col,idx) => {
				return JSON.stringify(col)
			  }
			  return JSON.stringify(col)
			}
			else {
			  this.transformations[idx] = null
			  return col
			}		  
		  }
       default :
          return null
      }
    })
	
	this.tableInfo._SPATIAL_FORMAT = spatialFormat
	
  }

  async setTableInfo(tableName) {
    await super.setTableInfo(tableName)
    this.tableInfo.args =  '(' + Array(this.tableInfo.columnCount).fill('?').join(',')  + ')'; 
  }
 
  checkColumnCount(row) {
	if (this.tableInfo?.includeColumn && (row?.length === this.tableInfo.includeColumn.length)) {
	  // The row has a value for every source column, including the generated columns that are not written.
	  return
	}
	super.checkColumnCount(row)
  }

  cacheRow(row) {
 
    // Apply transformations and cache transformed row.
	
	// Use forEach not Map as transformations are not required for most columns. 
	// Avoid uneccesary data copy at all cost as this code is executed for every column in every row.

    // this.LOGGER.trace([this.constructor.name,'YADAMU WRITER',this.PIPELINE_STATE.cached],'cacheRow()')    
	
	try {

	  if (this.tableInfo.includeColumn) {
		// MySQL fills in the target table's generated columns, so the source's values for them are not written.
		row = row.filter((value,idx) => { return this.tableInfo.includeColumn[idx] })
	  }
	  
      this.rowTransformation(row)

      // Rows mode requires an array of column values, rather than an array of rows.

      if (this.tableInfo.insertMode === 'Rows')  {
  	    this.batch.push(...row)
      }
      else {
       
	   this.batch.push(row)
      }

      this.PIPELINE_STATE.cached++
	  return this.skipTable;
	} catch (e) {
  	  if (e instanceof RejectedColumnValue) {
        this.LOGGER.warning([this.dbi.DATABASE_VENDOR,this.tableName],e.message);
        this.dbi.yadamu.REJECTION_MANAGER.rejectRow(this.tableName,row);
		this.PIPELINE_STATE.skipped++
        return
	  }
	  throw e
	}	
  }  

}

export { MySQLOutputManager as default }