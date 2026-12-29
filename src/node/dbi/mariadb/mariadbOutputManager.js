
import { 
  performance 
}                               from 'perf_hooks'

import YadamuLibrary            from '../../lib/yadamuLibrary.js'

import {
  DatabaseError,
  RejectedColumnValue
}                               from '../../core/yadamuException.js'
																				   
						
import YadamuDataTypes          from '../base/yadamuDataTypes.js'
import YadamuOutputManger       from '../base/yadamuOutputManager.js'

class MariadbOutputManger extends YadamuOutputManger {

  constructor(dbi,tableName,pipelineState,status,yadamuLogger) {
    super(dbi,tableName,pipelineState,status,yadamuLogger)
  }
  
  generateTransformations(dataTypes) {
	  
    // Set up Transformation functions to be applied to the incoming rows
	
	return dataTypes.map((dataType,idx) => {

      const dataTypeDefinition = YadamuDataTypes.decomposeDataType(dataType);

      if (this.tableInfo.setColumn?.[idx]) {
        // A set column in a table that already exists: the members arrive as an array, or as the text of a JSON array, e.g. from a database that stores the set as JSON.
        return (col,idx) => {
          if ((typeof col === 'string') && col.startsWith('[')) {
            try {
              col = JSON.parse(col)
            } catch (e) {}
          }
          return Array.isArray(col) ? col.join(',') : col
        }
      }

      switch (dataTypeDefinition.type.toLowerCase()) {
        case this.dbi.DATA_TYPES.MARIADB_VECTOR_TYPE: {
          // A vector is written as MariaDB stores it, float32 values, little endian, which keeps every value exact. It arrives as an array of numbers, or as the
          // text of a JSON array, e.g. from a database that stores vectors as JSON. MariaDB does not accept a vector whose sum of squares, added up in float32,
          // is not finite, and without strict mode it stores such a vector, or one with the wrong number of values, as zeros, so the row is rejected instead.
          const dimensions = this.tableInfo.vectorDimensions?.[idx]
          return (col,idx) => {
            const vector = (typeof col === 'string') ? JSON.parse(col) : col
            if (!(Array.isArray(vector) || ArrayBuffer.isView(vector)) || Buffer.isBuffer(vector) || ((dimensions !== undefined) && (vector.length !== dimensions))) {
              throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col)
            }
            const buffer = Buffer.alloc(vector.length * 4)
            let sumOfSquares = 0
            for (let i = 0; i < vector.length; i++) {
              const value = Math.fround(vector[i])
              sumOfSquares = Math.fround(sumOfSquares + Math.fround(value * value))
              buffer.writeFloatLE(value,i * 4)
            }
            if (!Number.isFinite(sumOfSquares)) {
              throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col)
            }
            return buffer
          }
        }
        case this.dbi.DATA_TYPES.JSON_TYPE:
		case this.dbi.DATA_TYPES.MYSQL_ENUM_TYPE:
        case this.dbi.DATA_TYPES.MYSQL_SET_TYPE:
          return (col,idx) => {
            return typeof col === 'object' ? JSON.stringify(col) : col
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
            return (col,idx) => {
              return typeof col === 'object' ? JSON.stringify(col) : col
	        }
          }
          return null;
        case this.dbi.DATA_TYPES.BOOLEAN_TYPE:
          return (col,idx) => {
            return YadamuLibrary.booleanToInt(col)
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
            if (typeof col !== 'string') {
              col = col.toISOString();
            }             
            col = col.substring(0,10) + ' '  + (col.endsWith('Z') ? col.substring(11).slice(0,-1) : (col.endsWith('+00:00') ? col.substring(11).slice(0,-6) : col.substring(11)))
            // Truncate fractional values to 6 digit precision
            // ### Consider rounding, but what happens at '9999-12-31 23:59:59.999999
            return col.substring(0,26);
		  }
		  break;
        case this.dbi.DATA_TYPES.YEAR_TYPE:
          // A YEAR stored in an interval type arrives as a duration, P2026Y. Without strict mode MariaDB stores a value outside 1901 to 2155 as 0, so the row is rejected instead.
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
                switch (true) {
				  // case (typeof col === "string" && !isInfite(parseInt(col))):
			      case (!isFinite(col)):
                    throw new RejectedColumnValue(this.tableInfo.columnNames[idx],col);
				  default:
				}
				return col;
		      }
		    case 'NULLIFY':
			  return (col, idx) => {
				switch (true) {
				  // case (typeof col === "string" && !isInfite(parseInt(col))):
			      case (!isFinite(col)):
                    this.LOGGER.warning([this.dbi.DATABASE_VENDOR,this.tableName],`Column "${this.tableInfo.columnNames[idx]}" contains unsupported value "${col}". Column nullified.`);
	  		        return null;
				  default:
				}
			    return col
		      }   
            default :
              return null;
		  }
        default :
          return null;
      }
    })
	
  }
  
  checkColumnCount(row) {
	if (this.tableInfo?.includeColumn && (row?.length === this.tableInfo.includeColumn.length)) {
	  // The row has a value for every source column, including the generated columns that are not written.
	  return
	}
	super.checkColumnCount(row)
  }

  cacheRow(row) {

	// Use forEach not Map as transformations are not required for most columns.
	// Avoid uneccesary data copy at all cost as this code is executed for every column in every row.

	try {

	  if (this.tableInfo.includeColumn) {
		// MariaDB fills in the target table's generated columns, so the source's values for them are not written.
		row = row.filter((value,idx) => { return this.tableInfo.includeColumn[idx] })
	  }

      this.rowTransformation(row)

     
	  /*
	  **
	  
      // Batch Mode : Create one large array. Iterative Mode : Create an Array of Arrays.    

      if (this.tableInfo.insertMode === 'Iterative') {
        this.batch.push(row);
      }
      else {
        this.batch.push(...row);
  
	  }
	  
	  **
	  */
	  
      // V3 Driver supports array based multi-row inserts using 'Batch'

      this.batch.push(row);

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

export { MariadbOutputManger as default }