
import mongodb      from 'mongodb'
const { Binary } = mongodb

import YadamuParser from '../base/yadamuParser.js'

class MongoParser extends YadamuParser {
  
  generateTransformations(queryInfo) {

    this.documentTransformations = []

	if (this.queryInfo.ID_TRANSFORMATION === 'STRIP') {
	  this.documentTransformations.push((document) => { delete document._id; return document })
    }
    	
	if (this.dbi.PASS_THROUGH_ENABLED) {
  	  queryInfo.TARGET_COLUMN_NAMES = queryInfo.COLUMN_NAME_ARRAY
	  this.documentTransformations.push((document) => { return [document] })
	  return new Array(queryInfo.DATA_TYPE_ARRAY.length).fill(null)
	}

	// Reorder the data types by the TARGET column names.
	
	// The reader always supplies TARGET_DATA_TYPES and TARGET_COLUMN_NAMES, as empty arrays when the target table does not exist yet.
	// Only a non-empty list describes the target; otherwise the target will be created from the source, so use the source column order.
	
	if (queryInfo.TARGET_COLUMN_NAMES?.length > 0) {
      if ((queryInfo.TARGET_DATA_TYPES.length === 1) && (queryInfo.TARGET_DATA_TYPES[0] === 'json')) {
	    // Target is an empty Mongo Collection or potentially a relational tabld with a single JSON column 
		// Disable source transformation
	    this.documentTransformations.push((document) => { return [document] })
		queryInfo.TARGET_COLUMN_NAMES = queryInfo.COLUMN_NAME_ARRAY
	    return new Array(queryInfo.DATA_TYPE_ARRAY.length).fill(null)
      }
	}
	else {
      queryInfo.TARGET_COLUMN_NAMES = queryInfo.COLUMN_NAME_ARRAY
	} 
	
	const dataTypes = queryInfo.TARGET_COLUMN_NAMES.map((colName,idx) => {
	   return queryInfo.DATA_TYPE_ARRAY[queryInfo.COLUMN_NAME_ARRAY.indexOf(colName)]
    })
	
	 switch (this.queryInfo.READ_TRANSFORMATION) {
	  case 'DOCUMENT_TO_ARRAY' :
	    // Need to assemble array in correct order.
	    this.documentTransformations.push((document) => { return this.queryInfo.TARGET_COLUMN_NAMES.map((c) => { return document[c] }) })
		break;
      default:
    }
	
	return dataTypes.map((dataType) => {
	  switch (dataType) {
		 case 'binData':
		   return (row,idx)  => {
             row[idx] = row[idx].buffer;
		   }
		 case 'vector':
		   // A BinData subtype 9 vector is exported as an array of numbers: its float32 or int8 values, or the bits (0 or 1) of a packed bit vector.
		   return (row,idx) => {
		     const value = row[idx]
		     switch ((value.sub_type === Binary.SUBTYPE_VECTOR) ? value.buffer[0] : undefined) {
		       case Binary.VECTOR_TYPE.Float32:
		         row[idx] = Array.from(value.toFloat32Array())
		         break
		       case Binary.VECTOR_TYPE.Int8:
		         row[idx] = Array.from(value.toInt8Array())
		         break
		       case Binary.VECTOR_TYPE.PackedBit:
		         row[idx] = Array.from(value.toBits())
		         break
		       default:
		         row[idx] = value.buffer
		     }
		   }
         case 'objectId':
		   return (row,idx)  => {
             row[idx] = Buffer.from(row[idx].toHexString(),'hex')
		   }
		 case 'long':
		 case 'decimal':
		   return (row,idx)  => {
  		     row[idx] = row[idx].toString()
           }
		 /*
		 case "object":
		 case "array":
		    return (row,idx) => {
		      row[idx] = JSON.stringify(row[idx])
			}
	     */
         default:
		   return null;
      }
    })
  }
  
  async doTransform(document) {

	// if (this.PIPELINE_STATE.parsed === 1) console.log('mongoParser(sourceDocument)',document,this.documentTransformations.length)
		
    for (const documentTransformation of this.documentTransformations) {
	  document = documentTransformation(document)
	}

    const data = document

	// if (this.PIPELINE_STATE.parsed === 1) console.log('mongoParser(array)',data)
		
	return await super.doTransform(data)
  }
  
  constructor(dbi,queryInfo,pipelineState,yadamuLogger) {
    super(dbi,queryInfo,pipelineState,yadamuLogger)
  }

}

export { MongoParser as default }