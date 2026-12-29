
import YadamuParser from '../base/yadamuParser.js'

class MsSQLParser extends YadamuParser {
  
  generateTransformations(queryInfo) {
  
    return queryInfo.DATA_TYPE_ARRAY.map((dataType,idx) => {
	  switch (dataType) {
		 case this.dbi.DATA_TYPES.XML_TYPE:
		   // Replace Entities for Non-Breaking space with ' ' and New Line with `\n' 
		   // Potential Problem with document centric XML ? 
		   // Issue with XML declaration
		   return (row,idx)  => {
			 row[idx] = row[idx].replace(/&#x0A;/g,'\n')
			                    .replace(/&#x20;/g,' ')
			
		   }     
		 case this.dbi.DATA_TYPES.MSSQL_VECTOR_TYPE:
		   // A vector is read as the text of a JSON array of exact (17 digit) values, see MsSQLStatementLibrary.SQL_SCHEMA_INFORMATION.
		   return (row,idx)  => {
			 row[idx] = row[idx] === null ? null : JSON.parse(row[idx])
		   }
		default:
  		   return null;
      }
    })

  }
  
  constructor(dbi,queryInfo,pipelineState,yadamuLogger) {
    super(dbi,queryInfo,pipelineState,yadamuLogger)  
  
  }

  async doTransform(data) {
	data = Object.values(data)    
	return super.doTransform(data)
  }
}


export { MsSQLParser as default }
