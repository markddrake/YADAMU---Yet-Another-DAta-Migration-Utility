
// Support for Oracle 11.2 
// Oracle 11g has not support for parsing JSON so we send the metadata as XML !!!

// Oracle 11g does not support PL/SQL in With Clause so we need to generate PL/SQL Wrappers for operations that from  a with clause
// 
// We need to assign a unique ID for each procedure generated. Serial Mode from s one for the entire operation. Parallel Mode from s a unqiue ID for each slave.
//
// Since the Wrappers have to be dropped and recreated for each table a unique ID is generated for each table.
//

import _OracleStatementGenerator from '../oracleStatementGenerator.js';

class OracleStatementGenerator extends _OracleStatementGenerator {
    
  // 11.x does not support GeoJSON. We need to use WKX to convert GeoJSON to WKT

  get GEOJSON_FUNCTION()             { return 'DESERIALIZE_WKTGEOMETRY' }
  get RANDOM_OBJECT_LENGTH()         { return 12 }
  get ORACLE_CSV_SPECIFICATION()     { return `TERMINATED  BY ',' OPTIONALLY ENCLOSED BY '"'` }

  	
  get STATEMENT_GENERATOR_CLASS_OPTIONS() {
	  
    return `<options>
	           <spatialFormat>${this.SPATIAL_FORMAT}</spatialFormat>
			   <circleFormat>${this.dbi.INBOUND_CIRCLE_FORMAT}</circleFormat>
			   <xmlStorageClause>${this.dbi.XMLTYPE_STORAGE_CLAUSE}</xmlStorageClause>
	           <jsonStorageOption>${this.dbi.DATA_TYPES.storageOptions.JSON_TYPE}</jsonStorageOption>
			   <booleanStorgeOption>${this.dbi.DATA_TYPES.storageOptions.BOOLEAN_TYPE}</booleanStorgeOption>
	           <objectStorgeOption>${this.dbi.DATA_TYPES.storageOptions.OBJECT_TYPE}</objectStorgeOption>
			 </options>`;
  }
    
  constructor(dbi, vendor, targetSchema, metadata, yadamuLogger) {
    super(dbi, vendor, targetSchema, metadata, yadamuLogger)
  }

  // In 11g the seperator character appears to be \r rather than \n

  getPLSQL(dml) {
	const withOffset = dml.indexOf('\rWITH\r')
    return withOffset > -1 ? dml.substring(dml.indexOf('\rWITH\r')+5,dml.indexOf('\rselect')) : null
  }
    
  metadataToXML() {
            
    // I know.... Attmpting to build XML via string concatenation will end in tears...

    const metadataXML = Object.keys(this.metadata).map((tableName) => {
      const table = this.metadata[tableName]
      const columnsXML = table.columnNames.map((columnName) => {return `<columnName>${columnName}</columnName>`}).join('');
      const dataTypesXML = table.dataTypes.map((dataType) => {return `<dataType>${dataType}</dataType>`}).join('');
      const sizeConstraintsXML = table.sizeConstraints.map((sizeConstraint) => {
		switch (sizeConstraint.length) {
		  case 0:
			return `<sizeConstraint/>`
		  case 1:
		    return `<sizeConstraint><length>${sizeConstraint[0]}</length></sizeConstraint>`
		  case 2:
		    return `<sizeConstraint><length>${sizeConstraint[0]}</length><scale>${sizeConstraint[1]}</scale></sizeConstraint>`
		}
	  })
      return `<table><vendor>${table.vendor}</vendor><tableSchema>${table.tableSchema}</tableSchema><tableName>${table.tableName}</tableName><columnNames>${columnsXML}</columnNames><dataTypes>${dataTypesXML}</dataTypes><sizeConstraints>${sizeConstraintsXML}</sizeConstraints></table>`
    }).join('');
    return `<metadata>${metadataXML}</metadata>`
    
  }
  
  async getMetadata() {
    const metadataXML = this.metadataToXML();    
	return await this.dbi.stringToBlob(metadataXML);
  }

  getSourceTypeMappingsXML() {
     return `<typeMappings>${Array.from(this.TYPE_MAPPINGS.entries()).map((mapping) => { return `<typeMapping><vendorType>${mapping[0]}</vendorType><oracleType>${mapping[1]}</oracleType></typeMapping>` }).join('')}</typeMappings>`
  }
  
  async getSourceTypeMappings() {
	 return await this.dbi.stringToBlob(this.getSourceTypeMappingsXML())
  }
 
  generateCopyStatement(targetSchema,tableName,externalTableName,externalColumnNames,externalSelectList,plsql) {
	return `insert /*+ APPEND */ into "${targetSchema}"."${tableName}" (${externalColumnNames.join(",")})\nselect ${externalSelectList.join(",")} from ${externalTableName} r`
  }

  generateCopyStatement2(targetSchema,tableName,externalTableName,externalColumnNames,externalSelectList,plsql,externalInsertOperations) {
	return `
declare 
  V_INSERT_COUNT PLS_INTEGER := 0;
  V_REJECT_COUNT PLS_INTEGER := 0;
  V_REJECT_LIMIT PLS_INTEGER := 0;
  V_READ_COUNT   PLS_INTEGER := 0;
  V_ROW_COUNT    PLS_INTEGER := 0;
  V_ERRORS       VARCHAR2(32767);
  cursor fetchData is select ${externalColumnNames.join(",")} from ${externalTableName};
begin
  V_REJECT_LIMIT := :1;
  for r in fetchData loop
  	exit when (V_REJECT_COUNT > V_REJECT_LIMIT);
    V_READ_COUNT := V_READ_COUNT + 1;
    begin
      insert /*+ APPEND */ into "${targetSchema}"."${tableName}" (${externalColumnNames.join(",")})
      values (${externalInsertOperations.join(",")});
	  V_INSERT_COUNT := V_INSERT_COUNT + 1;
    exception
      when others then
	    V_REJECT_COUNT := V_REJECT_COUNT + 1;
	    -- Keep the first rejected rows' errors, so the caller can report them.
	    if (V_REJECT_COUNT <= 10) then
	      V_ERRORS := substr(V_ERRORS || 'Row ' || V_READ_COUNT || ': ' || replace(SQLERRM,chr(10),' ') || chr(10),1,32000);
	    end if;
    end;
  end loop;
  -- When the reject limit stopped the load, count the rows that were never attempted.
  V_ROW_COUNT := V_READ_COUNT;
  if (V_REJECT_COUNT > V_REJECT_LIMIT) then
    select count(*) into V_ROW_COUNT from ${externalTableName};
  end if;
  ${this.generateCopyResult()}
  :3 := V_ERRORS;
end;
`
	   
  }
  generateCopyResult() {
	 return `:2 := YADAMU_UTILITIES.JSON_OBJECT_CLOB(YADAMU_UTILITIES.KVP_TABLE(YADAMU_UTILITIES.KVN('rowsAffected',V_INSERT_COUNT),YADAMU_UTILITIES.KVN('rowsRejected',V_REJECT_COUNT),YADAMU_UTILITIES.KVN('rowsRead',V_READ_COUNT),YADAMU_UTILITIES.KVN('rowCount',V_ROW_COUNT)));`
  }


  generateCopyOperation(tableMetadata,tableInfo,externalColumnNames,externalColumnDefinitions,externalSelectList,copyColumnDefinitions,externalInsertOperations) {
    super.generateCopyOperation(tableMetadata,tableInfo,externalColumnNames,externalColumnDefinitions,externalSelectList,copyColumnDefinitions,externalInsertOperations) 
	const plsql = this.getPLSQL(tableInfo.dml)
	if (plsql) {
	  const functionList  = plsql.split('\rfunction')
	  functionList.shift()
	
	  const dropFunctions = functionList.map((functionDefinition,idx) => {
	    const functionName = functionDefinition.substring(2,functionDefinition.indexOf('"',2))
	    functionList[idx] = `create or replace function "${this.targetSchema}".${functionDefinition.substring(1)}`
	    return `drop function "${this.targetSchema}"."${functionName}"`
	  })

	  tableInfo.copy.createFunctions = functionList
	  tableInfo.copy.dropFunctions = dropFunctions
	}
  }
  
	
}

export { OracleStatementGenerator as default } 