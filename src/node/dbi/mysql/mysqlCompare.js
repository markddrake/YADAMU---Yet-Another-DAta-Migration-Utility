
import YadamuCompare   from '../base/yadamuCompare.js'
import YadamuLibrary   from '../../lib/yadamuLibrary.js'

class MySQLCompare extends YadamuCompare {    

  
  // Tables only: a schema created from the source's DDL also has views.
  static #SQL_SCHEMA_TABLE_ROWS = `select TABLE_NAME, TABLE_ROWS from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = ? and TABLE_TYPE = 'BASE TABLE'`;

  static #SQL_ACCURATE_ROW_COUNT = `select group_concat(concat('select ''',TABLE_NAME,''' "TABLE_NAME", count(*) TABLE_ROWS from "',TABLE_SCHEMA,'"."',TABLE_NAME,'"') SEPARATOR ' union all ' ) "SQL_STATEMENT" from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = ? and TABLE_TYPE = 'BASE TABLE'`;

  static #SQL_COMPARE_SCHEMAS =  `CALL COMPARE_SCHEMAS(?,?,?);`;

  static #SQL_SUCCESS =
`select SOURCE_SCHEMA, TARGET_SCHEMA, TABLE_NAME, 'SUCCESSFUL' as "RESULTS", TARGET_ROW_COUNT
  from SCHEMA_COMPARE_RESULTS 
 where SOURCE_ROW_COUNT = TARGET_ROW_COUNT
   and MISSING_ROWS = 0
   and EXTRA_ROWS = 0
   and NOTES is NULL
order by TABLE_NAME`;

  static #SQL_FAILED = 
`select SOURCE_SCHEMA, TARGET_SCHEMA, TABLE_NAME, 'FAILED' as "RESULTS", SOURCE_ROW_COUNT, TARGET_ROW_COUNT, MISSING_ROWS, EXTRA_ROWS, NOTES
  from SCHEMA_COMPARE_RESULTS 
 where SOURCE_ROW_COUNT <> TARGET_ROW_COUNT
    or MISSING_ROWS <> 0
    or EXTRA_ROWS <> 0
    or NOTES is NOT NULL
 order by TABLE_NAME`;


  static get SQL_SCHEMA_TABLE_ROWS()     { return this.#SQL_SCHEMA_TABLE_ROWS }
  static get SQL_ACCURATE_ROW_COUNT()    { return this.#SQL_ACCURATE_ROW_COUNT }
  static get SQL_COMPARE_SCHEMAS()       { return this.#SQL_COMPARE_SCHEMAS }
  static get SQL_SUCCESS()               { return this.#SQL_SUCCESS }
  static get SQL_FAILED()                { return this.#SQL_FAILED }
	
    constructor(dbi,configuration) {
	  super(dbi,configuration)
	}

    async getRowCounts(target) {

      let results = await this.dbi.executeSQL(MySQLCompare.SQL_ACCURATE_ROW_COUNT,[target]);
	  const sqlStatement = results[0].SQL_STATEMENT
	  
	  results = sqlStatement ? await this.dbi.executeSQL(sqlStatement) : []
      	  
      return results.map((row,idx) => {          
        return [target,row.TABLE_NAME,parseInt(row.TABLE_ROWS)]
      })
	  
	  

    }
    
    async compareSchemas(source,target,rules) {     

      const report = {
        successful : []
       ,failed     : []
      }
      // A DDL_ONLY operation copies no data, so only the DDL is compared.
      if (this.configuration.parameters?.MODE !== 'DDL_ONLY') {
	  
        const compareRules =  this.formatCompareRules(rules)

        let results = await this.dbi.executeSQL(MySQLCompare.SQL_COMPARE_SCHEMAS,[source,target,JSON.stringify(compareRules)]);

        const successful = await this.dbi.executeSQL(MySQLCompare.SQL_SUCCESS,{})
        report.successful = successful.map((row,idx) => {
          return [row.SOURCE_SCHEMA,row.TARGET_SCHEMA,row.TABLE_NAME,parseInt(row.TARGET_ROW_COUNT)]
        })

        const failed = await this.dbi.executeSQL(MySQLCompare.SQL_FAILED,{})
        report.failed = failed.map((row,idx) => {
          return [row.SOURCE_SCHEMA,row.TARGET_SCHEMA,row.TABLE_NAME,parseInt(row.SOURCE_ROW_COUNT),parseInt(row.TARGET_ROW_COUNT),parseInt(row.MISSING_ROWS),parseInt(row.EXTRA_ROWS),(row.NOTES !== undefined ? row.NOTES : '')]
        })
      }

      // DDL is generated from MySQL 8.0.13 on. An older source exports DDL generated from its metadata, which matches its tables but not its other objects.
      if (this.configuration.ddlApplied && (YadamuLibrary.compareVersions(this.dbi.DATABASE_VERSION,'8.0.13') >= 0)) {
        report.failed.push(...await this.compareDDL(source,target))
      }
      return report
    }

    async compareDDL(source,target) {

      /*
      **
      ** When the target schema was created from the source schema's DDL, the DDL generated from the target must match the DDL generated from the source.
      ** SHOW CREATE qualifies a reference to an object in another schema, so a target object that refers to the source schema does not match.
      **
      */

      const failed = []
      // A DDL_ONLY operation does not apply the statements that copy state.
      const ddlOnly = (this.configuration.parameters?.MODE === 'DDL_ONLY') || (this.configuration.ddlApplied === 'DDL_ONLY')
      const isComparable = (ddl) => { return !(ddlOnly && ddl.startsWith(this.dbi.STATEMENT_LIBRARY_CLASS.DATA_MARKER)) }
      const sourceDDL = (await this.dbi.generateDDL(source)).filter(isComparable)
      const targetDDL = (await this.dbi.generateDDL(target)).filter(isComparable)

      const unmatched = new Map()
      sourceDDL.forEach((ddl) => { unmatched.set(ddl,(unmatched.get(ddl) || 0) + 1) })
      const unexpected = targetDDL.filter((ddl) => {
        const count = unmatched.get(ddl) || 0
        unmatched.set(ddl,count - 1)
        return count <= 0
      })

      const summarize = (ddl) => { return `DDL: ${ddl.replace(/^(\/\* YADAMU:[^*]*\*\/ )+/,'').split('\n')[0].substring(0,64)}` }
      unmatched.forEach((count,ddl) => {
        for (let i = 0; i < count; i++) {
          failed.push([source,target,summarize(ddl),-1,-1,1,0,`Missing: ${ddl}`])
        }
      })
      unexpected.forEach((ddl) => {
        failed.push([source,target,summarize(ddl),-1,-1,0,1,`Unexpected: ${ddl}`])
      })
      return failed
    }
   

			
}

export { MySQLCompare as default }

