
import fs                             from 'fs';

import {
  finished
}                                     from 'stream/promises';

import { 
  performance 
}                                     from 'perf_hooks';
							          
/* Database Vendors API */                                    

import mysql from 'mysql2/promise';	          

/* Yadamu Core */                                    
							          
import YadamuConstants                from '../../lib/yadamuConstants.js'
import YadamuLibrary                  from '../../lib/yadamuLibrary.js'

/* Yadamu DBI */                                    
							          							          
import YadamuDBI                      from '../base/yadamuDBI.js'
import DBIConstants                   from '../base/dbiConstants.js'
import ExportFileHeader               from '../file/exportFileHeader.js'

import {
  FileError, 
  FileNotFound, 
  DirectoryNotFound
}                                     from '../file/fileException.js'

/* Vendor Specific DBI Implimentation */                                   

import DataTypes                      from './mysqlDataTypes.js'
import DatabaseError                  from './mysqlException.js'
import Comparitor                     from './mysqlCompare.js'
import Parser                         from './mysqlParser.js'
import StatementGenerator             from './mysqlStatementGenerator.js'
import StatementLibrary               from './mysqlStatementLibrary.js'
import OutputManager                  from './mysqlOutputManager.js'
import Writer                         from './mysqlWriter.js'

import StatementLibrary57             from './57/mysqlStatementLibrary.js'
	
import MySQLConstants                 from './mysqlConstants.js'


class MySQLDBI extends YadamuDBI {

  
  static #DBI_PARAMETERS

  static get DBI_PARAMETERS()  { 
	this.#DBI_PARAMETERS = this.#DBI_PARAMETERS || Object.freeze({
      ...DBIConstants.DBI_PARAMETERS
    , ...MySQLConstants.DBI_PARAMETERS
    })
	return this.#DBI_PARAMETERS
  }
  
  // Track MySQL2 double issue select  -1.7976931348623157e+308 returns -1.7976931348623155e+308
  
  #MYSQL2_DOUBLE_ISSUE = false;
  get MYSQL2_DOUBLE_ISSUE()  { return this.#MYSQL2_DOUBLE_ISSUE }
  set MYSQL2_DOUBLE_ISSUE(v) { this.#MYSQL2_DOUBLE_ISSUE = v }
   
  get DBI_PARAMETERS() {
	return MySQLDBI.DBI_PARAMETERS
  }

  // Instance level getters.. invoke as this.METHOD

  // Not available until configureConnection() has been called 
 
  // Define Getters based on configuration settings here
 
  // Override YadamuDBI

  get DATABASE_KEY()                 { return MySQLConstants.DATABASE_KEY};
  get DATABASE_VENDOR()              { return MySQLConstants.DATABASE_VENDOR};
  get SOFTWARE_VENDOR()              { return MySQLConstants.SOFTWARE_VENDOR};
  get SQL_COPY_OPERATIONS()          { return true }
  get STATEMENT_TERMINATOR()         { return MySQLConstants.STATEMENT_TERMINATOR };
  
  // Enable configuration via command line parameters
  get READ_KEEP_ALIVE()              { return this.parameters.READ_KEEP_ALIVE           || MySQLConstants.READ_KEEP_ALIVE}
  
  // Not available until configureConnection() has been called 

  get LOWER_CASE_TABLE_NAMES()       { this._LOWER_CASE_TABLE_NAMES }
  set LOWER_CASE_TABLE_NAMES(v)      { this._LOWER_CASE_TABLE_NAMES = v }
  get IDENTIFIER_TRANSFORMATION()    { return (this._LOWER_CASE_TABLE_NAMES> 0) ? 'LOWERCASE_TABLE_NAMES' : super.IDENTIFIER_TRANSFORMATION }

  // The VECTOR type was added in MySQL 9.0. An older version stores a vector as JSON.
  get VECTOR_SUPPORTED()             { return YadamuLibrary.compareVersions(this.DATABASE_VERSION,'9.0') >= 0 }
  
  static get DEFAULT_STAGING_PLATFORM() { return DBIConstants.LOADER_STAGING[0]}
  get SUPPORTED_STAGING_PLATFORMS()     { return DBIConstants.LOADER_STAGING }
  get SUPPORTED_STAGING_FORMATS()       { return DBIConstants.CSV_FORMAT }
    
  redactPasswords() {

    const infileStreamFactory = this.CONNECTION_PROPERTIES.infileStreamFactory
	delete this.CONNECTION_PROPERTIES.infileStreamFactory
	const connectionProperties = structuredClone(this.CONNECTION_PROPERTIES)
	this.CONNECTION_PROPERTIES.infileStreamFactory = infileStreamFactory
	connectionProperties.infileStreamFactory = infileStreamFactory
	connectionProperties.password = '#REDACTED'
	return connectionProperties
  }


  addVendorExtensions(connectionProperties) {

    Object.assign(connectionProperties,MySQLConstants.CONNECTION_PROPERTY_DEFAULTS)
	return connectionProperties

  }  
  
  constructor(yadamu,manager,connectionSettings,parameters) {

    super(yadamu,manager,connectionSettings,parameters)
	
	if (manager) {
      this.COMPARITOR_CLASS          = manager.COMPARITOR_CLASS         
      this.DATABASE_ERROR_CLASS      = manager.DATABASE_ERROR_CLASS     
      this.PARSER_CLASS              = manager.PARSER_CLASS             
      this.STATEMENT_GENERATOR_CLASS = manager.STATEMENT_GENERATOR_CLASS
      this.STATEMENT_LIBRARY_CLASS   = manager.STATEMENT_LIBRARY_CLASS  
	  this.OUTPUT_MANAGER_CLASS      = manager.OUTPUT_MANAGER_CLASS     
      this.WRITER_CLASS              = manager.WRITER_CLASS             
	} else {
      this.COMPARITOR_CLASS          = Comparitor
      this.DATABASE_ERROR_CLASS      = DatabaseError
      this.PARSER_CLASS              = Parser
      this.STATEMENT_GENERATOR_CLASS = StatementGenerator
      this.STATEMENT_LIBRARY_CLASS   = StatementLibrary	
	  this.OUTPUT_MANAGER_CLASS      = OutputManager
      this.WRITER_CLASS              = Writer	
	}
	
	this.DATA_TYPES = DataTypes
	this.DATA_TYPES.storageOptions.BOOLEAN_TYPE = this.parameters.MYSQL_BOOLEAN_STORAGE_OPTION || this.DBI_PARAMETERS.BOOLEAN_STORAGE_OPTION || this.DATA_TYPES.storageOptions.BOOLEAN_TYPE
	this.DATA_TYPES.storageOptions.SET_TYPE     = this.parameters.MYSQL_SET_STORAGE_OPTION     || this.DBI_PARAMETERS.SET_STORAGE_OPTION     || this.DATA_TYPES.storageOptions.SET_TYPE
	this.DATA_TYPES.storageOptions.ENUM_TYPE    = this.parameters.MYSQL_ENUM_STORAGE_OPTION    || this.DBI_PARAMETERS.ENUM_STORAGE_OPTION    || this.DATA_TYPES.storageOptions.ENUM_TYPE
	this.DATA_TYPES.storageOptions.XML_TYPE     = this.parameters.MYSQL_XML_STORAGE_OPTION     || this.DBI_PARAMETERS.XML_STORAGE_OPTION     || this.DATA_TYPES.storageOptions.XML_TYPE
	
    this.keepAliveInterval = this.parameters.READ_KEEP_ALIVE ? this.parameters.READ_KEEP_ALIVE : 0
    this.keepAliveHdl = undefined
	
  }

  /*
  **
  ** Local methods 
  **
  */
  
  initializeManager() {
	super.initializeManager()
  }	 

  async testConnection() {   
    let stack
    try {
      stack = new Error().stack
	  this.connection = await mysql.createConnection(this.CONNECTION_PROPERTIES)
	  await this.executeSQL('select 1');
	  await this.connection.end()
  	  this.connection = undefined
    } catch (e) {
      throw this.createDatabaseError(e,stack,'testConnection.getConnection()')
    } 
  }
  
  async configureConnection() {

    await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_CONFIGURE_CONNECTION)
    if (this.IS_WRITER) {
	  // As mysqldump does: rows can be loaded before the rows they refer to, e.g. into tables created from the source's DDL, and foreign keys are added after the data is loaded without checking it again.
	  await this.executeSQL('SET SESSION FOREIGN_KEY_CHECKS = 0')
	}
    let results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_GET_CONNECTION_INFORMATION)
	this._DATABASE_VERSION = results[0].DATABASE_VERSION
    
    results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_SHOW_SYSTEM_VARIABLES)
    results.forEach((row) => {
      switch (row[0]) {
        case 'lower_case_table_names':
          this.LOWER_CASE_TABLE_NAMES = row[1]
          if (this.isManager() && (this.LOWERCASE_TABLE_NAMES > 0)) {
			this.LOGGER.info([this.DATABASE_VENDOR,`LOWER_CASE_TABLE_NAMES`],`Table names mapped to lowercase`)
	      }
          break;
       }
    })
  }
  
  async checkMySQL2DoubleIssue() {
	 
     const minVal = -1.7976931348623157e308
	 const results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_MYSQL2_DOUBLE_ISSUE,minVal)
	 this.MYSQL2_DOUBLE_ISSUE = parseFloat(results[0].DOUBLE_VALUE) !== minVal
	 // this.LOGGER.qa([this.DATABASE_VENDOR,`DOUBLE_ISSUE`],this.MYSQL2_DOUBLE_ISSUE)
  }
  
 
  async checkMaxAllowedPacketSize() {

    const existingConnection = this.connection !== undefined
	  
    if (!existingConnection) {
	  this.connection = await this.getConnectionFromPool()
	}
    
    let results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_GET_MAX_ALLOWED_PACKET)
	if (parseInt(results[0]['@@MAX_ALLOWED_PACKET']) <  MySQLConstants.MAX_ALLOWED_PACKET) {
		
	  // Need to change the setting.
		
      this.LOGGER.qaInfo([this.DATABASE_VENDOR,this.ROLE],`Increasing MAX_ALLOWED_PACKET to ${MySQLConstants.MAX_ALLOWED_PACKET}.`)
      results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_SET_MAX_ALLOWED_PACKET)
	  
	  if (existingConnection) {
		// Need to repalce the existsing connection to pick up the change. 
		this.connection = await this.getConnectionFromPool()
	  }	  
    }    
        
	await this.checkMySQL2DoubleIssue()
	
	if (!existingConnection) {    
      await this.closeConnection()
	}
	
  }
  
  

  async createConnectionPool() {
     
    // MySQL.createPool() is synchronous     
    this.logConnectionProperties()

    let stack, operation
	
    try {
      stack = new Error().stack;
      operation = 'mysql.createPool()'  
      const sqlStartTime = performance.now()
      // mysql2's default pool (connectionLimit 10, queued requests wait) makes in-process workers beyond the ninth wait for a connection, so PARALLEL above 8 runs only 9 at once.
      this.pool = mysql.createPool(this.getParallelPoolProperties('connectionLimit',10))
      this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
      await this.checkMaxAllowedPacketSize()
    } catch (e) {
      throw this.getDatabaseException(e,stack,operation)
    }
    
    
  }
  
  async getConnectionFromPool() {

    // this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,this.getWorkerNumber()],`getConnectionFromPool()`)

    let stack
    
    this.SQL_TRACE.comment(`Gettting Connection From Pool.`)

    try {    
      stack = new Error().stack;
      const sqlStartTime = performance.now()
      const connection = await this.pool.getConnection()
      return connection
      this.SQL_TRACE.traceTiming(sqlStartTime,perfrmance.now())
	} catch (err) {
	  throw this.getDatabaseException(err,stack,'mysql.Pool.getConnection()')
    }
  }
  
  async closeConnection(options) {

    // this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,this.getWorkerNumber()],`closeConnection(${(this.connection !== undefined)},${(typeof this.connection.release === 'function')})`)

    if (this.keepAliveHdl) {
      clearInterval(this.keepAliveHdl)
    }

    if ((this.connection !== undefined) && (typeof this.connection.release === 'function')) {
      let stack;
      try {
        stack = new Error().stack
		if (this.PREVIOUS_PIPELINE_ABORTED) {
          await this.connection.destroy()
	    }
		else {
          await this.connection.release()
		}
        this.connection = undefined;
      } catch (e) {
        this.connection = undefined;
        throw this.getDatabaseException(e,stack,'MySQL.Connection.end()')
      }
    }
  };
      
  async closePool(options) {
      
	// this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,],`closePool(${this.pool !== undefined)},${(typeof this.pool.end === 'function')})`)
	      
    if ((this.pool !== undefined) && (typeof this.pool.end === 'function')) {
      let stack;
      try {
        stack = new Error().stack
        await this.pool.end()
        this.pool = undefined;
      } catch (e) {
        this.pool = undefined;
        throw this.getDatabaseException(e,stack,'MySQL.Pool.end()')
      }
    }
    
  };      

  async _reconnect() {
	  
	await super._reconnect()
    await this.connection.ping()
	await this.checkMaxAllowedPacketSize()
	
	/*
	**
	** If the lost connection reesulted from a Servcer Crash, need to reset MAX_ALLOWED_PACKET. 
	**
	*/
	 
	await this.checkMaxAllowedPacketSize()
	
  }

  async executeSQL(sqlStatement,args) {
    
    let attemptReconnect = this.ATTEMPT_RECONNECTION;
	
    let stack
	let results
    this.SQL_TRACE.traceSQL(sqlStatement)

    while (true) {
      // Exit with result or exception.
      try {
        const sqlStartTime = performance.now() 
        stack = new Error().stack;
		const [results,fields] = await this.connection.query(sqlStatement,args)
		this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
		return results;
      } catch (e) {
		const cause = this.getDatabaseException(e,stack,sqlStatement,args)
        if (attemptReconnect && cause.lostConnection()) {
          attemptReconnect = false;
		  // reconnect() throws cause if it cannot reconnect...
          await this.reconnect(cause,'SQL')
		  continue;
        }
        throw cause
      }
    }
  }
  
  async createSchema(schema) {      
  
    const sqlStatement = `CREATE DATABASE IF NOT EXISTS "${schema}"`;                      
    const results = await this.executeSQL(sqlStatement,schema)
    return results;
    
  }
  
  async createStagingTable() {      
    const sqlStatement = `CREATE TEMPORARY TABLE IF NOT EXISTS "YADAMU_STAGING"("DATA" JSON)`;                     
    const results = await this.executeSQL(sqlStatement)
    return results;
  }

  async loadStagingTable(importFilePath,retryUpload) { 
  
    importFilePath = importFilePath.replace(/\\/g, "\\\\")
	
	try {
      const sqlStatement = `LOAD DATA LOCAL INFILE '${importFilePath}' INTO TABLE "YADAMU_STAGING" FIELDS ESCAPED BY ''`;                    
      const results = await this.executeSQL(sqlStatement)
      return results;
    } catch (e) {
	  if (retryUpload && (e instanceof DatabaseError) && e.missingTable()) {
	    // Assume the staging table was lost as a result of a lost connection.
	    await this.createStagingTable() 
		const results = await this.loadStagingTable(importFilePath,false)
		return results
  	  }
	  throw e
	}
  }

  async verifyDataLoad() {      
    const sqlStatement = `SELECT COUNT(*) FROM "YADAMU_STAGING"`;               
    const results = await  this.executeSQL(sqlStatement)
    return results;
  }
  
  async _executeDDL(ddl) {

	/*
	**
	** Statements marked POST_DATA (foreign keys and triggers) are deferred until finalizeData(), so the data is loaded without them.
	** A DDL_ONLY operation applies the POST_DATA statements immediately, and never applies the DATA statements.
	**
	*/

	const statements = ddl.filter((ddlStatement) => { return ddlStatement }).map((ddlStatement) => { return ddlStatement.replace(/%%SCHEMA%%/g,this.CURRENT_SCHEMA) })

	const isPostData = (ddlStatement) => { return ddlStatement.startsWith(this.STATEMENT_LIBRARY_CLASS.POST_DATA_MARKER) }
	const isData     = (ddlStatement) => { return ddlStatement.startsWith(this.STATEMENT_LIBRARY_CLASS.DATA_MARKER) }

	const immediate = statements.filter((ddlStatement) => { return !isPostData(ddlStatement) && !isData(ddlStatement) })
	const deferred  = statements.filter((ddlStatement) => { return isPostData(ddlStatement) || isData(ddlStatement) })

	if (this.MODE === 'DDL_ONLY') {
	  immediate.push(...deferred.filter(isPostData))
	  this.DEFERRED_DDL = []
	}
	else {
	  this.DEFERRED_DDL = deferred
	}

	// MySQL keeps the text of a routine or trigger, including any leading comment, so remove the markers before the statements are executed.
	const removeMarker = (ddlStatement) => { return isPostData(ddlStatement) ? ddlStatement.substring(this.STATEMENT_LIBRARY_CLASS.POST_DATA_MARKER.length) : isData(ddlStatement) ? ddlStatement.substring(this.STATEMENT_LIBRARY_CLASS.DATA_MARKER.length) : ddlStatement }
	this.DEFERRED_DDL = this.DEFERRED_DDL.map(removeMarker)
	return await this.applyDDL(immediate.map(removeMarker))
  }

  async applyDDL(statements) {

	/*
	**
	** The statements are applied one at a time, in order. The schema is made the default database, so that the unqualified names in a view, routine or trigger
	** resolve to the target schema, and a statement marked with a SQL_MODE is executed with that sql_mode and collation_connection, as it was created.
	**
	*/

    await this.createSchema(this.CURRENT_SCHEMA)
	const [session] = await this.executeSQL('select database() `DATABASE_NAME`, @@session.sql_mode `SQL_MODE`, @@session.collation_connection `COLLATION_CONNECTION`')
	await this.executeSQL(`use ${this.quoteIdentifier(this.CURRENT_SCHEMA)}`)
	const results = []
	try {
      for (const ddlStatement of statements) {
		const sqlMode = this.getSQLMode(ddlStatement)
		if (sqlMode === undefined) {
          results.push(await this.executeSQL(ddlStatement))
		  continue
		}
		await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[sqlMode.sqlMode,sqlMode.collation])
		try {
          results.push(await this.executeSQL(sqlMode.ddlStatement))
		} finally {
		  await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[session.SQL_MODE,session.COLLATION_CONNECTION])
		}
      }
	} catch (e) {
  	  this.LOGGER.handleException([this.DATABASE_VENDOR,this.ROLE,'DDL'],e)
	  return e
	} finally {
	  if (session.DATABASE_NAME) {
	    await this.executeSQL(`use ${this.quoteIdentifier(session.DATABASE_NAME)}`)
	  }
	}
	return results;
  }

  getSQLMode(ddlStatement) {
	// A statement that starts with '/* YADAMU:SQL_MODE=<sql_mode> COLLATION=<collation_connection> */ ' is executed with that sql_mode and collation_connection.
	if (!ddlStatement.startsWith(this.STATEMENT_LIBRARY_CLASS.SQL_MODE_MARKER)) {
	  return undefined
	}
	const end = ddlStatement.indexOf(' */ ')
	const [sqlMode,collation] = ddlStatement.substring(this.STATEMENT_LIBRARY_CLASS.SQL_MODE_MARKER.length,end).split(' COLLATION=')
	return { sqlMode : sqlMode, collation : collation, ddlStatement : ddlStatement.substring(end + 4) }
  }

  quoteIdentifier(identifier) {
	return `\`${identifier.replace(/`/g,'``')}\``
  }

  async finalizeData() {
	try {
	  if (this.DEFERRED_DDL?.length > 0) {
	    const startTime = performance.now()
	    const results = await this.applyDDL(this.DEFERRED_DDL)
	    this.DEFERRED_DDL = []
	    if (results instanceof Error) {
	      throw results
	    }
	    this.LOGGER.ddl([this.DATABASE_VENDOR],`Executed ${results.length} deferred DDL operations. Elapsed time: ${YadamuLibrary.stringifyDuration(performance.now() - startTime)}s.`)
	  }
	} finally {
	  await this.restoreTriggers()
	}
  }

  /*
  **
  ** A load into tables that already exist, e.g. tables created from the source's DDL, fires their triggers, which can change the rows being loaded or add rows to other tables.
  ** MySQL cannot disable a trigger, so the triggers on the tables being loaded are dropped for the load, and finalizeData() recreates them, in the order in which they fire.
  ** Foreign keys are not checked while a writer loads data (configureConnection), so rows can be loaded before the rows they refer to.
  **
  */

  async generateStatementCache(schema) {
	if ((schema !== '%%SCHEMA%%') && (this.MODE !== 'DDL_ONLY')) {
	  await this.suspendTriggers(schema)
	}
	return await super.generateStatementCache(schema)
  }

  async suspendTriggers(schema) {
	const tableNames = Object.values(this.metadata).map((tableMetadata) => { return tableMetadata.tableName })
	const triggers = (await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_DDL_TRIGGERS,[schema])).filter((row) => { return tableNames.includes(row.EVENT_OBJECT_TABLE) })
	if (triggers.length === 0) {
	  return
	}
	const ddl = await this.withoutAnsiQuotes(async () => {
	  const statements = []
	  for (const trigger of triggers) {
	    const [row] = await this.executeSQL(`show create trigger ${this.quoteIdentifier(schema)}.${this.quoteIdentifier(trigger.TRIGGER_NAME)}`)
	    statements.push({schema: schema, triggerName: trigger.TRIGGER_NAME, sqlMode: row.sql_mode, collation: row.collation_connection, ddl: row['SQL Original Statement']})
	  }
	  return statements
	})
	this.SUSPENDED_TRIGGERS = this.SUSPENDED_TRIGGERS || []
	for (const trigger of ddl) {
	  // If the process ends before the triggers are restored, the log holds what the mysql client needs to recreate each one.
	  this.LOGGER.ddl([this.DATABASE_VENDOR,'SUSPEND',trigger.triggerName],`Dropping the trigger for the load. To recreate it:\n${this.recreateTriggerScript(trigger)}`)
	  await this.executeSQL(`drop trigger ${this.quoteIdentifier(trigger.schema)}.${this.quoteIdentifier(trigger.triggerName)}`)
	  this.SUSPENDED_TRIGGERS.push(trigger)
	}
	this.LOGGER.ddl([this.DATABASE_VENDOR],`Suspended ${ddl.length} triggers for the load.`)
  }

  recreateTriggerScript(trigger) {
	const literal = (value) => { return `'${String(value).replace(/\\/g,'\\\\').replace(/'/g,"''")}'` }
	return [
	  `use ${this.quoteIdentifier(trigger.schema)};`
	 ,`SET SESSION sql_mode = ${literal(trigger.sqlMode)}, collation_connection = ${literal(trigger.collation)};`
	 ,'DELIMITER $$'
	 ,`${trigger.ddl}$$`
	 ,'DELIMITER ;'
	].join('\n')
  }

  async restoreTriggers() {
	const triggers = this.SUSPENDED_TRIGGERS || []
	this.SUSPENDED_TRIGGERS = []
	if (triggers.length === 0) {
	  return
	}
	const [session] = await this.executeSQL('select database() `DATABASE_NAME`, @@session.sql_mode `SQL_MODE`, @@session.collation_connection `COLLATION_CONNECTION`')
	let failure = undefined
	try {
	  for (const trigger of triggers) {
	    try {
	      await this.executeSQL(`use ${this.quoteIdentifier(trigger.schema)}`)
	      await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[trigger.sqlMode,trigger.collation])
	      try {
	        await this.executeSQL(trigger.ddl)
	      } catch (e) {
	        // Recreating a trigger with another user as its definer needs the SET_USER_ID or SET_ANY_DEFINER privilege. Without it, the trigger is recreated with the current user as its definer.
	        const ddl = trigger.ddl.replace(this.DEFINER_CLAUSE,'')
	        if (ddl === trigger.ddl) {
	          throw e
	        }
	        await this.executeSQL(ddl)
	        this.LOGGER.warning([this.DATABASE_VENDOR,'DDL',trigger.triggerName],`Trigger recreated with the current user as its definer: ${e.message}`)
	      }
	    } catch (e) {
	      // Restore the remaining triggers before reporting the failure.
	      this.LOGGER.handleException([this.DATABASE_VENDOR,'DDL',trigger.triggerName],e)
	      failure = failure || e
	    }
	  }
	} finally {
	  await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[session.SQL_MODE,session.COLLATION_CONNECTION])
	  if (session.DATABASE_NAME) {
	    await this.executeSQL(`use ${this.quoteIdentifier(session.DATABASE_NAME)}`)
	  }
	}
	this.LOGGER.ddl([this.DATABASE_VENDOR],`Restored ${triggers.length} triggers.`)
	if (failure) {
	  throw failure
	}
  }

  async finalizeCopy() {
	// A loader copy has no DBWriter to call finalizeData(). Restore what generateStatementCache() suspended for the load.
	await super.finalizeCopy()
	await this.finalizeData()
  }

  async destroy(err) {
	// The load failed before finalizeData(): recreate the triggers it dropped.
	if (this.SUSPENDED_TRIGGERS?.length > 0) {
	  try {
	    await this.restoreTriggers()
	  } catch (e) {
	    this.LOGGER.handleException([this.DATABASE_VENDOR,'DESTROY','RESTORE TRIGGERS'],e)
	  }
	}
	await super.destroy(err)
  }

  get DEFINER_CLAUSE() {
	return /\bDEFINER=`(?:[^`]|``)*`@`(?:[^`]|``)*`\s*/
  }

  async withoutAnsiQuotes(operation) {
	// SHOW CREATE quotes identifiers with double quotes when the sql_mode includes ANSI_QUOTES. Without it, they are quoted with backquotes, which work with any sql_mode.
	const [session] = await this.executeSQL('select @@session.sql_mode `SQL_MODE`')
	await this.executeSQL('SET SESSION sql_mode = ?',[session.SQL_MODE.split(',').filter((mode) => { return mode !== 'ANSI_QUOTES' }).join(',')])
	try {
	  return await operation()
	} finally {
	  await this.executeSQL('SET SESSION sql_mode = ?',[session.SQL_MODE])
	}
  }

  /*
  **
  ** Columns that cannot be inserted into tables that already exist in the target schema, e.g. tables created from the source DDL: generated columns are
  ** filled in by MySQL. Also lists the spatial columns that are restricted to a spatial reference system, whose values must be created with that SRID,
  ** and the set columns, whose values are written as a comma separated list: the metadata maps a set to JSON.
  **
  */

  async getTargetTableRestrictions(schema) {
	const statement = YadamuLibrary.compareVersions(this.DATABASE_VERSION,'8.0') < 0 ? this.STATEMENT_LIBRARY_CLASS.SQL_TARGET_TABLE_RESTRICTIONS_57 : this.STATEMENT_LIBRARY_CLASS.SQL_TARGET_TABLE_RESTRICTIONS
	const results = await this.executeSQL(statement,[schema])
	return results.reduce((restrictions,row) => {
	  restrictions[row.TABLE_NAME] = restrictions[row.TABLE_NAME] || { generatedColumns: [], srids: {}, setColumns: [], vectorColumns: {} }
	  if (Number(row.IS_SET) === 1) {
	    restrictions[row.TABLE_NAME].setColumns.push(row.COLUMN_NAME)
	  }
	  if ((row.VECTOR_DIMENSIONS !== null) && (row.VECTOR_DIMENSIONS !== undefined)) {
	    restrictions[row.TABLE_NAME].vectorColumns[row.COLUMN_NAME] = Number(row.VECTOR_DIMENSIONS)
	  }
	  if (Number(row.IS_GENERATED) === 1) {
	    restrictions[row.TABLE_NAME].generatedColumns.push(row.COLUMN_NAME)
	  }
	  if ((row.SRS_ID !== null) && (row.SRS_ID !== undefined)) {
	    restrictions[row.TABLE_NAME].srids[row.COLUMN_NAME] = Number(row.SRS_ID)
	  }
	  return restrictions
	},{})
  }
  
  /*  
  **
  **  Connect to the database. Set global setttings
  **
  */

  setSpatialSerializer(spatialFormat) {      
    switch (spatialFormat) {
      case "WKB":
        this.SPATIAL_SERIALIZER = "ST_AsBinary(";
        break;
      case "EWKB":
        this.SPATIAL_SERIALIZER = "ST_AsBinary(";
        break;
      case "WKT":
        this.SPATIAL_SERIALIZER = "ST_AsText(";
        break;
      case "EWKT":
        this.SPATIAL_SERIALIZER = "ST_AsText(";
        break;
       case "GeoJSON":
         this.SPATIAL_SERIALIZER = "ST_AsGeoJSON("
         break;
     default:
        this.SPATIAL_SERIALIZER = "ST_AsBinary(";
    }  
  }    

  setLibraries() {
	this.setSpatialSerializer(this.SPATIAL_FORMAT)
	switch (true) {
	  case (YadamuLibrary.compareVersions(this.DATABASE_VERSION,'8.0') < 0):
        this.STATEMENT_LIBRARY_CLASS = StatementLibrary57
	    break;
      default:
	}
	this.setSpatialSerializer(this.SPATIAL_FORMAT)
	this.STATEMENT_LIBRARY = new this.STATEMENT_LIBRARY_CLASS(this)
  }
  
  async initialize() {
    await super.initialize(true)   
  }
  
  /*
  **
  ** Begin a transaction
  **
  */
  
  async beginTransaction() {
      
    // this.LOGGER.trace([`${this.constructor.name}.beginTransaction()`,this.getWorkerNumber()],``)

    let stack
    this.SQL_TRACE.traceSQL(`begin transaction`)

    try {
      stack = new Error().stack
      await this.connection.beginTransaction()
      super.beginTransaction()
    } catch (e) {
      throw this.getDatabaseException(e,stack,'mysql.Connection.beginTransaction()')
    } 

  }

  /*
  **
  ** Commit the current transaction
  **
  */
  
  async commitTransaction() {
    
    // this.LOGGER.trace([`${this.constructor.name}.commitTransaction()`,this.getWorkerNumber()],``)

    let stack
    this.SQL_TRACE.traceSQL(`commit transaction`)

    try {
      super.commitTransaction()
      stack = new Error().stack
      await this.connection.commit()
    } catch (e) {
      throw this.getDatabaseException(e,stack,'mysql.Connection.commit()')
    } 

  }

  /*
  **
  ** Abort the current transaction
  **
  */
  
  async rollbackTransaction(cause) {

    // this.LOGGER.trace([`${this.constructor.name}.rollbackTransaction()`,this.getWorkerNumber()],``)

    this.checkConnectionState(cause)

    // If rollbackTransaction was invoked due to encounterng an error and the rollback operation results in a second exception being raised, log the exception raised by the rollback operation and throw the original error.
    // Note the underlying error is not thrown unless the rollback itself fails. This makes sure that the underlying error is not swallowed if the rollback operation fails.
            
    let stack;       
    this.SQL_TRACE.traceSQL(`rollback transaction`)
    
    try {
      super.rollbackTransaction()
      stack = new Error().stack
      await this.connection.rollback()
    } catch (e) {
      const newIssue = this.getDatabaseException(e,stack,'mysql.Connection.rollback()')
      this.checkCause('ROLLBACK TRANSACTION',cause,newIssue)
    }
  }
  
  async createSavePoint() {

    // this.LOGGER.trace([`${this.constructor.name}.createSavePoint()`,this.getWorkerNumber()],``)

    await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_CREATE_SAVE_POINT)
    super.createSavePoint()
   }
  
  async restoreSavePoint(cause) {

    // this.LOGGER.trace([`${this.constructor.name}.restoreSavePoint()`,this.getWorkerNumber()],``)

    this.checkConnectionState(cause)

    // If restoreSavePoint was invoked due to encounterng an error and the restore operation results in a second exception being raised, log the exception raised by the restore operation and throw the original error.
    // Note the underlying error is not thrown unless the restore itself fails. This makes sure that the underlying error is not swallowed if the restore operation fails.
    
    try {
      await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_RESTORE_SAVE_POINT)
      super.restoreSavePoint()
    } catch (newIssue) {
      this.checkCause('RESTORE SAVPOINT',cause,newIssue)
    }
  }  

  async releaseSavePoint() {

    // this.LOGGER.trace([`${this.constructor.name}.releaseSavePoint()`,this.getWorkerNumber()],``)

    await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_RELEASE_SAVE_POINT)   
    super.releaseSavePoint()
  } 

  /*
  **
  ** The following methods are used by JSON_TABLE() style import operations  
  **
  */

  /*
  **
  **  Upload a JSON File to the server. Optionally return a handle that can be used to process the file
  **
  */
 
  async uploadFile(importFilePath) {

	const is = await new Promise((resolve,reject) => {
      const stack = new Error().stack
      const inputStream = fs.createReadStream(importFilePath);
      inputStream.once('open',() => {resolve(inputStream)}).once('error',(err) => {reject(err.code === 'ENOENT' ? new FileNotFound(this,err,stack,importFilePath) : new FileError(this,err,stack,importFilePath) )})
    })
	
    const exportFileHeader = new ExportFileHeader (is, importFilePath, this.LOGGER)

	try {
	  await finished(exportFileHeader);
	} catch (e) { /* Expected to throw Premature Close */}

    this.setSystemInformation(exportFileHeader.SYSTEM_INFORMATION)
    this.setMetadata(exportFileHeader.METADATA)
    
    let results = await this.createStagingTable()
    results = await this.loadStagingTable(importFilePath,true)
    return results;
  }

  /*
  **
  **  Process a JSON File that has been uploaded to the server. 
  **
  */
  
  processLog(results,operation) {
    if (results[0].logRecords !== null) {
      const log = JSON.parse(results[0].logRecords)
      super.processLog(log, operation, this.status, this.LOGGER)
      return log
    }
    else {
      return null
    }
  }

  async processFile(hndl) {

    const options = {
      booleanStorgeOption  : this.DATA_TYPES.storageOptions.BOOLEAN_TYPE
	, xmlStorageOption     : this.DATA_TYPES.storageOptions.XML_TYPE
	}
	
	const typeMappings = await this.getVendorDataTypeMappings()
	 
    const sqlStatement = `SET @RESULTS = ''; CALL YADAMU_IMPORT(?,?,?,@RESULTS); SELECT @RESULTS "logRecords";`;                     
    let results = await  this.executeSQL(sqlStatement,[typeMappings,this.CURRENT_SCHEMA, JSON.stringify(options)])
    results = results.pop()
    return this.processLog(results,'JSON_TABLE')
  }
  
  /*
  **
  ** The following methods are used by the YADAMU DBReader class
  **
  */
  
  /*
  **
  **  Generate the SystemInformation object for an Export operation
  **
  */
  
  async getSystemInformation() {     
  
    const results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_SYSTEM_INFORMATION) 
    const sysInfo = results[0];

    return Object.assign(
	  super.getSystemInformation()
	, {
        sessionUser                 : sysInfo.SESSION_USER
      , dbName                      : sysInfo.DATABASE_NAME
      , serverHostName              : sysInfo.SERVER_HOST
      , databaseVersion             : sysInfo.DATABASE_VERSION
      , serverVendor                : sysInfo.SERVER_VENDOR_ID
	  , yadamuInstanceID            : sysInfo.YADAMU_INSTANCE_ID
	  , yadamuInstallationTimestamp : sysInfo.YADAMU_INSTALLATION_TIMESTAMP
      , nls_parameters              : {
          serverCharacterSet        : sysInfo.SERVER_CHARACTER_SET
        , databaseCharacterSet      : sysInfo.DATABASE_CHARACTER_SET
        }
      }
	)
  }

  /*
  **
  **  Generate a set of DDL operations from the metadata generated by an Export operation
  **
  */

  async getDDLOperations() {
	// MySQL 8.0.13 or later exports the schema's own DDL. Older versions return undefined, and the DDL is generated from the metadata.
	return YadamuLibrary.compareVersions(this.DATABASE_VERSION,'8.0.13') < 0 ? undefined : await this.generateDDL(this.CURRENT_SCHEMA)
  }

  async generateDDL(schema) {

	/*
	**
	** The schema's tables, functions, views (a view after the views it uses), procedures, and then, marked POST_DATA, its foreign keys and triggers, as SHOW CREATE reports them.
	** Events are not exported. A definer is left out, so the objects are created with the current user as their definer. SHOW CREATE leaves a reference to an object in the same
	** schema unqualified, and the statements are applied with the target schema as the default database. A reference qualified with the schema's own name is replaced.
	**
	*/

	const library = this.STATEMENT_LIBRARY_CLASS
	const qualifiedName = (name) => { return `${this.quoteIdentifier(schema)}.${this.quoteIdentifier(name)}` }
	const schemaReference = new RegExp(`${this.quoteIdentifier(schema).replace(/[.*+?^${}()|[\]\\]/g,'\\$&')}\\.`,'g')
	const replaceSchema = (ddl) => { return ddl.replace(schemaReference,'`%%SCHEMA%%`.') }
	const removeDefiner = (ddl) => { return ddl.replace(this.DEFINER_CLAUSE,'') }
	// A routine or trigger is replayed with the sql_mode and collation_connection it was created with, as mysqldump does.
	const withSQLMode = (row,ddl) => { return `${library.SQL_MODE_MARKER}${row.sql_mode} COLLATION=${row.collation_connection} */ ${ddl}` }

	return await this.withoutAnsiQuotes(async () => {

	  const tables = []
	  const foreignKeys = []
	  for (const table of await this.executeSQL(library.SQL_DDL_TABLES,[schema])) {
	    const [row] = await this.executeSQL(`show create table ${qualifiedName(table.TABLE_NAME)}`)
	    // Foreign keys are moved out of the table's DDL into ALTER TABLE statements, which are applied after the data is loaded.
	    const lines = row['Create Table'].split('\n')
	    const end = lines.findIndex((line,idx) => { return (idx > 0) && line.startsWith(')') })
	    const definitions = lines.slice(1,end).map((line) => { return line.replace(/,$/,'') })
	    const isForeignKey = (definition) => { return /^\s*CONSTRAINT `(?:[^`]|``)+` FOREIGN KEY /.test(definition) }
	    tables.push(replaceSchema([lines[0],definitions.filter((definition) => { return !isForeignKey(definition) }).join(',\n'),...lines.slice(end)].join('\n')))
	    definitions.filter(isForeignKey).forEach((definition) => {
	      foreignKeys.push(`${library.POST_DATA_MARKER}alter table ${this.quoteIdentifier(table.TABLE_NAME)} add ${replaceSchema(definition.trim())}`)
	    })
	  }

	  const functions = []
	  const procedures = []
	  for (const routine of await this.executeSQL(library.SQL_DDL_ROUTINES,[schema])) {
	    const routineType = routine.ROUTINE_TYPE === 'FUNCTION' ? 'Function' : 'Procedure'
	    const [row] = await this.executeSQL(`show create ${routine.ROUTINE_TYPE.toLowerCase()} ${qualifiedName(routine.ROUTINE_NAME)}`)
	    const ddl = withSQLMode(row,replaceSchema(removeDefiner(row[`Create ${routineType}`])))
	    ;(routine.ROUTINE_TYPE === 'FUNCTION' ? functions : procedures).push(ddl)
	  }

	  // Order the views so that each view follows the views it uses.
	  const dependencies = new Map()
	  for (const row of await this.executeSQL(library.SQL_DDL_VIEWS,[schema])) {
	    dependencies.set(row.TABLE_NAME,[...(dependencies.get(row.TABLE_NAME) || []),...(row.DEPENDS_ON ? [row.DEPENDS_ON] : [])])
	  }
	  const viewNames = []
	  const addView = (viewName,path = []) => {
	    if (viewNames.includes(viewName) || path.includes(viewName)) {
	      return
	    }
	    dependencies.get(viewName).forEach((dependsOn) => { addView(dependsOn,[...path,viewName]) })
	    viewNames.push(viewName)
	  }
	  Array.from(dependencies.keys()).forEach((viewName) => { addView(viewName) })
	  const views = []
	  for (const viewName of viewNames) {
	    const [row] = await this.executeSQL(`show create view ${qualifiedName(viewName)}`)
	    views.push(replaceSchema(removeDefiner(row['Create View'])))
	  }

	  const triggers = []
	  for (const trigger of await this.executeSQL(library.SQL_DDL_TRIGGERS,[schema])) {
	    const [row] = await this.executeSQL(`show create trigger ${qualifiedName(trigger.TRIGGER_NAME)}`)
	    triggers.push(`${library.POST_DATA_MARKER}${withSQLMode(row,replaceSchema(removeDefiner(row['SQL Original Statement'])))}`)
	  }

	  return [...tables,...functions,...views,...procedures,...foreignKeys,...triggers]
	})
  }
    
  async getSchemaMetadata() {
    return await this.executeSQL(this.STATEMENT_LIBRARY.SQL_SCHEMA_INFORMATION,[this.CURRENT_SCHEMA])

  }

  async _getInputStream(queryInfo) {
	  
    /*
    **
    **	If the previous pipleline operation failed, it appears that the driver will hang when creating a new QueryStream...
	**
	*/
		
    if (this.PREVIOUS_PIPELINE_ABORTED === true) {
	  this.LOGGER.warning([this.DATABASE_VENDOR,'INPUT STREAM',queryInfo.TABLE_NAME],'Pipeline Aborted. Switching database connection')
	  await this.closeConnection()
	  this.connection = this.connection = this.isManager() ? await this.getConnectionFromPool() : await this.manager.getConnectionFromPool()
	  await this.configureConnection()
	}

    /*
    **
    ** Intermittant Timeout problem with MySQL causes premature abort on Input Stream
    ** If this occures set READ_KEEP_ALIVE to a value >  0 Use a KeepAlive query to prevent Timeouts on the MySQL Connection.
    ** Use a local keepAliveHdl to allow for parallel operaitons
    **
    ** Use setInterval.. 
    ** It appears that the keepAlive Promises do not resolve until input stream has been emptied.
    **
    **
    */

    let keepAliveHdl = undefined
   
    if (this.keepAliveInterval > 0) {
      this.LOGGER.info([`${this.constructor.name}.getInputStream()`],`Stating Keep Alive. Interval ${this.keepAliveInterval}ms.`)
      keepAliveHdl = setInterval(this.keepAlive,this.keepAliveInterval,this)
    }

    let attemptReconnect = this.ATTEMPT_RECONNECTION;
    while (true) {
      // Exit with result or exception.  
	  let stack
      try {
        this.SQL_TRACE.traceSQL(queryInfo.SQL_STATEMENT)
        stack = new Error().stack
        const sqlStartTime = performance.now()
        const is = this.connection.connection.query({sql: queryInfo.SQL_STATEMENT, rowsAsArray: true}).stream()
        is.on('end',async () => {
		  // this.LOGGER.trace([`${this.constructor.name}.getInputStream()`,`${is.constructor.name}.onEnd()`,`${queryInfo.TABLE_NAME}`],``) 
          if (keepAliveHdl !== undefined) {
            clearInterval(keepAliveHdl)
            keepAliveHdl = undefined
          }
        })
        return is;
      } catch (e) {
        const cause = this.getDatabaseException(e,stack,queryInfo.SQL_STATEMENT)
        if (attemptReconnect && cause.lostConnection()) {
          attemptReconnect = false;
          // reconnect() throws cause if it cannot reconnect...
          await this.reconnect(cause,'SQL')
          continue;
        }
        throw cause
      }      
    }   
        
  }      

  async keepAlive(dbi) {
    // Prevent Connections with Long Running streaming operations from timing out..
    dbi.yadamuLogger.info([`${this.constructor.name}.keepAlive()`],`Row [${dbi.parser.getCounter()}]`)
    try {
      const results = await dbi.executeSQL('select 1')
    } catch (e) {
      // Don't care of timeout query fails
    }
  }

  classFactory(yadamu) {
    return new MySQLDBI(yadamu,this,this.connectionParameters,this.parameters)
  }
  
  get THREADED_PARALLEL_SUPPORTED()   { return true }
  get WORKER_MODULE_URL()             { return import.meta.url }
  
  async getConnectionID() {
    const results = await this.executeSQL(`select connection_id() "pid"`)
    const pid = results[0].pid
    return pid
  }

  getWorkerState() {
	// The connection properties include a function (infileStreamFactory), which cannot be posted to a worker thread.
	const state = super.getWorkerState()
	state.connectionProperties = { ...state.connectionProperties }
	delete state.connectionProperties.infileStreamFactory
	return state
  }

  hydrateWorkerState(state) {
	state.connectionProperties.infileStreamFactory = MySQLConstants.CONNECTION_PROPERTY_DEFAULTS.infileStreamFactory
	super.hydrateWorkerState(state)
  }
    
}

export { MySQLDBI as default }