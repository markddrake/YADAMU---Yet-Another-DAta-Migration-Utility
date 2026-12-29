
import fs                             from 'fs';

import { 
  performance 
}                                     from 'perf_hooks';
							          
/* Database Vendors API */                                    

import mariadb                        from 'mariadb';
	          
/* Yadamu Core */                                    
							          
import YadamuConstants                from '../../lib/yadamuConstants.js'
import YadamuLibrary                  from '../../lib/yadamuLibrary.js'

/* Yadamu DBI */                                    
							          							          
import YadamuDBI                      from '../base/yadamuDBI.js'
import DBIConstants                   from '../base/dbiConstants.js'

/* Vendor Specific DBI Implimentation */                                   

import Comparitor                     from './mariadbCompare.js'
import DatabaseError                  from './mariadbException.js'
import DataTypes                      from './mariadbDataTypes.js'
import Parser                         from './mariadbParser.js'
import StatementGenerator             from './mariadbStatementGenerator.js'
import StatementLibrary               from './mariadbStatementLibrary.js'
import OutputManager                  from './mariadbOutputManager.js'
import Writer                         from './mariadbWriter.js'
							          
import MariadbConstants               from './mariadbConstants.js'

class MariadbDBI extends YadamuDBI {
    
  // Until we have static constants

  static get SQL_CONFIGURE_CONNECTION()                       { return _SQL_CONFIGURE_CONNECTION }
  static get SQL_GET_CONNECTION_INFORMATION()                 { return _SQL_GET_CONNECTION_INFORMATION }
  static get SQL_SYSTEM_INFORMATION()                         { return _SQL_SYSTEM_INFORMATION }
  static get SQL_GET_DLL_STATEMENTS()                         { return _SQL_GET_DLL_STATEMENTS }
  static get SQL_CREATE_SAVE_POINT()                          { return _SQL_CREATE_SAVE_POINT }  
  static get SQL_RESTORE_SAVE_POINT()                         { return _SQL_RESTORE_SAVE_POINT }
  static get SQL_RELEASE_SAVE_POINT()                         { return _SQL_RELEASE_SAVE_POINT }

  // The mariadb driver's default pool connectionLimit
  static get DRIVER_CONNECTION_LIMIT()                        { return 10 }

  static #DBI_PARAMETERS

  static get DBI_PARAMETERS()  { 
	this.#DBI_PARAMETERS = this.#DBI_PARAMETERS || Object.freeze({
      ...DBIConstants.DBI_PARAMETERS
    , ...MariadbConstants.DBI_PARAMETERS
    })
	return this.#DBI_PARAMETERS
  }
   
  get DBI_PARAMETERS() {
	return MariadbDBI.DBI_PARAMETERS
  }

  // Instance level getters.. invoke as this.METHOD

  // Not available until configureConnection() has been called 
 
  // Define Getters based on configuration settings here
 
  // Override YadamuDBI

  get DATABASE_KEY()                 { return MariadbConstants.DATABASE_KEY};
  get DATABASE_VENDOR()              { return MariadbConstants.DATABASE_VENDOR};
  get SOFTWARE_VENDOR()              { return MariadbConstants.SOFTWARE_VENDOR};
  get SQL_COPY_OPERATIONS()          { return true }
  get STATEMENT_TERMINATOR()         { return MariadbConstants.STATEMENT_TERMINATOR };

  // Enable configuration via command line parameters

  // Not available until configureConnection() has been called 

  get LOWER_CASE_TABLE_NAMES()       { this._LOWER_CASE_TABLE_NAMES }
  set LOWER_CASE_TABLE_NAMES(v)      { this._LOWER_CASE_TABLE_NAMES = v }
  get IDENTIFIER_TRANSFORMATION()    { return (this._LOWER_CASE_TABLE_NAMES> 0) ? 'LOWERCASE_TABLE_NAMES' : super.IDENTIFIER_TRANSFORMATION }

  // The VECTOR type was added in MariaDB 11.7. An older version stores a vector as JSON.
  get VECTOR_SUPPORTED()             { return YadamuLibrary.compareVersions(this.DATABASE_VERSION,'11.7') >= 0 }

  static get DEFAULT_STAGING_PLATFORM() { return DBIConstants.LOADER_STAGING[0]}
  get SUPPORTED_STAGING_PLATFORMS()     { return DBIConstants.LOADER_STAGING }
  get SUPPORTED_STAGING_FORMATS()       { return DBIConstants.CSV_FORMAT }
    
  addVendorExtensions(connectionProperties) {

    Object.assign(connectionProperties,MariadbConstants.CONNECTION_PROPERTY_DEFAULTS)
	return connectionProperties
	
  }
  
  constructor(yadamu,manager,connectionSettings,parameters) {

    super(yadamu,manager,connectionSettings,parameters)
	
	this.COMPARITOR_CLASS = Comparitor
    this.DATABASE_ERROR_CLASS = DatabaseError
    this.PARSER_CLASS = Parser
    this.STATEMENT_GENERATOR_CLASS = StatementGenerator
    this.STATEMENT_LIBRARY_CLASS = StatementLibrary
    this.OUTPUT_MANAGER_CLASS = OutputManager
    this.WRITER_CLASS = Writer	
	
	this.DATA_TYPES = DataTypes
	this.DATA_TYPES.storageOptions.BOOLEAN_TYPE = this.parameters.MARIADB_BOOLEAN_STORAGE_OPTION || this.DBI_PARAMETERS.BOOLEAN_STORAGE_OPTION || this.DATA_TYPES.storageOptions.BOOLEAN_TYPE
	this.DATA_TYPES.storageOptions.SET_TYPE     = this.parameters.MARIADB_SET_STORAGE_OPTION     || this.DBI_PARAMETERS.SET_STORAGE_OPTION     || this.DATA_TYPES.storageOptions.SET_TYPE
	this.DATA_TYPES.storageOptions.ENUM_TYPE    = this.parameters.MARIADB_ENUM_STORAGE_OPTION    || this.DBI_PARAMETERS.ENUM_STORAGE_OPTION    || this.DATA_TYPES.storageOptions.ENUM_TYPE
	this.DATA_TYPES.storageOptions.XML_TYPE     = this.parameters.MARIADB_XML_STORAGE_OPTION     || this.DBI_PARAMETERS.XML_STORAGE_OPTION     || this.DATA_TYPES.storageOptions.XML_TYPE

    this.pool = undefined;
	
  }
  
  async testConnection() {   
    let stack
    try {
      stack = new Error().stack
	  this.connection = await mariadb.createConnection(this.CONNECTION_PROPERTIES)
	  await this.connection.end()
	  this.connection = undefined;
	} catch (e) {
      throw this.createDatabaseError(e,stack,'testConnection.getConnection()')
	} 
  }	
	     
  async configureConnection() {  

    await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_CONFIGURE_CONNECTION)

    let results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_GET_CONNECTION_INFORMATION)
    this._DATABASE_VERSION = results[0][0]

    results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_SHOW_SYSTEM_VARIABLES)
	results.forEach((row,i) => { 
	  switch (row[0]) {
		case 'lower_case_table_names':
          this.LOWER_CASE_TABLE_NAMES = parseInt(row[1])
          if (this.isManager() && (this.LOWERCASE_TABLE_NAMES > 0)) {
	        this.LOGGER.info([this.DATABASE_VENDOR,`LOWER_CASE_TABLE_NAMES`],`Table names mapped to lowercase`)
	      }
        break;
	  }
	})

	if (this.IS_WRITER) {
	  // A writer loads rows in any order, e.g. into tables created from the source's DDL, so foreign keys are not checked.
	  await this.executeSQL('SET SESSION FOREIGN_KEY_CHECKS = 0')
	}
  }

  async checkMaxAllowedPacketSize() {
	  
    const existingConnection = this.connection !== undefined
	  
    if (!existingConnection) {
	  this.connection = await this.getConnectionFromPool()
	}
    
    let results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_GET_MAX_ALLOWED_PACKET)
    if (parseInt(results[0][0]) <  MariadbConstants.MAX_ALLOWED_PACKET) {
		
	  // Need to change the setting.
		
      this.LOGGER.qaInfo([this.DATABASE_VENDOR,this.ROLE],`Increasing MAX_ALLOWED_PACKET to ${MariadbConstants.MAX_ALLOWED_PACKET}.`)
      results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_SET_MAX_ALLOWED_PACKET)
	  
	  if (existingConnection) {
		// Need to repalce the existsing connection to pick up the change. 
		this.connection = await this.getConnectionFromPool()
	  }	  
    }    
        
	if (!existingConnection) {    
      await this.closeConnection()
	}

  }
  
  getPoolProperties() {

    /*
    **
    ** The driver's default pool (connectionLimit 10, acquireTimeout 10 s) serves at most 9 in-process workers: the others fail after waiting 10 s.
    ** The pool opens minimumIdle connections when it is created, and minimumIdle defaults to connectionLimit, so a larger pool keeps the default's 10.
    **
    */

    const properties = this.getParallelPoolProperties('connectionLimit',MariadbDBI.DRIVER_CONNECTION_LIMIT)
    return ((properties === this.CONNECTION_PROPERTIES) || (properties.minimumIdle !== undefined)) ? properties : { ...properties, minimumIdle : MariadbDBI.DRIVER_CONNECTION_LIMIT }
  }

  async createConnectionPool() {
    this.logConnectionProperties()
	let sqlStartTime = performance.now()
	this.pool = mariadb.createPool(this.getPoolProperties())
	this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
    await this.checkMaxAllowedPacketSize()
  }
  
  async getConnectionFromPool() {

	// this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,,this.getWorkerNumber()],`getConnectionFromPool()`)

    let stack
    this.SQL_TRACE.comment(`Gettting Connection From Pool.`)
	try {
      const sqlStartTime = performance.now()
	  stack = new Error().stack
	  const connection = await this.pool.getConnection()
	  this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
	  connection.ping()
      return connection
	} catch (e) {
	  throw this.getDatabaseException(e,stack,'mariadb.Pool.getConnection()')
	}
  }

  async closeConnection(options) {
	  
	// this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,,this.getWorkerNumber()],`closeConnection(${(this.connection === undefined) ? undefined : this.connection.isValid()})`)
	  
    if ((this.connection !== undefined) && (typeof this.connection.end === 'function')) {
      let stack;
      try {
        stack = new Error().stac
        await this.connection.isValid() ? this.connection.release() : this.connection.destroy()
        // this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,,this.getWorkerNumber()],`Connection Closed`)
	    this.connection = undefined;
      } catch (e) {
        this.connection = undefined;
  	    throw this.getDatabaseException(e,stack,'Mariadb.Connection.end()')
	  }
	}
  };
   
  async closePool(options) {
	  
	// this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,],`closePool(${this.pool !== undefined},${(typeof this.pool.end === 'function')})`)
	  
    if ((this.pool !== undefined) && (typeof this.pool.end === 'function')) {
      let stack;
      try {
        stack = new Error().stack
        await this.pool.end()
        // this.LOGGER.trace([this.DATABASE_VENDOR,this.ROLE,,this.getWorkerNumber()],`Connection Closed`)
		this.pool = undefined;
      } catch (e) {
        this.pool = undefined;
  	    throw this.getDatabaseException(e,stack,'Mariadb.Pool.end()')
	  }
	}
	
  };
   
  async _reconnect() {
	  
	await super._reconnect()
	await this.checkMaxAllowedPacketSize()
	
  }
  async createSchema(schema) {    	
  
	const sqlStatement = `CREATE DATABASE IF NOT EXISTS "${schema}"`;					   
	const results = await this.executeSQL(sqlStatement,schema)
	return results;
    
  }
  
  async executeSQL(sqlStatement,args) {
     
	
    let stack
    let attemptReconnect = this.ATTEMPT_RECONNECTION;
    this.SQL_TRACE.traceSQL(sqlStatement)
    
	while (true) {
      // Exit with result or exception.  
      try {
        const sqlStartTime = performance.now()
		stack = new Error().stack
		const results = await this.connection.query(sqlStatement,args)
		this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
		return results;
      } catch (e) {
		const cause = this.getDatabaseException(e,stack,sqlStatement)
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
  
  async batch(sqlStatement,data) {
     
    let stack
    let attemptReconnect = this.ATTEMPT_RECONNECTION;
    this.SQL_TRACE.traceSQL(sqlStatement)
    
	while (true) {
      // Exit with result or exception.  
      try {
        const sqlStartTime = performance.now()
		stack = new Error().stack
		const results = await this.connection.batch(sqlStatement,data)
		this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
		return results;
      } catch (e) {
		const cause = this.getDatabaseException(e,stack,sqlStatement)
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

  async _executeDDL(ddl) {

	/*
	**
	** Statements marked POST_DATA (foreign keys and triggers) are deferred until finalizeData(), so the data is loaded without them.
	** Statements marked DATA (sequence values) are also deferred, and a DDL_ONLY operation, which applies the POST_DATA statements immediately, never applies them.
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

	// MariaDB keeps the text of a routine or trigger, including any leading comment, so remove the markers before the statements are executed.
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
	const [[databaseName,sqlMode,collation]] = await this.executeSQL('select database(), @@session.sql_mode, @@session.collation_connection')
	await this.executeSQL(`use ${this.quoteIdentifier(this.CURRENT_SCHEMA)}`)
	const results = []
	try {
      for (const ddlStatement of statements) {
		const statementMode = this.getSQLMode(ddlStatement)
		if (statementMode === undefined) {
          results.push(await this.executeSQL(ddlStatement))
		  continue
		}
		await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[statementMode.sqlMode,statementMode.collation])
		try {
          results.push(await this.executeSQL(statementMode.ddlStatement))
		} finally {
		  await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[sqlMode,collation])
		}
      }
	} catch (e) {
  	  this.LOGGER.handleException([this.DATABASE_VENDOR,this.ROLE,'DDL'],e)
	  return e
	} finally {
	  if (databaseName) {
	    await this.executeSQL(`use ${this.quoteIdentifier(databaseName)}`)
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
  ** MariaDB cannot disable a trigger, so the triggers on the tables being loaded are dropped for the load, and finalizeData() recreates them, in the order in which they fire.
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
	const triggers = (await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_DDL_TRIGGERS,[schema])).filter(([triggerName,tableName]) => { return tableNames.includes(tableName) })
	if (triggers.length === 0) {
	  return
	}
	const ddl = await this.withoutAnsiQuotes(async () => {
	  const statements = []
	  for (const [triggerName] of triggers) {
	    // [Trigger, sql_mode, SQL Original Statement, character_set_client, collation_connection, ...]
	    const [row] = await this.executeSQL(`show create trigger ${this.quoteIdentifier(schema)}.${this.quoteIdentifier(triggerName)}`)
	    statements.push({schema: schema, triggerName: triggerName, sqlMode: row[1], collation: row[4], ddl: row[2]})
	  }
	  return statements
	})
	this.SUSPENDED_TRIGGERS = this.SUSPENDED_TRIGGERS || []
	for (const trigger of ddl) {
	  // If the process ends before the triggers are restored, the log holds what the mariadb client needs to recreate each one.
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
	const [[databaseName,sqlMode,collation]] = await this.executeSQL('select database(), @@session.sql_mode, @@session.collation_connection')
	let failure = undefined
	try {
	  for (const trigger of triggers) {
	    try {
	      await this.executeSQL(`use ${this.quoteIdentifier(trigger.schema)}`)
	      await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[trigger.sqlMode,trigger.collation])
	      try {
	        await this.executeSQL(trigger.ddl)
	      } catch (e) {
	        // Recreating a trigger with another user as its definer needs the SET USER privilege. Without it, the trigger is recreated with the current user as its definer.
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
	  await this.executeSQL('SET SESSION sql_mode = ?, collation_connection = ?',[sqlMode,collation])
	  if (databaseName) {
	    await this.executeSQL(`use ${this.quoteIdentifier(databaseName)}`)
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
	const [[sqlMode]] = await this.executeSQL('select @@session.sql_mode')
	await this.executeSQL('SET SESSION sql_mode = ?',[sqlMode.split(',').filter((mode) => { return mode !== 'ANSI_QUOTES' }).join(',')])
	try {
	  return await operation()
	} finally {
	  await this.executeSQL('SET SESSION sql_mode = ?',[sqlMode])
	}
  }

  /*
  **
  ** Columns that cannot be inserted into tables that already exist in the target schema, e.g. tables created from the source DDL: generated columns are
  ** filled in by MariaDB. Also lists the spatial columns that have a spatial reference system, whose values are created with that SRID, and the set columns,
  ** whose values are written as a comma separated list: the metadata maps a set to JSON. And the vector columns, with their dimensions: a vector that
  ** arrives as JSON, e.g. from a database that stores vectors as JSON, is written as a vector.
  **
  */

  async getTargetTableRestrictions(schema) {
	const results = await this.executeSQL(this.STATEMENT_LIBRARY_CLASS.SQL_TARGET_TABLE_RESTRICTIONS,[schema])
	return results.reduce((restrictions,[tableName,columnName,isGenerated,srid,isSet,vectorDimensions]) => {
	  restrictions[tableName] = restrictions[tableName] || { generatedColumns: [], srids: {}, setColumns: [], vectorColumns: {} }
	  if (Number(isSet) === 1) {
	    restrictions[tableName].setColumns.push(columnName)
	  }
	  if ((vectorDimensions !== null) && (vectorDimensions !== undefined)) {
	    restrictions[tableName].vectorColumns[columnName] = Number(vectorDimensions)
	  }
	  if (Number(isGenerated) === 1) {
	    restrictions[tableName].generatedColumns.push(columnName)
	  }
	  if ((srid !== null) && (srid !== undefined)) {
	    restrictions[tableName].srids[columnName] = Number(srid)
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
    
  async initialize() {
    await super.initialize(true)
    this.setSpatialSerializer(this.SPATIAL_FORMAT)
	this.statementLibrary = new this.STATEMENT_LIBRARY_CLASS(this)
	
  }
  
  /*
  **
  ** Begin a transaction
  **
  */
  
  async beginTransaction() {

    // this.LOGGER.trace([`${this.constructor.name}.beginTransaction()`,this.getWorkerNumber()],``)

    let stack
    let attemptReconnect = this.ATTEMPT_RECONNECTION;
    this.SQL_TRACE.traceSQL(`begin transaction`)
    
    while (true) {
      // Exit with result or exception.  
      try {
        const sqlStartTime = performance.now()
		stack = new Error().stack
        await this.connection.beginTransaction()
        this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
		super.beginTransaction()
		break
      } catch (e) {
		const cause = this.createDatabaseError(e,stack,'mariadb.Connection.beginTransaction()')
		if (attemptReconnect && cause.lostConnection()) {
          attemptReconnect = false;
		  // reconnect() throws cause if it cannot reconnect...
          await this.reconnect(cause,'BEGIN TRANSACTION')
          continue;
        }
        throw cause
      }      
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
      const sqlStartTime = performance.now()
      stack = new Error().stack
      await this.connection.commit()
      this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
    } catch (e) {
	  const cause = this.getDatabaseException(e,stack,'mariadb.Connection.commit()')
	  if (cause.lostConnection()) {
        await this.reconnect(cause,'COMMIT TRANSACTION')
	  }
	  else {
        throw cause
      }      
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

    let stack
    this.SQL_TRACE.traceSQL(`rollback transaction`)
    try {
	  super.rollbackTransaction()
      const sqlStartTime = performance.now()
      stack = new Error().stack
      await this.connection.rollback()
      this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
    } catch (e) {
	  const newIssue = this.getDatabaseException(e,stack,'mariadb.Connection.rollback()')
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

    this.checkConnectionState()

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
  
  /*
  **
  **  Process a JSON File that has been uploaded to the server. 
  **
  */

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
        currentUser                 : sysInfo[1]
      , sessionUser                 : sysInfo[2]
      , dbName                      : sysInfo[0]
      , databaseVersion             : sysInfo[3]
      , serverVendor                : sysInfo[4]
	  , yadamuInstanceID            : sysInfo[8]
	  , yadamuInstallationTimestamp : sysInfo[9]
      , nls_parameters              : {
          serverCharacterSet        : sysInfo[6]
        , databaseCharacterSet      : sysInfo[7]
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
	// MariaDB 10.3 or later, which has sequences, exports the schema's own DDL. Older versions return undefined, and the DDL is generated from the metadata.
	return YadamuLibrary.compareVersions(this.DATABASE_VERSION,'10.3') < 0 ? undefined : await this.generateDDL(this.CURRENT_SCHEMA)
  }

  async generateDDL(schema) {

	/*
	**
	** The schema's sequences, tables, functions, views (a view after the views it uses), procedures, and then, marked POST_DATA, its foreign keys and triggers, as SHOW CREATE
	** reports them, and, marked DATA, the next value of each sequence. Events are not exported. A definer is left out, so the objects are created with the current user as
	** their definer. SHOW CREATE leaves a reference to an object in the same schema unqualified, and the statements are applied with the target schema as the default database.
	** A reference qualified with the schema's own name, e.g. a default that takes the next value of a sequence, is replaced.
	**
	*/

	const library = this.STATEMENT_LIBRARY_CLASS
	const qualifiedName = (name) => { return `${this.quoteIdentifier(schema)}.${this.quoteIdentifier(name)}` }
	const escapeRegExp = (value) => { return value.replace(/[.*+?^${}()|[\]\\]/g,'\\$&') }
	const schemaReference = new RegExp(`${escapeRegExp(this.quoteIdentifier(schema))}\\.`,'g')
	const replaceSchema = (ddl) => { return ddl.replace(schemaReference,'`%%SCHEMA%%`.') }
	const removeDefiner = (ddl) => { return ddl.replace(this.DEFINER_CLAUSE,'') }
	// A routine or trigger is replayed with the sql_mode and collation_connection it was created with, as mariadb-dump does.
	const withSQLMode = (sqlMode,collation,ddl) => { return `${library.SQL_MODE_MARKER}${sqlMode} COLLATION=${collation} */ ${ddl}` }

	return await this.withoutAnsiQuotes(async () => {

	  const sequences = []
	  const sequenceValues = []
	  for (const [sequenceName] of await this.executeSQL(library.SQL_DDL_SEQUENCES,[schema])) {
	    // [Table, Create Table]
	    const [row] = await this.executeSQL(`show create sequence ${qualifiedName(sequenceName)}`)
	    sequences.push(row[1])
	    // The value the sequence returns next. The values it has cached are skipped, as they are when the server restarts.
	    const [[nextValue]] = await this.executeSQL(`select next_not_cached_value from ${qualifiedName(sequenceName)}`)
	    sequenceValues.push(`${library.DATA_MARKER}select setval(${this.quoteIdentifier(sequenceName)},${nextValue},0)`)
	  }

	  // SHOW CREATE TABLE leaves out a spatial column's spatial reference system.
	  const spatialColumns = {}
	  for (const [tableName,columnName,srid] of await this.executeSQL(library.SQL_DDL_SPATIAL_COLUMNS,[schema])) {
	    spatialColumns[tableName] = {...(spatialColumns[tableName] || {}), [columnName] : srid}
	  }

	  const tables = []
	  const foreignKeys = []
	  for (const [tableName] of await this.executeSQL(library.SQL_DDL_TABLES,[schema])) {
	    // [Table, Create Table]
	    const [row] = await this.executeSQL(`show create table ${qualifiedName(tableName)}`)
	    // Foreign keys are moved out of the table's DDL into ALTER TABLE statements, which are applied after the data is loaded.
	    const lines = row[1].split('\n')
	    const end = lines.findIndex((line,idx) => { return (idx > 0) && line.startsWith(')') })
	    const srids = spatialColumns[tableName] || {}
	    const definitions = lines.slice(1,end).map((line) => {
	      const definition = line.replace(/,$/,'')
	      const columnName = Object.keys(srids).find((columnName) => { return definition.startsWith(`  ${this.quoteIdentifier(columnName)} `) })
	      return columnName === undefined ? definition : definition.replace(/^(\s*`(?:[^`]|``)+`\s+\w+)/,`$1 REF_SYSTEM_ID=${srids[columnName]}`)
	    })
	    const isForeignKey = (definition) => { return /^\s*CONSTRAINT `(?:[^`]|``)+` FOREIGN KEY /.test(definition) }
	    tables.push(replaceSchema([lines[0],definitions.filter((definition) => { return !isForeignKey(definition) }).join(',\n'),...lines.slice(end)].join('\n')))
	    definitions.filter(isForeignKey).forEach((definition) => {
	      foreignKeys.push(`${library.POST_DATA_MARKER}alter table ${this.quoteIdentifier(tableName)} add ${replaceSchema(definition.trim())}`)
	    })
	  }

	  const functions = []
	  const procedures = []
	  for (const [routineType,routineName] of await this.executeSQL(library.SQL_DDL_ROUTINES,[schema])) {
	    // [Function | Procedure, sql_mode, Create Function | Create Procedure, character_set_client, collation_connection, Database Collation]
	    const [row] = await this.executeSQL(`show create ${routineType.toLowerCase()} ${qualifiedName(routineName)}`)
	    const ddl = withSQLMode(row[1],row[4],replaceSchema(removeDefiner(row[2])))
	    ;(routineType === 'FUNCTION' ? functions : procedures).push(ddl)
	  }

	  // Order the views so that each view follows the views it uses.
	  const definitions = new Map(await this.executeSQL(library.SQL_DDL_VIEWS,[schema]))
	  const viewNames = []
	  const addView = (viewName,path = []) => {
	    if (viewNames.includes(viewName) || path.includes(viewName)) {
	      return
	    }
	    Array.from(definitions.keys()).filter((dependsOn) => { return (dependsOn !== viewName) && definitions.get(viewName).includes(qualifiedName(dependsOn)) }).forEach((dependsOn) => { addView(dependsOn,[...path,viewName]) })
	    viewNames.push(viewName)
	  }
	  Array.from(definitions.keys()).forEach((viewName) => { addView(viewName) })
	  const views = []
	  for (const viewName of viewNames) {
	    // [View, Create View, character_set_client, collation_connection]
	    const [row] = await this.executeSQL(`show create view ${qualifiedName(viewName)}`)
	    views.push(replaceSchema(removeDefiner(row[1])))
	  }

	  const triggers = []
	  for (const [triggerName] of await this.executeSQL(library.SQL_DDL_TRIGGERS,[schema])) {
	    // [Trigger, sql_mode, SQL Original Statement, character_set_client, collation_connection, ...]
	    const [row] = await this.executeSQL(`show create trigger ${qualifiedName(triggerName)}`)
	    triggers.push(`${library.POST_DATA_MARKER}${withSQLMode(row[1],row[4],replaceSchema(removeDefiner(row[2])))}`)
	  }

	  return [...sequences,...tables,...functions,...views,...procedures,...foreignKeys,...triggers,...sequenceValues]
	})
  }
    
  async getSchemaMetadata() {

    // Cannot use JSON_ARRAYAGG for DATA_TYPES and SIZE_CONSTRAINTS beacuse MYSQL implementation of JSON_ARRAYAGG does not support ordering

    const results = await this.executeSQL(this.statementLibrary.SQL_SCHEMA_INFORMATION,[this.CURRENT_SCHEMA])
    const schemaInfo = this.generateSchemaInfo(results) 
    return schemaInfo

  }

  async _getInputStream(queryInfo) {
	  
    if (this.ACTIVE_INPUT_STREAM === true) {
	  this.LOGGER.warning([this.DATABASE_VENDOR,'INPUT STREAM',queryInfo.TABLE_NAME],'Pipeline Aborted. Switching database connection')
	  await this.closeConnection()
	  this.connection = this.connection = this.isManager() ? await this.getConnectionFromPool() : await this.manager.getConnectionFromPool()
	  await this.configureConnection()
	}
 		
	let attemptReconnect = this.ATTEMPT_RECONNECTION;
    
    while (true) {
      // Exit with result or exception.  
	  let stack
      try {
        this.SQL_TRACE.traceSQL(queryInfo.SQL_STATEMENT)
		stack = new Error().stack
        const sqlStartTime = performance.now()
		const is = this.connection.queryStream(queryInfo.SQL_STATEMENT)
	    this.SQL_TRACE.traceTiming(sqlStartTime,performance.now())
		return is;
      } catch (e) {
		const cause = this.getDatabaseException(e,stack,sqlStatement)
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

  classFactory(yadamu) {
	return new MariadbDBI(yadamu,this,this.connectionParameters,this.parameters)
  }
  
  get THREADED_PARALLEL_SUPPORTED()   { return true }
  get WORKER_MODULE_URL()             { return import.meta.url }
  
  async getConnectionID() {
	const results = await this.executeSQL(`select connection_id() "pid"`)
	const pid = results[0][0];
    return pid
  }

  hydrateWorkerState(state) {
	// A mariadb pool opens its connections eagerly (minimumIdle defaults to connectionLimit). Each thread's pool opens connections only as its workers need them.
	state.connectionProperties.minimumIdle = 0
	super.hydrateWorkerState(state)
  }

  
}

export { MariadbDBI as default }

const _SQL_CONFIGURE_CONNECTION = `SET AUTOCOMMIT = 0, TIME_ZONE = '+00:00',SESSION INTERACTIVE_TIMEOUT = 600000, WAIT_TIMEOUT = 600000, SQL_MODE='ANSI_QUOTES,PAD_CHAR_TO_FULL_LENGTH', GROUP_CONCAT_MAX_LEN = 1024000, GLOBAL LOCAL_INFILE = 'ON'`

const _SQL_GET_CONNECTION_INFORMATION = `select substring(version(),1,instr(version(),'-Maria')-1) "DATABASE_VERSION"`

const _SQL_SYSTEM_INFORMATION   = `select database() "DATABASE_NAME", current_user() "CURRENT_USER", session_user() "SESSION_USER", version() "DATABASE_VERSION", @@version_comment "SERVER_VENDOR_ID", @@session.time_zone "SESSION_TIME_ZONE", @@character_set_server "SERVER_CHARACTER_SET", @@character_set_database "DATABASE_CHARACTER_SET"`;                     
 
const _SQL_CREATE_SAVE_POINT    = `SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

const _SQL_RESTORE_SAVE_POINT   = `ROLLBACK TO SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;

const _SQL_RELEASE_SAVE_POINT   = `RELEASE SAVEPOINT ${YadamuConstants.SAVE_POINT_NAME}`;