export STAGE=/opt/oracle/oradata/stage
cd $STAGE
mkdir log
sqlplus sys/oracle@localhost:1521/$ORACLE_PDB  as sysdba @$STAGE/setup/configure.sql $STAGE /opt/oracle
# A version specific script that changes static parameters (configure_2326.sql) leaves this marker
if [ -f $STAGE/restartRequired ]; then
  source $STAGE/setup/restartDatabase.sh
  rm $STAGE/restartRequired
fi
echo "# Do Nothing" > extendedStringSizeAction.sh
sqlplus -s / as sysdba <<-EOF
whenever oserror exit failure
whenever sqlerror exit failure rollback
set heading off pagesize 0 feedback off linesize 400
set trimout on trimspool on termout off echo off sqlprompt ''
ALTER SESSION SET CONTAINER = CDB\$ROOT
/
VAR UTL32K_ACTION VARCHAR2(1024)
--
begin
  select case 
           when VALUE = 'EXTENDED' then
	   	     '# MAX_STRNG_SIZE = EXTENDED'
	       else
		     'source $STAGE/setup/setMaxStringSizeExtended.sh'
         end SET_32K_SCRIPT 
    into :UTL32K_ACTION
    from V\$PARAMETER
   where NAME = 'max_string_size';
exception
  when NO_DATA_FOUND then
   	:UTL32K_ACTION := '# MAX_STRNG_SIZE NOT SUPPORTED';
  when others then 
    RAISE;
end;
/
spool extendedStringSizeAction.sh
select :UTL32K_ACTION from dual;
spool off
exit
EOF
source extendedStringSizeAction.sh
sqlplus -s sys/oracle@localhost:1521/$ORACLE_PDB as sysdba <<-EOF
whenever oserror exit failure
whenever sqlerror exit failure rollback
set heading off pagesize 0 feedback off linesize 400
set trimout on trimspool on termout off echo off sqlprompt ''
VAR INSTALL_ACTION VARCHAR2(1024)
--
begin
  select 'source $STAGE/setup/installSampleSchemas.sh' 
    into :INSTALL_ACTION
    from (
	  select count(*) CNT 
	    from ALL_USERS 
	   where USERNAME in ('HR','SH','OE','PM','IX','BI')
	 ) 
   where CNT < 6;
exception
  when NO_DATA_FOUND then
   	:INSTALL_ACTION := '# SAMPLE SCHEMAS ALREADY INSTALLED';
  when others then 
    RAISE;
end;
/
spool sampleSchemas.sh
select :INSTALL_ACTION from dual;
spool off
exit
EOF
source sampleSchemas.sh
sqlplus -s sys/oracle@localhost:1521/$ORACLE_PDB as sysdba <<-EOF
whenever oserror exit failure
whenever sqlerror exit failure rollback
set heading off pagesize 0 feedback off linesize 400
set trimout on trimspool on termout off echo off sqlprompt ''
VAR INSTALL_ACTION VARCHAR2(1024)
--
declare 
  DB_VERSION NUMBER(3) := DBMS_DB_VERSION.VERSION;
begin
  select 'imp system/oracle@localhost:1521/$ORACLE_PDB  file=$STAGE/testdata/pm_online_media.exp fromuser=PM touser=PM DATA_ONLY=y' 
	into :INSTALL_ACTION
    from (
	  select count(*) CNT
        from PM.ONLINE_MEDIA 
	)
  where CNT = 0;	
exception
  when NO_DATA_FOUND then
   	:INSTALL_ACTION := '# PM.ONLINE_MEDIA ALREADY INSTALLED';
  when others then 
    RAISE;
end;
/
spool installOnlineMedia.sh
select :INSTALL_ACTION from dual;
spool off
exit
EOF
source installOnlineMedia.sh
sqlplus system/oracle@localhost:1521/$ORACLE_PDB @$STAGE/sql/COMPILE_ALL.sql $STAGE/log
sqlplus system/oracle@localhost:1521/$ORACLE_PDB @$STAGE/sql/YADAMU_COMPARE.sql $STAGE/log OFF
 # Install the vector test schema T_ORAVECTOR (23ai and later; the script exits on older versions)
sqlplus system/oracle@localhost:1521/$ORACLE_PDB @$STAGE/testdata/vectorTesting.sql > $STAGE/log/vectorTesting.log 2>&1
