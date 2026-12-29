export STAGE=/home/yugabyte/stage
cd $STAGE
mkdir -p $STAGE/log
export DB_USER=postgres
export DB_DBNAME=yadamu
export DB_PORT=5433
# Run a script with ysqlsh and stop on any error, except the ones YugabyteDB is expected to raise:
# YADAMU_COMPARE.sql defines a plpython3u function and a PostGIS geometry function, and YugabyteDB has neither.
EXPECTED_ERRORS='ERROR:  language "plpython3u" does not exist|ERROR:  type geometry does not exist'
run_sql() {
  local log=$1; shift
  local rc=0
  ysqlsh -U $DB_USER -h$HOSTNAME -p $DB_PORT -a -e "$@" > log/$log.log 2> log/$log.err || rc=$?
  cat log/$log.err >&2
  if [ $rc -ne 0 ]; then
    echo "configure.sh: ysqlsh $* failed (exit $rc)" >&2
    exit $rc
  fi
  if grep -E 'ERROR:|FATAL:' log/$log.err | grep -v -E "$EXPECTED_ERRORS" > log/$log.unexpected; then
    echo "configure.sh: unexpected errors running ysqlsh $*:" >&2
    cat log/$log.unexpected >&2
    exit 1
  fi
}
run_sql configure                           -v ON_ERROR_STOP=1 -f setup/configure.sql
run_sql YADAMU_PG14_POLYFILL -d $DB_DBNAME  -v ON_ERROR_STOP=1 -f sql/YADAMU_PG14_POLYFILL.sql
run_sql YADAMU_IMPORT        -d $DB_DBNAME  -v ON_ERROR_STOP=1 -f sql/YADAMU_IMPORT.sql
run_sql YADAMU_COMPARE       -d $DB_DBNAME                     -f sql/YADAMU_COMPARE.sql
