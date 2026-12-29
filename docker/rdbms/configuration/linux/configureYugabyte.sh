export CONTAINER_NAME=$1
set -e
# Wait until YSQL accepts connections, instead of relying on a fixed startup sleep.
YUGABYTE_STARTUP_TIMEOUT=${YUGABYTE_STARTUP_TIMEOUT:-600}
deadline=$(( $(date +%s) + YUGABYTE_STARTUP_TIMEOUT ))
until [ "$(docker exec $CONTAINER_NAME sh -c 'ysqlsh -U postgres -h $HOSTNAME -p 5433 -tAc "select 1"' 2>/dev/null)" = "1" ]; do
  if [ $(date +%s) -ge $deadline ]; then
    echo "configureYugabyte.sh: $CONTAINER_NAME did not accept YSQL connections within ${YUGABYTE_STARTUP_TIMEOUT}s" >&2
    exit 1
  fi
  sleep 5
done
echo "configureYugabyte.sh: $CONTAINER_NAME accepts YSQL connections"
docker exec                                              $CONTAINER_NAME mkdir -p /home/yugabyte/stage
docker exec                                              YADAMU-SMB      mkdir -p /mount/setup/$CONTAINER_NAME
docker cp docker/rdbms/yugabyte/setup                    $CONTAINER_NAME:/home/yugabyte/stage
docker cp src/sql/postgres/                              $CONTAINER_NAME:/home/yugabyte/stage
docker exec                                              $CONTAINER_NAME mv /home/yugabyte/stage/postgres /home/yugabyte/stage/sql
# configure.sh exits non-zero on a ysqlsh error; copy its logs to the shared volume before failing.
rc=0
docker exec                                              $CONTAINER_NAME bash /home/yugabyte/stage/setup/configure.sh || rc=$?
docker exec    -u 0                                      $CONTAINER_NAME cp -r /home/yugabyte/stage/log /mnt/shared/setup/$CONTAINER_NAME
if [ $rc -ne 0 ]; then
  echo "configureYugabyte.sh: configuration of $CONTAINER_NAME failed (exit $rc); logs in /mnt/shared/setup/$CONTAINER_NAME/log" >&2
  exit $rc
fi
