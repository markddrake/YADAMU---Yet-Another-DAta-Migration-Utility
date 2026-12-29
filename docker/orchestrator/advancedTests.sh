#!/bin/bash
set -e

# Source environment variables
. /usr/local/bin/setEnvironment.sh

echo "============================================"
echo "YADAMU QA Advanced Test Suite"
echo "============================================"
echo ""

# Remove the test container
docker stop $CONTAINER_NAME 2>/dev/null || true
docker rm $CONTAINER_NAME 2>/dev/null || true

echo ""

# The DDL and vector suites (chooseTest.sh advanced). A full run starts them after standard and before extended. They use
# only the standing stack, so unlike standard this task doesn't need yadamu-db3.
export YADAMU_TASK_NAME=advanced

echo "Starting task YADAMU:$YADAMU_TASK_NAME using container $CONTAINER_NAME."
docker run \
    --security-opt=seccomp:unconfined \
    --name $CONTAINER_NAME \
    --memory="$MEMORY" \
    -v ${VOLUME}:/usr/src/YADAMU/mnt \
    --network $NETWORK \
    -e YADAMU_TEST_NAME=$YADAMU_TASK_NAME \
    -e YADAMU_THREADED \
    -e YADAMU_SKIP_TESTS \
    -d $IMAGE

echo "Tailing logs from $CONTAINER_NAME (Ctrl+C to exit)..."
docker logs -f $CONTAINER_NAME &    # Background process for viewing
LOG_PID=$!

docker wait $CONTAINER_NAME         # BLOCKS until container exits

kill $LOG_PID 2>/dev/null || true
echo "Completed task YADAMU:$YADAMU_TASK_NAME using container $CONTAINER_NAME."
docker rm $CONTAINER_NAME 2>/dev/null || true
