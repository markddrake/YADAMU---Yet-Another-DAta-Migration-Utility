export STAGE=/data/stage
cd $STAGE
mkdir -p log
mongosh --host localhost --port 27017 --file /data/stage/js/yadamuInstanceID.js
# Install the vector test database t_mgvector
mongosh --host localhost --port 27017 --file /data/stage/testdata/vectorTesting.js > log/vectorTesting.log 2>&1