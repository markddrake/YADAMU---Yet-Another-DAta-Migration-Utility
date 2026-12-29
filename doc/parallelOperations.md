# Parallel copies and worker threads

By default YADAMU copies one table at a time. Setting `PARALLEL` to a number greater than 0 copies that many tables at once. `PARALLEL` can be set on the command line (`PARALLEL=8`) or in the `parameters` section of a configuration file.

~~~
bin\copy CONFIG=myJob.json PARALLEL=8
~~~

Parallel copies are used only when both the source and the target support them. Exports to and imports from a single YADAMU file always copy one table at a time.

## Worker threads are the default

When `PARALLEL` is greater than 0, each worker runs on its own Node.js worker thread. YADAMU has done this by default since release v26-11.06 (`"THREADED": true` in `src/node/cfg/yadamuDefaults.json`).

To run the workers on the main thread instead (in-process), use either of these:

- the parameter `THREADED=false`, on the command line or in the `parameters` section of a configuration file;
- the environment variable `YADAMU_THREADED=false`. When it is set to `true` or `false`, the environment variable overrides the parameter.

Worker threads are used only when both the source and the target drivers support them. Db2 and Teradata do not. When either side does not, YADAMU runs the workers in-process and says which driver was the reason in the log:

~~~
[INFO][PIPELINE][PARALLEL][8][DB2][Postgres]: Processing 12 Tables. Worker threads are not supported by DB2DBI.
~~~

The pipeline line shows the mode that was used: `[PIPELINE][THREADED]` for worker threads, `[PIPELINE][PARALLEL]` for in-process workers.

## Memory

Each worker thread has its own copy of the Node.js runtime, the YADAMU code and the database drivers. As a sizing guide, each worker thread uses about 70 to 220 MB, depending on the drivers and the data. At `PARALLEL=16`, worker threads can use about 1 to 3.5 GB more than `PARALLEL=1`; memory figures reported by Docker include some file cache, so they read higher. In-process workers share one runtime and add about 0 to 0.6 GB at the same setting.

On a host or in a container with a memory limit, choose a `PARALLEL` value that fits within it, or set `THREADED=false`.

## Database connections

Each worker holds its own connection to the source and its own connection to the target while it copies a table. In both modes, expect each database to see about `PARALLEL` connections plus one or two for the YADAMU manager. If a database limits the number of connections (for example `max_connections` in Postgres or MySQL), make sure the limit leaves room for the parallel copy and for the database's other users.

With worker threads, each thread creates its own driver connection pool.

With in-process workers, all workers share the manager's connection pool, so the pool must be large enough for every worker:

- SQL Server, MariaDB, MySQL, Postgres, Yugabyte, CockroachDB, Redshift and Vertica: if `PARALLEL` plus two is larger than the driver's default pool size (10), YADAMU sizes the pool to `PARALLEL` plus two. If the connection properties set the pool size (`pool.max` for SQL Server, `connectionLimit` for MariaDB and MySQL, `max` for the Postgres family), YADAMU uses that value unchanged, so a value smaller than `PARALLEL` plus two makes some workers wait for a connection or fail.
- Oracle: YADAMU always sets the pool size (`poolMax`) to `PARALLEL` plus one, replacing any `poolMax` in the connection properties.
- MongoDB: the pool size is set to `PARALLEL` plus one when that is larger than 5.
- Db2: the driver's pool has no size limit.
