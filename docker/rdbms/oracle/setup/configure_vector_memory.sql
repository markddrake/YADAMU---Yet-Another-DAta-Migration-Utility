--
-- Vector pool for HNSW vector indexes (called from configure_2326.sql). Takes effect on restart.
--
alter system set vector_memory_size=512M scope=spfile
/
host touch &STAGE_LOCATION/restartRequired
--
