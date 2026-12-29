--
-- Version 23.26 (26ai) Specific Configuration
--
@@configure_CDB
--
@@configure_redo
--
-- 26ai Database Free and Enterprise Edition both report release 23.26. Free is capped at about 1.5 GB of SGA,
-- so it only gets a larger shared pool (configure_2326_free.sql); Enterprise Edition is sized like the other
-- versions (configure_memory.sql).
--
column EDITION_SCRIPT new_value EDITION_SCRIPT
select case when EDITION = 'FREE' then 'configure_2326_free' else 'configure_memory' end EDITION_SCRIPT
  from V$INSTANCE
/
@@&EDITION_SCRIPT
--
--
-- HNSW vector indexes (INMEMORY NEIGHBOR GRAPH) are held in the vector pool, which is part of the SGA and is 0 by default. Enterprise Edition only:
-- Free has no SGA to spare (see configure_2326_free.sql). The setting is static here; configure.sh restarts the database when the restartRequired marker exists.
--
column VECTOR_MEMORY_SCRIPT new_value VECTOR_MEMORY_SCRIPT
select case when EDITION = 'FREE' then 'configure_none' else 'configure_vector_memory' end VECTOR_MEMORY_SCRIPT
  from V$INSTANCE
/
@@&VECTOR_MEMORY_SCRIPT
--
