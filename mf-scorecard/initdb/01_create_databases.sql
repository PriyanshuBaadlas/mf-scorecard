-- Runs once, the first time the postgres volume is created.
CREATE DATABASE mf_db;      -- fund data (tables are created by the pipeline)
CREATE DATABASE metabase;   -- Metabase's own settings
