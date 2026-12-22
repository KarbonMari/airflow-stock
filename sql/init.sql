\set ON_ERROR_STOP on
CREATE DATABASE meta;
BEGIN;
\i /source/ddl_plus_NSI.txt
SET LOCAL search_path TO bd_shops;
\i /source/dump1.sql
COMMIT;
