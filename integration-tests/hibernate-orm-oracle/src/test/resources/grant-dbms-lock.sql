-- DBMS_LOCK.REQUEST, the native lock of locked writes, needs EXECUTE on SYS.DBMS_LOCK, which isn't granted by default.
-- The image runs this as SYS in the root container; the application's user lives in the pluggable database.
alter session set container = quarkus;
grant execute on sys.dbms_lock to quarkus;
