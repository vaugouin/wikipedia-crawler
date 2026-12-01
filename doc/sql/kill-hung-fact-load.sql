-- Stops the load of 2026-12-01 that hung on its first UPDATE: load-production-facts-en.sql joined
-- T_WC_T2S_MOVIE on ID_WIKIDATA with COLLATE utf8mb4_general_ci, while both columns are
-- utf8mb4_unicode_ci since 2026-11-30, so neither index could be used (60,029 rows, each against
-- the whole movie table). Ctrl+C on runsqlvaugouindb.sh is not enough: the client runs inside the
-- database container through `docker exec -i`, and the server goes on with the statement.
-- Run by Philippe (KILL needs the PROCESS privilege), after Ctrl+C on the hung command.
-- Kills the CONNECTION, not only the query: the client of the hung run would otherwise go on to
-- the next UPDATE of the same file, written with the same COLLATE. The UPDATE is rolled back; the
-- rows inserted before it stay, and the corrected file deletes and inserts them again.

-- 1. What runs, before.
SELECT ID, USER, TIME, STATE, LEFT(INFO, 160) AS QUERY
FROM information_schema.PROCESSLIST
WHERE COMMAND <> 'Sleep' AND ID <> CONNECTION_ID() ORDER BY TIME DESC;

-- 2. The statement of a fact load that forces the general collation on a T2S join.
SET @id = (SELECT ID FROM information_schema.PROCESSLIST
           WHERE ID <> CONNECTION_ID() AND COMMAND = 'Query'
             AND INFO LIKE 'UPDATE T\_WC\_T2S\_%' AND INFO LIKE '%COLLATE utf8mb4\_general\_ci%'
           ORDER BY TIME DESC LIMIT 1);
SELECT @id AS CONNECTION_TO_KILL;
SET @s = IF(@id IS NULL, 'DO 0', CONCAT('KILL CONNECTION ', @id));
PREPARE k FROM @s;
EXECUTE k;
DEALLOCATE PREPARE k;

-- 3. What runs, after (the killed connection may show "Killed" for a few seconds while it rolls back).
SELECT ID, USER, TIME, STATE, LEFT(INFO, 160) AS QUERY
FROM information_schema.PROCESSLIST
WHERE COMMAND <> 'Sleep' AND ID <> CONNECTION_ID() ORDER BY TIME DESC;
