-- Read-only analyst access to the Gold layer (least privilege).
--
-- Prerequisite: an account-level group, here `quest_analysts` (groups can't be created
-- in SQL). Analysts get exactly: see the catalog, see the gold schema, read its tables.
-- They get NOTHING on raw (no READ VOLUME), bronze, silver or validation, and no
-- MODIFY / CREATE anywhere. Gold Q2 already carries the decoded series labels, so
-- analysts don't need the silver dimension.

GRANT USE CATALOG ON CATALOG rearc_quest    TO `quest_analysts`;
GRANT USE SCHEMA  ON SCHEMA  rearc_quest.gold TO `quest_analysts`;
GRANT SELECT      ON SCHEMA  rearc_quest.gold TO `quest_analysts`;  -- covers current and future gold tables

-- For Genie / AI/BI dashboards, analysts also need CAN USE on a SQL warehouse
-- (a workspace permission, not a UC grant) and CAN VIEW / CAN RUN on the space.

-- Verify
SHOW GRANTS `quest_analysts` ON CATALOG rearc_quest;
SHOW GRANTS `quest_analysts` ON SCHEMA rearc_quest.gold;
SHOW GRANTS `quest_analysts` ON SCHEMA rearc_quest.silver;  -- expect: no rows
