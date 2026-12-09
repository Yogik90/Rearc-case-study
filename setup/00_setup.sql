-- One-time setup. Run in a SQL editor or notebook as a user who can create catalogs.
-- Free Edition: if CREATE CATALOG is not permitted, use the existing `workspace`
-- catalog instead and deploy with --var="catalog=workspace".

CREATE CATALOG IF NOT EXISTS rearc_quest
  COMMENT 'Rearc Data Quest: BLS productivity + US population';

CREATE SCHEMA IF NOT EXISTS rearc_quest.raw        COMMENT 'Landing Volume and ingestion manifest';
CREATE SCHEMA IF NOT EXISTS rearc_quest.bronze     COMMENT 'Raw, append-only, every landed version';
CREATE SCHEMA IF NOT EXISTS rearc_quest.silver     COMMENT 'Typed, validated, current-state tables';
CREATE SCHEMA IF NOT EXISTS rearc_quest.gold       COMMENT 'Answers to the three business questions - analyst-facing';
CREATE SCHEMA IF NOT EXISTS rearc_quest.validation COMMENT 'SQL/PySpark alternates and parity checks';

CREATE VOLUME IF NOT EXISTS rearc_quest.raw.landing
  COMMENT 'Raw files exactly as received from BLS and DataUSA, one folder per landed version';
