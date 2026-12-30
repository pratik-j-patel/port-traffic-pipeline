-- One-time Snowflake setup, run in a Snowsight SQL worksheet as ACCOUNTADMIN.
-- Running it again is safe: nothing that already exists is replaced.

USE ROLE ACCOUNTADMIN;

-- 1. Spending limit, before anything can spend. The smallest warehouse uses 1 credit per hour
--    of running time, so 5 credits is about 5 hours a month.
CREATE RESOURCE MONITOR IF NOT EXISTS PROJECT2_MONTHLY WITH
    CREDIT_QUOTA = 5
    FREQUENCY = MONTHLY
    START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 75 PERCENT DO NOTIFY
        ON 90 PERCENT DO SUSPEND              -- let running queries finish, then stop
        ON 100 PERCENT DO SUSPEND_IMMEDIATE;  -- stop now

-- 2. The warehouse that runs every query. It suspends itself after a minute without work.
CREATE WAREHOUSE IF NOT EXISTS PORT_TRAFFIC_WH
    WAREHOUSE_SIZE = XSMALL
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;
ALTER WAREHOUSE PORT_TRAFFIC_WH SET RESOURCE_MONITOR = PROJECT2_MONTHLY;

-- 3. A role that can only touch this project, and a user for the scripts.
--    TYPE = SERVICE means the user has no password. It signs in with a key file (see README).
CREATE DATABASE IF NOT EXISTS PORT_TRAFFIC;
CREATE ROLE IF NOT EXISTS PORT_TRAFFIC_ROLE;
GRANT ROLE PORT_TRAFFIC_ROLE TO ROLE SYSADMIN;  -- so administrators can see the project's tables
GRANT USAGE ON WAREHOUSE PORT_TRAFFIC_WH TO ROLE PORT_TRAFFIC_ROLE;
GRANT USAGE, CREATE SCHEMA ON DATABASE PORT_TRAFFIC TO ROLE PORT_TRAFFIC_ROLE;

CREATE USER IF NOT EXISTS PORT_TRAFFIC_USER
    TYPE = SERVICE
    DEFAULT_ROLE = PORT_TRAFFIC_ROLE
    DEFAULT_WAREHOUSE = PORT_TRAFFIC_WH;
GRANT ROLE PORT_TRAFFIC_ROLE TO USER PORT_TRAFFIC_USER;

-- 4. The tables, owned by the project role. All times are UTC.
USE ROLE PORT_TRAFFIC_ROLE;
CREATE SCHEMA IF NOT EXISTS PORT_TRAFFIC.RAW;
USE SCHEMA PORT_TRAFFIC.RAW;

-- Files are uploaded here first, then copied into the tables and removed.
CREATE STAGE IF NOT EXISTS LANDING;

-- USE_LOGICAL_TYPE makes Snowflake read Spark's timestamps as timestamps.
CREATE FILE FORMAT IF NOT EXISTS SPARK_PARQUET
    TYPE = PARQUET
    USE_LOGICAL_TYPE = TRUE
    USE_VECTORIZED_SCANNER = FALSE;

-- One row per clean ship position, from clean_positions.py.
CREATE TABLE IF NOT EXISTS POSITIONS (
    mmsi              INTEGER,        -- ship ID
    event_time        TIMESTAMP_NTZ,
    lat               FLOAT,
    lon               FLOAT,
    sog               FLOAT,          -- speed in knots
    cog               FLOAT,          -- direction of travel in degrees
    heading           FLOAT,          -- direction the bow points in degrees
    vessel_name       VARCHAR,
    imo               VARCHAR,        -- hull number, stays the same when the ship is renamed
    call_sign         VARCHAR,
    vessel_type       INTEGER,        -- 70-79 cargo, 80-89 tanker
    status            INTEGER,        -- typed in by the crew, often out of date
    length            FLOAT,          -- meters
    width             FLOAT,
    draft             FLOAT,
    cargo             INTEGER,
    transceiver_class VARCHAR,
    source_file       VARCHAR,        -- the Spark file this row came from
    loaded_at         TIMESTAMP_LTZ
);

-- One row each time a ship starts moving, waiting, being docked and so on, from track_ships.py.
CREATE TABLE IF NOT EXISTS STATE_CHANGES (
    mmsi           INTEGER,
    state          VARCHAR,
    previous_state VARCHAR,
    event_time     TIMESTAMP_NTZ,     -- when the state began
    confirmed_at   TIMESTAMP_NTZ,     -- when it had lasted 30 minutes
    lat            FLOAT,
    lon            FLOAT,
    source_file    VARCHAR,
    loaded_at      TIMESTAMP_LTZ
);

-- Positions a ship could not have reached, also from track_ships.py. They are in POSITIONS too.
CREATE TABLE IF NOT EXISTS BAD_POSITIONS (
    mmsi        INTEGER,
    event_time  TIMESTAMP_NTZ,
    lat         FLOAT,
    lon         FLOAT,
    source_file VARCHAR,
    loaded_at   TIMESTAMP_LTZ
);

SHOW TABLES IN SCHEMA PORT_TRAFFIC.RAW;  -- the three tables above (load_snowflake.py adds ZONES and RUN_LOG)
