-- ============================================================================
-- SILVER ATUALIZADA: Percorre APENAS os meses realmente existentes na Bronze
-- Projeto: beca-15 
-- Dataset origem: rebeca_bronze  
-- Dataset destino: rebeca_silver
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS `beca-15.rebeca_silver`;

-- 1. Tabela destino única da Silver
CREATE TABLE IF NOT EXISTS `beca-15.rebeca_silver.yellow_trips_refined` (
  trip_id STRING,
  pickup_date DATE,
  source_year_month STRING,
  schema_era STRING,
  vendor_raw STRING,
  pickup_datetime TIMESTAMP,
  dropoff_datetime TIMESTAMP,
  trip_duration_sec INT64,
  passenger_count INT64,
  trip_distance_miles NUMERIC,
  rate_code_raw INT64,
  store_and_fwd_flag BOOL,
  pickup_location_id INT64,
  dropoff_location_id INT64,
  pickup_longitude FLOAT64,
  pickup_latitude FLOAT64,
  dropoff_longitude FLOAT64,
  dropoff_latitude FLOAT64,
  payment_type_raw STRING,
  fare_amount NUMERIC,
  extra_amount NUMERIC,
  mta_tax NUMERIC,
  tip_amount NUMERIC,
  tolls_amount NUMERIC,
  improvement_surcharge NUMERIC,
  congestion_surcharge NUMERIC,
  airport_fee NUMERIC,
  cbd_congestion_fee NUMERIC,
  total_amount NUMERIC,
  dq_invalid_duration BOOL,
  dq_zero_distance BOOL,
  dq_negative_fare BOOL,
  dq_unknown_zone BOOL
)
PARTITION BY pickup_date
CLUSTER BY pickup_location_id, dropoff_location_id, payment_type_raw;

-- 2. Dicionário de mapeamento estrutural (nomes na Bronze -> colunas na Silver)
CREATE OR REPLACE TABLE `beca-15.rebeca_silver.silver_column_map` (
  silver_col STRING,
  candidate_names ARRAY<STRING>,
  target_bq_type STRING,
  default_expr STRING
) AS
SELECT 'vendor_raw', ['vendorid', 'vendor_id', 'vendor_name'], 'STRING', 'CAST(NULL AS STRING)' UNION ALL
SELECT 'pickup_datetime', ['tpep_pickup_datetime', 'pickup_datetime', 'trip_pickup_datetime'], 'TIMESTAMP', 'CAST(NULL AS TIMESTAMP)' UNION ALL
SELECT 'dropoff_datetime', ['tpep_dropoff_datetime', 'dropoff_datetime', 'trip_dropoff_datetime'], 'TIMESTAMP', 'CAST(NULL AS TIMESTAMP)' UNION ALL
SELECT 'passenger_count', ['passenger_count', 'passenger count'], 'INT64', 'CAST(NULL AS INT64)' UNION ALL
SELECT 'trip_distance_miles', ['trip_distance', 'trip_distance_miles', 'trip distance'], 'NUMERIC', 'CAST(NULL AS NUMERIC)' UNION ALL
SELECT 'rate_code_raw', ['ratecodeid', 'rate_code_id', 'rate_code', 'rate code'], 'INT64', 'CAST(NULL AS INT64)' UNION ALL
SELECT 'store_and_fwd_flag', ['store_and_fwd_flag', 'store and_forward_flag', 'store_and_forward_flag'], 'BOOL', 'CAST(NULL AS BOOL)' UNION ALL
SELECT 'pickup_location_id', ['pulocationid', 'pickup_location_id'], 'INT64', '264' UNION ALL
SELECT 'dropoff_location_id', ['dolocationid', 'dropoff_location_id'], 'INT64', '264' UNION ALL
SELECT 'pickup_longitude', ['pickup_longitude', 'start_lon'], 'FLOAT64', 'CAST(NULL AS FLOAT64)' UNION ALL
SELECT 'pickup_latitude', ['pickup_latitude', 'start_lat'], 'FLOAT64', 'CAST(NULL AS FLOAT64)' UNION ALL
SELECT 'dropoff_longitude', ['dropoff_longitude', 'end_lon'], 'FLOAT64', 'CAST(NULL AS FLOAT64)' UNION ALL
SELECT 'dropoff_latitude', ['dropoff_latitude', 'end_lat'], 'FLOAT64', 'CAST(NULL AS FLOAT64)' UNION ALL
SELECT 'payment_type_raw', ['payment_type', 'payment type', 'payment_method'], 'STRING', 'CAST(NULL AS STRING)' UNION ALL
SELECT 'fare_amount', ['fare_amount', 'fare amount', 'fare_amt', 'fare amt'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'extra_amount', ['extra_amount', 'extra', 'extra amt'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'mta_tax', ['mta_tax', 'mta tax', 'mta_amt'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'tip_amount', ['tip_amount', 'tip amt', 'tip_amt'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'tolls_amount', ['tolls_amount', 'tolls amt', 'tolls_amt'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'improvement_surcharge', ['improvement_surcharge', 'improvement surcharge'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'congestion_surcharge', ['congestion_surcharge', 'congestion surcharge'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'airport_fee', ['airport_fee', 'airport fee'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'cbd_congestion_fee', ['cbd_congestion_fee', 'cbd congestion fee'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)' UNION ALL
SELECT 'total_amount', ['total_amount', 'total amount', 'total_amt', 'total amt'], 'NUMERIC', 'CAST(0.00 AS NUMERIC)';

-- 3. Procedure da Silver: percorre SOMENTE os (ano, mes) que existem na Bronze
CREATE OR REPLACE PROCEDURE `beca-15.rebeca_silver.sp_build_silver_range`(
  p_start_date DATE,
  p_end_date DATE
)
BEGIN
  DECLARE v_ano INT64;
  DECLARE v_mes INT64;
  DECLARE v_bronze_table STRING;
  DECLARE v_schema_era STRING;
  DECLARE v_source_ym STRING;
  DECLARE v_union_sql STRING;
  DECLARE v_dynamic_sql STRING;

  -- Lista apenas as tabelas de eras que realmente existem em rebeca_bronze
  SET v_union_sql = (
    SELECT STRING_AGG(
      FORMAT(
        "SELECT DISTINCT ano, mes, '%s' AS bronze_table FROM `beca-15.rebeca_bronze.%s` WHERE ano IS NOT NULL AND mes BETWEEN 1 AND 12",
        table_name,
        table_name
      ),
      " UNION ALL "
    )
    FROM `beca-15.rebeca_bronze.INFORMATION_SCHEMA.TABLES`
    WHERE table_name IN (
      'yellow_trips_2009_legacy',
      'yellow_trips_2015_improvement',
      'yellow_trips_2016_taxi_zones',
      'yellow_trips_2025_cbd_congestion'
    )
  );

  -- Guarda apenas os meses reais encontrados na Bronze (filtrando por data só se informada)
  CREATE TEMP TABLE temp_bronze_months (
    ano INT64,
    mes INT64,
    bronze_table STRING
  );

  IF v_union_sql IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      INSERT INTO temp_bronze_months (ano, mes, bronze_table)
      SELECT DISTINCT ano, mes, bronze_table
      FROM (%s)
      WHERE (%s IS NULL OR DATE(ano, mes, 1) >= DATE_TRUNC(%s, MONTH))
        AND (%s IS NULL OR DATE(ano, mes, 1) <= DATE_TRUNC(%s, MONTH))
    """,
      v_union_sql,
      IF(p_start_date IS NULL, 'NULL', FORMAT("DATE '%t'", p_start_date)),
      IF(p_start_date IS NULL, 'NULL', FORMAT("DATE '%t'", p_start_date)),
      IF(p_end_date IS NULL, 'NULL', FORMAT("DATE '%t'", p_end_date)),
      IF(p_end_date IS NULL, 'NULL', FORMAT("DATE '%t'", p_end_date))
    );
  END IF;

  -- Percorre SOMENTE os meses que existem na Bronze
  FOR item IN (
    SELECT ano, mes, bronze_table
    FROM temp_bronze_months
    ORDER BY ano ASC, mes ASC
  ) DO
    SET v_ano = item.ano;
    SET v_mes = item.mes;
    SET v_bronze_table = item.bronze_table;
    SET v_source_ym = FORMAT('%04d-%02d', v_ano, v_mes);

    SET v_schema_era = CASE v_bronze_table
      WHEN 'yellow_trips_2009_legacy' THEN '2009_legacy'
      WHEN 'yellow_trips_2015_improvement' THEN '2015_improvement'
      WHEN 'yellow_trips_2016_taxi_zones' THEN '2016_taxi_zones'
      ELSE '2025_cbd_congestion'
    END;

    -- Idempotência: limpa o mês antes de regravar para evitar duplicatas
    DELETE FROM `beca-15.rebeca_silver.yellow_trips_refined`
    WHERE source_year_month = v_source_ym;

    -- Monta o SELECT dinamicamente garantindo tipagem NUMERIC estrita
    SET v_dynamic_sql = (
      WITH bronze_cols AS (
        SELECT DISTINCT LOWER(TRIM(column_name)) AS col_name
        FROM `beca-15.rebeca_bronze.INFORMATION_SCHEMA.COLUMNS`
        WHERE table_name = v_bronze_table
      ),
      matched_cols AS (
        SELECT
          m.silver_col,
          bc.col_name AS found_col
        FROM `beca-15.rebeca_silver.silver_column_map` AS m
        INNER JOIN UNNEST(m.candidate_names) AS cand WITH OFFSET pos
          ON TRUE
        INNER JOIN bronze_cols AS bc
          ON cand = bc.col_name
        QUALIFY ROW_NUMBER() OVER (PARTITION BY m.silver_col ORDER BY pos ASC) = 1
      ),
      all_silver_cols AS (
        SELECT
          m.silver_col,
          m.target_bq_type,
          m.default_expr,
          mc.found_col
        FROM `beca-15.rebeca_silver.silver_column_map` AS m
        LEFT JOIN matched_cols AS mc
          USING (silver_col)
      ),
      exprs AS (
        SELECT
          silver_col,
          CASE
            WHEN found_col IS NULL THEN default_expr
            WHEN silver_col = 'store_and_fwd_flag' THEN FORMAT(
              "CASE UPPER(TRIM(CAST(`%s` AS STRING))) WHEN 'Y' THEN TRUE WHEN 'TRUE' THEN TRUE WHEN '1' THEN TRUE WHEN 'N' THEN FALSE WHEN 'FALSE' THEN FALSE WHEN '0' THEN FALSE ELSE NULL END",
              found_col
            )
            WHEN target_bq_type = 'INT64' THEN FORMAT(
              "SAFE_CAST(SAFE_CAST(CAST(`%s` AS STRING) AS FLOAT64) AS INT64)",
              found_col
            )
            WHEN target_bq_type = 'FLOAT64' THEN FORMAT(
              "SAFE_CAST(CAST(`%s` AS STRING) AS FLOAT64)",
              found_col
            )
            WHEN target_bq_type = 'NUMERIC' THEN FORMAT(
              "COALESCE(ROUND(SAFE_CAST(CAST(`%s` AS STRING) AS NUMERIC), 2), CAST(%s AS NUMERIC))",
              found_col, default_expr
            )
            WHEN target_bq_type = 'TIMESTAMP' THEN FORMAT(
              "COALESCE(SAFE_CAST(`%s` AS TIMESTAMP), TIMESTAMP(SAFE_CAST(CAST(`%s` AS STRING) AS DATETIME), 'America/New_York'))",
              found_col, found_col
            )
            ELSE FORMAT("NULLIF(UPPER(TRIM(CAST(`%s` AS STRING))), '')", found_col)
          END AS sql_expr
        FROM all_silver_cols
      ),
      pivoted AS (
        SELECT
          MAX(IF(silver_col = 'vendor_raw', sql_expr, NULL)) AS e_vendor,
          MAX(IF(silver_col = 'pickup_datetime', sql_expr, NULL)) AS e_pickup_dt,
          MAX(IF(silver_col = 'dropoff_datetime', sql_expr, NULL)) AS e_dropoff_dt,
          MAX(IF(silver_col = 'passenger_count', sql_expr, NULL)) AS e_passengers,
          MAX(IF(silver_col = 'trip_distance_miles', sql_expr, NULL)) AS e_distance,
          MAX(IF(silver_col = 'rate_code_raw', sql_expr, NULL)) AS e_rate_code,
          MAX(IF(silver_col = 'store_and_fwd_flag', sql_expr, NULL)) AS e_store_fwd,
          MAX(IF(silver_col = 'pickup_location_id', sql_expr, NULL)) AS e_pu_loc,
          MAX(IF(silver_col = 'dropoff_location_id', sql_expr, NULL)) AS e_do_loc,
          MAX(IF(silver_col = 'pickup_longitude', sql_expr, NULL)) AS e_pu_lon,
          MAX(IF(silver_col = 'pickup_latitude', sql_expr, NULL)) AS e_pu_lat,
          MAX(IF(silver_col = 'dropoff_longitude', sql_expr, NULL)) AS e_do_lon,
          MAX(IF(silver_col = 'dropoff_latitude', sql_expr, NULL)) AS e_do_lat,
          MAX(IF(silver_col = 'payment_type_raw', sql_expr, NULL)) AS e_payment,
          MAX(IF(silver_col = 'fare_amount', sql_expr, NULL)) AS e_fare,
          MAX(IF(silver_col = 'extra_amount', sql_expr, NULL)) AS e_extra,
          MAX(IF(silver_col = 'mta_tax', sql_expr, NULL)) AS e_mta_tax,
          MAX(IF(silver_col = 'tip_amount', sql_expr, NULL)) AS e_tip,
          MAX(IF(silver_col = 'tolls_amount', sql_expr, NULL)) AS e_tolls,
          MAX(IF(silver_col = 'improvement_surcharge', sql_expr, NULL)) AS e_imp_surch,
          MAX(IF(silver_col = 'congestion_surcharge', sql_expr, NULL)) AS e_cong_surch,
          MAX(IF(silver_col = 'airport_fee', sql_expr, NULL)) AS e_airport_fee,
          MAX(IF(silver_col = 'cbd_congestion_fee', sql_expr, NULL)) AS e_cbd_fee,
          MAX(IF(silver_col = 'total_amount', sql_expr, NULL)) AS e_total
        FROM exprs
      )
      SELECT FORMAT("""
        INSERT INTO `beca-15.rebeca_silver.yellow_trips_refined`
        WITH base AS (
          SELECT
            %s AS vendor_raw,
            %s AS pickup_datetime,
            %s AS dropoff_datetime,
            %s AS passenger_count,
            %s AS trip_distance_miles,
            %s AS rate_code_raw,
            %s AS store_and_fwd_flag,
            COALESCE(%s, 264) AS pickup_location_id,
            COALESCE(%s, 264) AS dropoff_location_id,
            CASE WHEN %s BETWEEN -180 AND 180 AND %s != 0 THEN %s ELSE NULL END AS pickup_longitude,
            CASE WHEN %s BETWEEN -90 AND 90 AND %s != 0 THEN %s ELSE NULL END AS pickup_latitude,
            CASE WHEN %s BETWEEN -180 AND 180 AND %s != 0 THEN %s ELSE NULL END AS dropoff_longitude,
            CASE WHEN %s BETWEEN -90 AND 90 AND %s != 0 THEN %s ELSE NULL END AS dropoff_latitude,
            %s AS payment_type_raw,
            CAST(%s AS NUMERIC) AS fare_amount,
            CAST(%s AS NUMERIC) AS extra_amount,
            CAST(%s AS NUMERIC) AS mta_tax,
            CAST(%s AS NUMERIC) AS tip_amount,
            CAST(%s AS NUMERIC) AS tolls_amount,
            CAST(%s AS NUMERIC) AS improvement_surcharge,
            CAST(%s AS NUMERIC) AS congestion_surcharge,
            CAST(%s AS NUMERIC) AS airport_fee,
            CAST(%s AS NUMERIC) AS cbd_congestion_fee,
            CAST(%s AS NUMERIC) AS total_amount
          FROM `beca-15.rebeca_bronze.%s`
          WHERE ano = %d AND mes = %d
        )
        SELECT
          TO_HEX(SHA256(CONCAT(
            COALESCE(vendor_raw, ''), '|',
            COALESCE(CAST(pickup_datetime AS STRING), ''), '|',
            COALESCE(CAST(dropoff_datetime AS STRING), ''), '|',
            COALESCE(CAST(pickup_location_id AS STRING), ''), '|',
            COALESCE(CAST(dropoff_location_id AS STRING), ''), '|',
            COALESCE(CAST(total_amount AS STRING), ''), '|',
            '%s'
          ))) AS trip_id,
          DATE(pickup_datetime, 'America/New_York') AS pickup_date,
          '%s' AS source_year_month,
          '%s' AS schema_era,
          vendor_raw,
          pickup_datetime,
          dropoff_datetime,
          TIMESTAMP_DIFF(dropoff_datetime, pickup_datetime, SECOND) AS trip_duration_sec,
          passenger_count,
          trip_distance_miles,
          rate_code_raw,
          store_and_fwd_flag,
          pickup_location_id,
          dropoff_location_id,
          pickup_longitude,
          pickup_latitude,
          dropoff_longitude,
          dropoff_latitude,
          payment_type_raw,
          fare_amount,
          extra_amount,
          mta_tax,
          tip_amount,
          tolls_amount,
          improvement_surcharge,
          congestion_surcharge,
          airport_fee,
          cbd_congestion_fee,
          total_amount,
          (
            pickup_datetime IS NULL
            OR dropoff_datetime IS NULL
            OR dropoff_datetime < pickup_datetime
            OR TIMESTAMP_DIFF(dropoff_datetime, pickup_datetime, SECOND) > 86400
          ) AS dq_invalid_duration,
          (COALESCE(trip_distance_miles, 0) <= 0 AND COALESCE(fare_amount, 0) > 0) AS dq_zero_distance,
          (COALESCE(fare_amount, 0) < 0 OR COALESCE(total_amount, 0) < 0) AS dq_negative_fare,
          (pickup_location_id IN (264, 265) OR dropoff_location_id IN (264, 265)) AS dq_unknown_zone
        FROM base
        WHERE pickup_datetime IS NOT NULL
          AND EXTRACT(YEAR FROM DATE(pickup_datetime, 'America/New_York')) BETWEEN %d - 1 AND %d + 1
        QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY pickup_datetime) = 1
      """,
        p.e_vendor, p.e_pickup_dt, p.e_dropoff_dt, p.e_passengers, p.e_distance,
        p.e_rate_code, p.e_store_fwd, p.e_pu_loc, p.e_do_loc,
        p.e_pu_lon, p.e_pu_lon, p.e_pu_lon,
        p.e_pu_lat, p.e_pu_lat, p.e_pu_lat,
        p.e_do_lon, p.e_do_lon, p.e_do_lon,
        p.e_do_lat, p.e_do_lat, p.e_do_lat,
        p.e_payment,
        p.e_fare, p.e_extra, p.e_mta_tax, p.e_tip, p.e_tolls,
        p.e_imp_surch, p.e_cong_surch, p.e_airport_fee, p.e_cbd_fee, p.e_total,
        v_bronze_table, v_ano, v_mes,
        v_source_ym, v_source_ym, v_schema_era,
        v_ano, v_ano
      )
      FROM pivoted AS p
    );

    IF v_dynamic_sql IS NOT NULL THEN
      EXECUTE IMMEDIATE v_dynamic_sql;
    END IF;
  END FOR;
END;

-- 4. Atalho sem parâmetros para processar todos os meses existentes na Bronze
CREATE OR REPLACE PROCEDURE `beca-15.rebeca_silver.sp_build_silver_all`()
BEGIN
  CALL `beca-15.rebeca_silver.sp_build_silver_range`(NULL, NULL);
END;

-- CALL `beca-15.rebeca_silver.sp_build_silver_all`();