-- ============================================================================
-- BRONZE ATUALIZADA: Taxi Zone Lookup + 4 Eras de Yellow Taxi + sp_sync_bronze
-- Projeto: beca (ID: beca-15) 
-- Dataset: rebeca_bronze 
-- Bucket: gs://lab_eng_dados
-- ============================================================================

-- 1. Tabela externa de lookup de zonas no bucket lab_eng_dados
CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.taxi_zone_lookup`
OPTIONS (
  format = 'CSV',
  uris = ['gs://lab_eng_dados/raw/taxi_zone_lookup/taxi_zone_lookup.csv'],
  skip_leading_rows = 1,
  allow_quoted_newlines = TRUE
);

-- 2. Procedure consolidada para sincronizar as 4 eras a partir de gs://lab_eng_dados
CREATE OR REPLACE PROCEDURE `beca-15.rebeca_bronze.sp_sync_bronze`()
BEGIN
  DECLARE v_uris_2009_legacy STRING;
  DECLARE v_uris_2015_improvement STRING;
  DECLARE v_uris_2016_taxi_zones STRING;
  DECLARE v_uris_2025_cbd_congestion STRING;

  -- ERA 1 (2009_legacy): 2009 a 2014
  SET v_uris_2009_legacy = (
    SELECT STRING_AGG(
      FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=%d/*/*.parquet'", y),
      ', '
    )
    FROM UNNEST(GENERATE_ARRAY(2009, 2014)) AS y
  );

  -- ERA 2 (2015_improvement): Jan/2015 a Jun/2016
  SET v_uris_2015_improvement = (
    SELECT STRING_AGG(uri, ', ')
    FROM (
      SELECT "'gs://lab_eng_dados/raw/yellow_taxi/ano=2015/*/*.parquet'" AS uri
      UNION ALL
      SELECT FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=2016/mes=%02d/*.parquet'", m)
      FROM UNNEST(GENERATE_ARRAY(1, 6)) AS m
    )
  );

  -- ERA 3 (2016_taxi_zones): Jul/2016 a Dez/2024
  SET v_uris_2016_taxi_zones = (
    SELECT STRING_AGG(uri, ', ')
    FROM (
      SELECT FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=2016/mes=%02d/*.parquet'", m) AS uri
      FROM UNNEST(GENERATE_ARRAY(7, 12)) AS m
      UNION ALL
      SELECT FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=%d/*/*.parquet'", y)
      FROM UNNEST(GENERATE_ARRAY(2017, 2024)) AS y
    )
  );

  -- ERA 4 (2025_cbd_congestion): Jan/2025 em diante
  SET v_uris_2025_cbd_congestion = (
    SELECT STRING_AGG(
      FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=%d/*/*.parquet'", y),
      ', '
    )
    FROM UNNEST(GENERATE_ARRAY(2025, EXTRACT(YEAR FROM CURRENT_DATE()) + 2)) AS y
  );

  -- Cria/atualiza Era 1: 2009_legacy
  IF v_uris_2009_legacy IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2009_legacy`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2009_legacy);
  END IF;

  -- Cria/atualiza Era 2: 2015_improvement
  IF v_uris_2015_improvement IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2015_improvement`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2015_improvement);
  END IF;

  -- Cria/atualiza Era 3: 2016_taxi_zones
  IF v_uris_2016_taxi_zones IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2016_taxi_zones`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2016_taxi_zones);
  END IF;

  -- Cria/atualiza Era 4: 2025_cbd_congestion
  IF v_uris_2025_cbd_congestion IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2025_cbd_congestion`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2025_cbd_congestion);
  END IF;
END;

-- CALL `beca-15.rebeca_bronze.sp_sync_bronze`();-- ============================================================================
-- BRONZE ATUALIZADA: Taxi Zone Lookup + 4 Eras de Yellow Taxi + sp_sync_bronze
-- Projeto: beca (ID: beca-15) 
-- Dataset: rebeca_bronze 
-- Bucket: gs://lab_eng_dados
-- ============================================================================

-- 1. Tabela externa de lookup de zonas no bucket lab_eng_dados
CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.taxi_zone_lookup`
OPTIONS (
  format = 'CSV',
  uris = ['gs://lab_eng_dados/raw/taxi_zone_lookup/taxi_zone_lookup.csv'],
  skip_leading_rows = 1,
  allow_quoted_newlines = TRUE
);

-- 2. Procedure consolidada para sincronizar as 4 eras a partir de gs://lab_eng_dados
CREATE OR REPLACE PROCEDURE `beca-15.rebeca_bronze.sp_sync_bronze`()
BEGIN
  DECLARE v_uris_2009_legacy STRING;
  DECLARE v_uris_2015_improvement STRING;
  DECLARE v_uris_2016_taxi_zones STRING;
  DECLARE v_uris_2025_cbd_congestion STRING;

  -- ERA 1 (2009_legacy): 2009 a 2014
  SET v_uris_2009_legacy = (
    SELECT STRING_AGG(
      FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=%d/*/*.parquet'", y),
      ', '
    )
    FROM UNNEST(GENERATE_ARRAY(2009, 2014)) AS y
  );

  -- ERA 2 (2015_improvement): Jan/2015 a Jun/2016
  SET v_uris_2015_improvement = (
    SELECT STRING_AGG(uri, ', ')
    FROM (
      SELECT "'gs://lab_eng_dados/raw/yellow_taxi/ano=2015/*/*.parquet'" AS uri
      UNION ALL
      SELECT FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=2016/mes=%02d/*.parquet'", m)
      FROM UNNEST(GENERATE_ARRAY(1, 6)) AS m
    )
  );

  -- ERA 3 (2016_taxi_zones): Jul/2016 a Dez/2024
  SET v_uris_2016_taxi_zones = (
    SELECT STRING_AGG(uri, ', ')
    FROM (
      SELECT FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=2016/mes=%02d/*.parquet'", m) AS uri
      FROM UNNEST(GENERATE_ARRAY(7, 12)) AS m
      UNION ALL
      SELECT FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=%d/*/*.parquet'", y)
      FROM UNNEST(GENERATE_ARRAY(2017, 2024)) AS y
    )
  );

  -- ERA 4 (2025_cbd_congestion): Jan/2025 em diante
  SET v_uris_2025_cbd_congestion = (
    SELECT STRING_AGG(
      FORMAT("'gs://lab_eng_dados/raw/yellow_taxi/ano=%d/*/*.parquet'", y),
      ', '
    )
    FROM UNNEST(GENERATE_ARRAY(2025, EXTRACT(YEAR FROM CURRENT_DATE()) + 2)) AS y
  );

  -- Cria/atualiza Era 1: 2009_legacy
  IF v_uris_2009_legacy IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2009_legacy`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2009_legacy);
  END IF;

  -- Cria/atualiza Era 2: 2015_improvement
  IF v_uris_2015_improvement IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2015_improvement`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2015_improvement);
  END IF;

  -- Cria/atualiza Era 3: 2016_taxi_zones
  IF v_uris_2016_taxi_zones IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2016_taxi_zones`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2016_taxi_zones);
  END IF;

  -- Cria/atualiza Era 4: 2025_cbd_congestion
  IF v_uris_2025_cbd_congestion IS NOT NULL THEN
    EXECUTE IMMEDIATE FORMAT("""
      CREATE OR REPLACE EXTERNAL TABLE `beca-15.rebeca_bronze.yellow_trips_2025_cbd_congestion`
      WITH PARTITION COLUMNS (ano INT64, mes INT64)
      OPTIONS (
        format = 'PARQUET',
        uris = [%s],
        hive_partition_uri_prefix = 'gs://lab_eng_dados/raw/yellow_taxi',
        require_hive_partition_filter = FALSE
      )
    """, v_uris_2025_cbd_congestion);
  END IF;
END;

-- CALL `beca-15.rebeca_bronze.sp_sync_bronze`();