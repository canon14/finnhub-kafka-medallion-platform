-- Parquet format for files exported from Postgres landing.
CREATE FILE FORMAT IF NOT EXISTS FINNHUB_DW.BRONZE.FINNHUB_PARQUET
  TYPE = PARQUET
  USE_LOGICAL_TYPE = TRUE
  BINARY_AS_TEXT = FALSE
  COMPRESSION = SNAPPY
  COMMENT = 'Parquet files exported from raw_finnhub_trades';
