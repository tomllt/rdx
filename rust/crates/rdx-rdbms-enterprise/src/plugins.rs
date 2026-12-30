//! All 10 Addax enterprise RDBMS reader/writer plugins with standard Job/Task lifecycles:
//! - `SqlServerReaderJob` / `SqlServerReaderTask`, `SqlServerWriterJob` / `SqlServerWriterTask`
//! - `SybaseReaderJob` / `SybaseReaderTask`, `SybaseWriterJob` / `SybaseWriterTask`
//! - `OracleReaderJob` / `OracleReaderTask`, `OracleWriterJob` / `OracleWriterTask`
//! - `HanaReaderJob` / `HanaReaderTask`, `HanaWriterJob` / `HanaWriterTask`
//! - `AccessReaderJob` / `AccessReaderTask`, `AccessWriterJob` / `AccessWriterTask`

use rdx_config::Configuration;
use rdx_core_types::AddaxException;
use rdx_element::DefaultRecord;
use rdx_storage::{RecordEmitter, RecordStream, StorageLogger};

use crate::access_mdb::{AccessDatabase, parse_access_jdbc_url};
use crate::hana::{HanaClient, parse_hana_jdbc_url};
use crate::sql_common::{
    RdbmsConfig, SqlDialect, WriteMode, build_upsert_sql, split_rdbms_configs,
};
use crate::tds::{Tds50Client, Tds74Client, parse_sqlserver_jdbc_url, parse_sybase_jdbc_url};
use crate::tns::{TnsClient, parse_oracle_jdbc_url};

// ============================================================================
// 1. SQL Server (TDS 7.4)
// ============================================================================

/// Job controller for `sqlserverreader`.
#[derive(Debug, Clone)]
pub struct SqlServerReaderJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl SqlServerReaderJob {
    /// Creates a new [`SqlServerReaderJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and SQL Server JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, false)?;
        let _ = parse_sqlserver_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Prepares the reader job.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        logger.info("SqlServerReader$Job", "SqlServerReaderJob prepared");
        Ok(())
    }

    /// Splits the reader job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Finalizes the reader job.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info("SqlServerReader$Job", "SqlServerReaderJob post completed");
        Ok(())
    }
}

/// Task runner for `sqlserverreader`.
#[derive(Debug, Clone)]
pub struct SqlServerReaderTask {
    cfg: RdbmsConfig,
}

impl SqlServerReaderTask {
    /// Creates a validated [`SqlServerReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, false)?;
        let _ = parse_sqlserver_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Connects via TDS 7.4, executes SELECT queries, and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_sqlserver_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let mut client = Tds74Client::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        for sql in self.cfg.build_read_queries(SqlDialect::SqlServer) {
            logger.info("SqlServerReader$Task", &format!("Executing query: {sql}"));
            let rows = client.execute_batch(&sql)?;
            for row in rows {
                emitter.send(row)?;
            }
        }
        Ok(())
    }
}

/// Job controller for `sqlserverwriter`.
#[derive(Debug, Clone)]
pub struct SqlServerWriterJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl SqlServerWriterJob {
    /// Creates a new [`SqlServerWriterJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and SQL Server JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, true)?;
        let _ = parse_sqlserver_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Executes `preSql` statements if configured.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        if let Some(cfg) = &self.parsed
            && !cfg.pre_sql.is_empty()
        {
            let endpoint = parse_sqlserver_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = Tds74Client::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.pre_sql {
                logger.info("SqlServerWriter$Job", &format!("Executing preSql: {sql}"));
                let _ = client.execute_batch(sql)?;
            }
        }
        Ok(())
    }

    /// Splits the writer job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Executes `postSql` statements if configured.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(cfg) = &self.parsed
            && !cfg.post_sql.is_empty()
        {
            let endpoint = parse_sqlserver_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = Tds74Client::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.post_sql {
                logger.info("SqlServerWriter$Job", &format!("Executing postSql: {sql}"));
                let _ = client.execute_batch(sql)?;
            }
        }
        Ok(())
    }
}

/// Task runner for `sqlserverwriter`.
#[derive(Debug, Clone)]
pub struct SqlServerWriterTask {
    cfg: RdbmsConfig,
}

impl SqlServerWriterTask {
    /// Creates a validated [`SqlServerWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, true)?;
        let _ = parse_sqlserver_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Prepares the writer task.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Pulls records from `stream` and writes them via TDS 7.4 `SQL_BATCH`.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_sqlserver_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let table = self.cfg.primary_table()?;
        let mut client = Tds74Client::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        let mut count = 0usize;
        while let Some(rec) = stream.next_record()? {
            let sql = build_upsert_sql(
                SqlDialect::SqlServer,
                table,
                &self.cfg.columns,
                &rec,
                self.cfg.write_mode,
            )?;
            let _ = client.execute_batch(&sql)?;
            count += 1;
        }
        logger.info(
            "SqlServerWriter$Task",
            &format!("Wrote {count} records to {table}"),
        );
        Ok(())
    }

    /// Finalizes the writer task.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

// ============================================================================
// 2. Sybase ASE (TDS 5.0)
// ============================================================================

/// Job controller for `sybasereader`.
#[derive(Debug, Clone)]
pub struct SybaseReaderJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl SybaseReaderJob {
    /// Creates a new [`SybaseReaderJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and Sybase JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, false)?;
        let _ = parse_sybase_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Prepares the reader job.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        logger.info("SybaseReader$Job", "SybaseReaderJob prepared");
        Ok(())
    }

    /// Splits the reader job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Finalizes the reader job.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info("SybaseReader$Job", "SybaseReaderJob post completed");
        Ok(())
    }
}

/// Task runner for `sybasereader`.
#[derive(Debug, Clone)]
pub struct SybaseReaderTask {
    cfg: RdbmsConfig,
}

impl SybaseReaderTask {
    /// Creates a validated [`SybaseReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, false)?;
        let _ = parse_sybase_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Connects via TDS 5.0, executes LANGUAGE queries, and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_sybase_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let mut client = Tds50Client::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        for sql in self.cfg.build_read_queries(SqlDialect::Sybase) {
            logger.info("SybaseReader$Task", &format!("Executing query: {sql}"));
            let rows = client.execute_language(&sql)?;
            for row in rows {
                emitter.send(row)?;
            }
        }
        Ok(())
    }
}

/// Job controller for `sybasewriter`.
#[derive(Debug, Clone)]
pub struct SybaseWriterJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl SybaseWriterJob {
    /// Creates a new [`SybaseWriterJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and Sybase JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, true)?;
        let _ = parse_sybase_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Executes `preSql` statements if configured.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        if let Some(cfg) = &self.parsed
            && !cfg.pre_sql.is_empty()
        {
            let endpoint = parse_sybase_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = Tds50Client::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.pre_sql {
                logger.info("SybaseWriter$Job", &format!("Executing preSql: {sql}"));
                let _ = client.execute_language(sql)?;
            }
        }
        Ok(())
    }

    /// Splits the writer job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Executes `postSql` statements if configured.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(cfg) = &self.parsed
            && !cfg.post_sql.is_empty()
        {
            let endpoint = parse_sybase_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = Tds50Client::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.post_sql {
                logger.info("SybaseWriter$Job", &format!("Executing postSql: {sql}"));
                let _ = client.execute_language(sql)?;
            }
        }
        Ok(())
    }
}

/// Task runner for `sybasewriter`.
#[derive(Debug, Clone)]
pub struct SybaseWriterTask {
    cfg: RdbmsConfig,
}

impl SybaseWriterTask {
    /// Creates a validated [`SybaseWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, true)?;
        let _ = parse_sybase_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Prepares the writer task.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Pulls records from `stream` and writes them via TDS 5.0 `LANGUAGE`.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_sybase_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let table = self.cfg.primary_table()?;
        let mut client = Tds50Client::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        let mut count = 0usize;
        while let Some(rec) = stream.next_record()? {
            let sql = build_upsert_sql(
                SqlDialect::Sybase,
                table,
                &self.cfg.columns,
                &rec,
                self.cfg.write_mode,
            )?;
            let _ = client.execute_language(&sql)?;
            count += 1;
        }
        logger.info(
            "SybaseWriter$Task",
            &format!("Wrote {count} records to {table}"),
        );
        Ok(())
    }

    /// Finalizes the writer task.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

// ============================================================================
// 3. Oracle (TNS)
// ============================================================================

/// Job controller for `oraclereader`.
#[derive(Debug, Clone)]
pub struct OracleReaderJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl OracleReaderJob {
    /// Creates a new [`OracleReaderJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and Oracle JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, false)?;
        let _ = parse_oracle_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Prepares the reader job.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        logger.info("OracleReader$Job", "OracleReaderJob prepared");
        Ok(())
    }

    /// Splits the reader job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Finalizes the reader job.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info("OracleReader$Job", "OracleReaderJob post completed");
        Ok(())
    }
}

/// Task runner for `oraclereader`.
#[derive(Debug, Clone)]
pub struct OracleReaderTask {
    cfg: RdbmsConfig,
}

impl OracleReaderTask {
    /// Creates a validated [`OracleReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, false)?;
        let _ = parse_oracle_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Connects via Oracle TNS, executes SELECT queries, and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_oracle_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let mut client = TnsClient::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        for sql in self.cfg.build_read_queries(SqlDialect::Oracle) {
            logger.info("OracleReader$Task", &format!("Executing query: {sql}"));
            let rows = client.execute_sql(&sql)?;
            for row in rows {
                emitter.send(row)?;
            }
        }
        Ok(())
    }
}

/// Job controller for `oraclewriter`.
#[derive(Debug, Clone)]
pub struct OracleWriterJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl OracleWriterJob {
    /// Creates a new [`OracleWriterJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and Oracle JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, true)?;
        let _ = parse_oracle_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Executes `preSql` statements if configured.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        if let Some(cfg) = &self.parsed
            && !cfg.pre_sql.is_empty()
        {
            let endpoint = parse_oracle_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = TnsClient::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.pre_sql {
                logger.info("OracleWriter$Job", &format!("Executing preSql: {sql}"));
                let _ = client.execute_sql(sql)?;
            }
        }
        Ok(())
    }

    /// Splits the writer job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Executes `postSql` statements if configured.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(cfg) = &self.parsed
            && !cfg.post_sql.is_empty()
        {
            let endpoint = parse_oracle_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = TnsClient::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.post_sql {
                logger.info("OracleWriter$Job", &format!("Executing postSql: {sql}"));
                let _ = client.execute_sql(sql)?;
            }
        }
        Ok(())
    }
}

/// Task runner for `oraclewriter`.
#[derive(Debug, Clone)]
pub struct OracleWriterTask {
    cfg: RdbmsConfig,
}

impl OracleWriterTask {
    /// Creates a validated [`OracleWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, true)?;
        let _ = parse_oracle_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Prepares the writer task.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Pulls records from `stream` and writes them via Oracle TNS `DATA`.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_oracle_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let table = self.cfg.primary_table()?;
        let mut client = TnsClient::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        let mut count = 0usize;
        while let Some(rec) = stream.next_record()? {
            let sql = build_upsert_sql(
                SqlDialect::Oracle,
                table,
                &self.cfg.columns,
                &rec,
                self.cfg.write_mode,
            )?;
            let _ = client.execute_sql(&sql)?;
            count += 1;
        }
        logger.info(
            "OracleWriter$Task",
            &format!("Wrote {count} records to {table}"),
        );
        Ok(())
    }

    /// Finalizes the writer task.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

// ============================================================================
// 4. SAP HANA
// ============================================================================

/// Job controller for `hanareader`.
#[derive(Debug, Clone)]
pub struct HanaReaderJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl HanaReaderJob {
    /// Creates a new [`HanaReaderJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and SAP HANA JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, false)?;
        let _ = parse_hana_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Prepares the reader job.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        logger.info("HanaReader$Job", "HanaReaderJob prepared");
        Ok(())
    }

    /// Splits the reader job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Finalizes the reader job.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info("HanaReader$Job", "HanaReaderJob post completed");
        Ok(())
    }
}

/// Task runner for `hanareader`.
#[derive(Debug, Clone)]
pub struct HanaReaderTask {
    cfg: RdbmsConfig,
}

impl HanaReaderTask {
    /// Creates a validated [`HanaReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, false)?;
        let _ = parse_hana_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Connects via SAP HANA SQL Command Network Protocol, executes SELECT queries, and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_hana_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let mut client = HanaClient::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        for sql in self.cfg.build_read_queries(SqlDialect::Hana) {
            logger.info("HanaReader$Task", &format!("Executing query: {sql}"));
            let rows = client.execute_direct(&sql)?;
            for row in rows {
                emitter.send(row)?;
            }
        }
        Ok(())
    }
}

/// Job controller for `hanawriter`.
#[derive(Debug, Clone)]
pub struct HanaWriterJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl HanaWriterJob {
    /// Creates a new [`HanaWriterJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and SAP HANA JDBC URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, true)?;
        let _ = parse_hana_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Executes `preSql` statements if configured.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        if let Some(cfg) = &self.parsed
            && !cfg.pre_sql.is_empty()
        {
            let endpoint = parse_hana_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = HanaClient::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.pre_sql {
                logger.info("HanaWriter$Job", &format!("Executing preSql: {sql}"));
                let _ = client.execute_direct(sql)?;
            }
        }
        Ok(())
    }

    /// Splits the writer job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Executes `postSql` statements if configured.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(cfg) = &self.parsed
            && !cfg.post_sql.is_empty()
        {
            let endpoint = parse_hana_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut client = HanaClient::connect(
                &endpoint,
                cfg.username.as_deref().unwrap_or(""),
                cfg.password.as_deref().unwrap_or(""),
                cfg.connect_timeout_ms,
            )?;
            for sql in &cfg.post_sql {
                logger.info("HanaWriter$Job", &format!("Executing postSql: {sql}"));
                let _ = client.execute_direct(sql)?;
            }
        }
        Ok(())
    }
}

/// Task runner for `hanawriter`.
#[derive(Debug, Clone)]
pub struct HanaWriterTask {
    cfg: RdbmsConfig,
}

impl HanaWriterTask {
    /// Creates a validated [`HanaWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, true)?;
        let _ = parse_hana_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Prepares the writer task.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Pulls records from `stream` and writes them via SAP HANA `EXECUTE_DIRECT`.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = parse_hana_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let table = self.cfg.primary_table()?;
        let mut client = HanaClient::connect(
            &endpoint,
            self.cfg.username.as_deref().unwrap_or(""),
            self.cfg.password.as_deref().unwrap_or(""),
            self.cfg.connect_timeout_ms,
        )?;
        let mut count = 0usize;
        while let Some(rec) = stream.next_record()? {
            let sql = build_upsert_sql(
                SqlDialect::Hana,
                table,
                &self.cfg.columns,
                &rec,
                self.cfg.write_mode,
            )?;
            let _ = client.execute_direct(&sql)?;
            count += 1;
        }
        logger.info(
            "HanaWriter$Task",
            &format!("Wrote {count} records to {table}"),
        );
        Ok(())
    }

    /// Finalizes the writer task.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

// ============================================================================
// 5. MS Access Jet 4 (.mdb)
// ============================================================================

/// Job controller for `accessreader`.
#[derive(Debug, Clone)]
pub struct AccessReaderJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl AccessReaderJob {
    /// Creates a new [`AccessReaderJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and Access `.mdb` path/URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, false)?;
        let _ = parse_access_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Prepares the reader job.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        logger.info("AccessReader$Job", "AccessReaderJob prepared");
        Ok(())
    }

    /// Splits the reader job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Finalizes the reader job.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info("AccessReader$Job", "AccessReaderJob post completed");
        Ok(())
    }
}

/// Task runner for `accessreader`.
#[derive(Debug, Clone)]
pub struct AccessReaderTask {
    cfg: RdbmsConfig,
}

impl AccessReaderTask {
    /// Creates a validated [`AccessReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, false)?;
        let _ = parse_access_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Opens the on-disk `.mdb` container, runs table/query reads, and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let path = parse_access_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let db = AccessDatabase::open(&path)?;

        if !self.cfg.query_sqls.is_empty() {
            for sql in &self.cfg.query_sqls {
                logger.info("AccessReader$Task", &format!("Executing querySql: {sql}"));
                for row in db.execute_query_sql(sql)? {
                    emitter.send(row)?;
                }
            }
        } else {
            for table in &self.cfg.tables {
                logger.info(
                    "AccessReader$Task",
                    &format!("Reading table '{table}' from {}", path.display()),
                );
                let rows =
                    db.select_rows(table, &self.cfg.columns, self.cfg.where_clause.as_deref())?;
                for row in rows {
                    emitter.send(row)?;
                }
            }
        }
        Ok(())
    }
}

/// Job controller for `accesswriter`.
#[derive(Debug, Clone)]
pub struct AccessWriterJob {
    config: Configuration,
    parsed: Option<RdbmsConfig>,
}

impl AccessWriterJob {
    /// Creates a new [`AccessWriterJob`].
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self {
            config,
            parsed: None,
        }
    }

    /// Validates configuration and Access `.mdb` path/URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let parsed = RdbmsConfig::parse(&self.config, true)?;
        let _ = parse_access_jdbc_url(parsed.primary_jdbc_url()?)?;
        self.parsed = Some(parsed);
        Ok(())
    }

    /// Executes `preSql` DDL/DML statements on the `.mdb` file if configured.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.parsed.is_none() {
            self.init()?;
        }
        if let Some(cfg) = &self.parsed
            && !cfg.pre_sql.is_empty()
        {
            let path = parse_access_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut db = AccessDatabase::open_or_create(&path)?;
            for sql in &cfg.pre_sql {
                logger.info("AccessWriter$Job", &format!("Executing preSql: {sql}"));
                db.execute_ddl_or_dml(sql)?;
            }
            db.save(&path)?;
        }
        Ok(())
    }

    /// Splits the writer job into `advice_number` task configurations.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        split_rdbms_configs(&self.config, advice_number)
    }

    /// Executes `postSql` DDL/DML statements on the `.mdb` file if configured.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(cfg) = &self.parsed
            && !cfg.post_sql.is_empty()
        {
            let path = parse_access_jdbc_url(cfg.primary_jdbc_url()?)?;
            let mut db = AccessDatabase::open_or_create(&path)?;
            for sql in &cfg.post_sql {
                logger.info("AccessWriter$Job", &format!("Executing postSql: {sql}"));
                db.execute_ddl_or_dml(sql)?;
            }
            db.save(&path)?;
        }
        Ok(())
    }
}

/// Task runner for `accesswriter`.
#[derive(Debug, Clone)]
pub struct AccessWriterTask {
    cfg: RdbmsConfig,
}

impl AccessWriterTask {
    /// Creates a validated [`AccessWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let cfg = RdbmsConfig::parse(&config, true)?;
        let _ = parse_access_jdbc_url(cfg.primary_jdbc_url()?)?;
        Ok(Self { cfg })
    }

    /// Prepares the writer task.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Pulls records from `stream` and persists them into the on-disk Jet 4 `.mdb` file.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let path = parse_access_jdbc_url(self.cfg.primary_jdbc_url()?)?;
        let table = self.cfg.primary_table()?;

        let mut rows: Vec<DefaultRecord> = Vec::new();
        while let Some(rec) = stream.next_record()? {
            rows.push(rec);
        }

        let mut db = AccessDatabase::open_or_create(&path)?;
        let overwrite = matches!(
            self.cfg.write_mode,
            WriteMode::Overwrite | WriteMode::Truncate | WriteMode::Replace
        );
        db.insert_rows(table, &self.cfg.columns, &rows, overwrite)?;
        db.save(&path)?;
        logger.info(
            "AccessWriter$Task",
            &format!(
                "Wrote {} records to '{}' in {}",
                rows.len(),
                table,
                path.display()
            ),
        );
        Ok(())
    }

    /// Finalizes the writer task.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}
