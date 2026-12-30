//! Top-level Addax execution entry point mirroring `com.wgzhao.addax.core.Engine`.

use std::collections::HashMap;
use std::path::Path;

use rdx_config::{ConfigParser, Configuration, ConfigurationValidate, filter_job_configuration};
use rdx_element::{ColumnCast, ColumnCastConfig};

use crate::job_container::{JobContainer, JobReport};
use crate::logger::{LogLevel, RuntimeLogger, current_thread_name, format_banner};
use crate::spi::PluginRegistry;
use crate::{RuntimeResult, from_config_error};

/// Default Addax version string displayed in the startup banner.
pub const DEFAULT_ADDAX_VERSION: &str = "6.0.9";

/// Entry-point facade for parsing, validating, binding column cast settings,
/// logging the Addax banner & masked configuration, and executing a job via [`JobContainer`].
#[derive(Debug, Clone)]
pub struct Engine {
    version: String,
    logger: RuntimeLogger,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    /// Creates a new [`Engine`] logging to stdout at [`LogLevel::Info`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            version: DEFAULT_ADDAX_VERSION.to_owned(),
            logger: RuntimeLogger::stdout(LogLevel::Info),
        }
    }

    /// Creates a new [`Engine`] using a custom [`RuntimeLogger`].
    #[must_use]
    pub fn with_logger(logger: RuntimeLogger) -> Self {
        Self {
            version: DEFAULT_ADDAX_VERSION.to_owned(),
            logger,
        }
    }

    /// Overrides the version string printed in the startup banner.
    #[must_use]
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// Returns the configured version string.
    #[must_use]
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Returns a reference to the configured [`RuntimeLogger`].
    #[must_use]
    pub const fn logger(&self) -> &RuntimeLogger {
        &self.logger
    }

    /// Binds global [`ColumnCast`] formatting, timezone, and encoding settings from
    /// `common.column.*` in `all_conf`, mirroring `ColumnCast.bind(allConf)` in `Engine.start`.
    ///
    /// # Errors
    ///
    /// Returns [`rdx_core_types::AddaxException`] if any `common.column.*` entry has an invalid type.
    pub fn bind_column_cast(all_conf: &Configuration) -> RuntimeResult<()> {
        let mut cfg = ColumnCastConfig::core_json_defaults();

        if let Some(fmt) = all_conf
            .get_string("common.column.datetimeFormat")
            .map_err(from_config_error)?
            .filter(|s| !s.trim().is_empty())
        {
            cfg = cfg.with_datetime_format(fmt);
        }
        if let Some(fmt) = all_conf
            .get_string("common.column.dateFormat")
            .map_err(from_config_error)?
            .filter(|s| !s.trim().is_empty())
        {
            cfg = cfg.with_date_format(fmt);
        }
        if let Some(fmt) = all_conf
            .get_string("common.column.timeFormat")
            .map_err(from_config_error)?
            .filter(|s| !s.trim().is_empty())
        {
            cfg = cfg.with_time_format(fmt);
        }
        if let Some(tz) = all_conf
            .get_string("common.column.timeZone")
            .map_err(from_config_error)?
            .filter(|s| !s.trim().is_empty())
        {
            cfg = cfg.with_time_zone(tz);
        }
        if let Some(enc) = all_conf
            .get_string("common.column.encoding")
            .map_err(from_config_error)?
            .filter(|s| !s.trim().is_empty())
        {
            cfg = cfg.with_encoding(enc);
        }
        let extra = all_conf
            .get_string_list("common.column.extraFormats")
            .map_err(from_config_error)?;
        if !extra.is_empty() {
            cfg = cfg.with_extra_formats(extra);
        }

        ColumnCast::bind(cfg);
        Ok(())
    }

    /// Validates `all_conf`, merges any missing `core.json` defaults, binds [`ColumnCast`],
    /// and executes the job via [`JobContainer`].
    ///
    /// # Errors
    ///
    /// Returns [`rdx_core_types::AddaxException`] if validation or execution fails.
    pub fn start(
        &self,
        mut all_conf: Configuration,
        registry: &PluginRegistry,
    ) -> RuntimeResult<JobReport> {
        let default_core = ConfigParser::default_core_config().map_err(from_config_error)?;
        all_conf
            .merge(&default_core, false)
            .map_err(from_config_error)?;

        ConfigurationValidate::do_validate(&all_conf).map_err(from_config_error)?;
        Self::bind_column_cast(&all_conf)?;

        let container = JobContainer::new(all_conf, registry.clone(), self.logger.clone());
        container.start()
    }

    /// Parses a job file (JSON or YAML) with CLI `-p` overrides, emits the Addax startup banner
    /// and masked configuration, and runs the job.
    ///
    /// # Errors
    ///
    /// Returns [`rdx_core_types::AddaxException`] on parse, validation, or runtime failure.
    pub fn run_job_file(
        &self,
        job_path: impl AsRef<Path>,
        props: &HashMap<String, String>,
        registry: &PluginRegistry,
    ) -> RuntimeResult<JobReport> {
        let thread_name = current_thread_name();
        self.logger
            .info(&thread_name, "Engine", &format_banner(&self.version));

        let all_conf = ConfigParser::parse(job_path, props, None, Some(registry))
            .map_err(from_config_error)?;
        let masked = filter_job_configuration(&all_conf).map_err(from_config_error)?;
        self.logger
            .info(&thread_name, "Engine", &format!("\n{masked}\n"));

        self.start(all_conf, registry)
    }

    /// Parses an in-memory job configuration (JSON or YAML) with CLI `-p` overrides, emits the
    /// Addax startup banner and masked configuration, and runs the job.
    ///
    /// # Errors
    ///
    /// Returns [`rdx_core_types::AddaxException`] on parse, validation, or runtime failure.
    pub fn run_job_str(
        &self,
        content: &str,
        is_yaml: bool,
        props: &HashMap<String, String>,
        registry: &PluginRegistry,
    ) -> RuntimeResult<JobReport> {
        let thread_name = current_thread_name();
        self.logger
            .info(&thread_name, "Engine", &format_banner(&self.version));

        let all_conf = ConfigParser::parse_from_str(content, is_yaml, props, None, Some(registry))
            .map_err(from_config_error)?;
        let masked = filter_job_configuration(&all_conf).map_err(from_config_error)?;
        self.logger
            .info(&thread_name, "Engine", &format!("\n{masked}\n"));

        self.start(all_conf, registry)
    }
}
