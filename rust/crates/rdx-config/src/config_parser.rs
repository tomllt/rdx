//! Job, core, and plugin configuration loading, normalization, validation, and merging
//! mirroring `com.wgzhao.addax.core.util.ConfigParser`.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use indexmap::IndexSet;
use serde_json::Value;

use crate::configuration::{Configuration, is_yaml_path};
use crate::constants::{
    CONNECTION, JOB_CONTENT, JOB_CONTENT_READER, JOB_CONTENT_READER_NAME,
    JOB_CONTENT_READER_PARAMETER, JOB_CONTENT_READER_PARAMETER_CONNECTION, JOB_CONTENT_WRITER,
    JOB_CONTENT_WRITER_NAME, JOB_CONTENT_WRITER_PARAMETER, JOB_CONTENT_WRITER_PARAMETER_CONNECTION,
    JOB_POST_HANDLER_PLUGIN_NAME, JOB_PRE_HANDLER_PLUGIN_NAME,
};
use crate::error::{ConfigError, Result};

/// Embedded default `core.json` copied from `reference/addax/core/src/main/conf/core.json`.
pub const DEFAULT_CORE_JSON: &str = include_str!("core.json");

/// Supplies `plugin.json` metadata for requested plugins (either from a filesystem
/// `plugin/` directory or from a static built-in plugin registry).
pub trait PluginConfigProvider {
    /// Loads the `plugin.json` configuration for `(plugin_type, plugin_name)` where
    /// `plugin_type` is `"reader"` or `"writer"`.
    ///
    /// Returning `Ok(None)` signals that the plugin is not installed.
    fn load_plugin_config(
        &self,
        plugin_type: &str,
        plugin_name: &str,
    ) -> Result<Option<Configuration>>;
}

/// Filesystem-backed [`PluginConfigProvider`] reading
/// `<plugin_home>/<reader|writer>/<plugin_name>/plugin.json`.
#[derive(Debug, Clone)]
pub struct DirPluginProvider {
    plugin_home: PathBuf,
}

impl DirPluginProvider {
    /// Creates a provider rooted at `plugin_home` (typically `${ADDAX_HOME}/plugin`).
    #[must_use]
    pub fn new(plugin_home: impl Into<PathBuf>) -> Self {
        Self {
            plugin_home: plugin_home.into(),
        }
    }
}

impl PluginConfigProvider for DirPluginProvider {
    fn load_plugin_config(
        &self,
        plugin_type: &str,
        plugin_name: &str,
    ) -> Result<Option<Configuration>> {
        let plugin_dir = self.plugin_home.join(plugin_type).join(plugin_name);
        let plugin_json = plugin_dir.join("plugin.json");
        if !plugin_json.exists() {
            return Ok(None);
        }
        let mut conf = Configuration::from_file(&plugin_json)?;
        let has_path = conf
            .get_string("path")?
            .is_some_and(|p| !p.trim().is_empty());
        if !has_path {
            let _ = conf.set(
                "path",
                Value::String(plugin_dir.to_string_lossy().into_owned()),
            )?;
        }
        Ok(Some(conf))
    }
}

/// In-memory [`PluginConfigProvider`] for static built-in plugin registries and tests.
#[derive(Debug, Default, Clone)]
pub struct MapPluginProvider {
    plugins: HashMap<String, Configuration>,
}

impl MapPluginProvider {
    /// Creates an empty in-memory plugin provider.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a plugin's configuration by `plugin_name`.
    pub fn register(&mut self, plugin_name: impl Into<String>, config: Configuration) {
        self.plugins.insert(plugin_name.into(), config);
    }
}

impl PluginConfigProvider for MapPluginProvider {
    fn load_plugin_config(
        &self,
        plugin_type: &str,
        plugin_name: &str,
    ) -> Result<Option<Configuration>> {
        let Some(mut conf) = self.plugins.get(plugin_name).cloned() else {
            return Ok(None);
        };
        let has_path = conf
            .get_string("path")?
            .is_some_and(|p| !p.trim().is_empty());
        if !has_path {
            let _ = conf.set(
                "path",
                Value::String(format!("builtin/{plugin_type}/{plugin_name}")),
            )?;
        }
        Ok(Some(conf))
    }
}

/// Namespace struct mirroring `com.wgzhao.addax.core.util.ConfigParser`.
pub struct ConfigParser;

impl ConfigParser {
    /// Loads the embedded default `core.json` configuration.
    pub fn default_core_config() -> Result<Configuration> {
        Configuration::from_json_unsubstituted(DEFAULT_CORE_JSON)
    }

    /// Loads `core.json` from a file path on disk.
    pub fn parse_core_config_from_file(path: impl AsRef<Path>) -> Result<Configuration> {
        Configuration::from_file(path)
    }

    /// Parses a job configuration file (JSON or YAML based on `.yaml`/`.yml` suffix).
    pub fn parse_job_config(path: impl AsRef<Path>) -> Result<Configuration> {
        let empty_props = HashMap::new();
        Self::parse_job_config_with_props(path, &empty_props)
    }

    /// Parses a job configuration file with CLI `-p` property overrides.
    pub fn parse_job_config_with_props(
        path: impl AsRef<Path>,
        props: &HashMap<String, String>,
    ) -> Result<Configuration> {
        let path_ref = path.as_ref();
        let content = fs::read_to_string(path_ref).map_err(|e| {
            ConfigError::config(format!(
                "Failed to obtain job configuration:{}: {e}",
                path_ref.display()
            ))
        })?;
        Self::parse_job_content(&content, is_yaml_path(path_ref), props)
    }

    /// Parses raw job configuration text as YAML (when `is_yaml` is `true`) or JSON.
    pub fn parse_job_content(
        content: &str,
        is_yaml: bool,
        props: &HashMap<String, String>,
    ) -> Result<Configuration> {
        if is_yaml {
            Configuration::from_yaml_with_props(content, props)
        } else {
            Configuration::from_json_with_props(content, props)
        }
    }

    /// Full `ConfigParser.parse` pipeline:
    /// 1. Parse job file (JSON/YAML + `${var}` substitution)
    /// 2. Normalize legacy array forms (`upgrade_job_config`)
    /// 3. Validate required job paths (`validate_job`)
    /// 4. Merge `core.json` (`job > core.json`, `update_when_conflict = false`)
    /// 5. Optionally load & merge referenced plugins (`job > core.json > plugin.json`)
    pub fn parse(
        job_path: impl AsRef<Path>,
        props: &HashMap<String, String>,
        core_config: Option<&Configuration>,
        plugin_provider: Option<&dyn PluginConfigProvider>,
    ) -> Result<Configuration> {
        let job = Self::parse_job_config_with_props(job_path, props)?;
        Self::finalize_job_config(job, core_config, plugin_provider)
    }

    /// Same as [`Self::parse`], operating on in-memory job text.
    pub fn parse_from_str(
        content: &str,
        is_yaml: bool,
        props: &HashMap<String, String>,
        core_config: Option<&Configuration>,
        plugin_provider: Option<&dyn PluginConfigProvider>,
    ) -> Result<Configuration> {
        let job = Self::parse_job_content(content, is_yaml, props)?;
        Self::finalize_job_config(job, core_config, plugin_provider)
    }

    fn finalize_job_config(
        mut configuration: Configuration,
        core_config: Option<&Configuration>,
        plugin_provider: Option<&dyn PluginConfigProvider>,
    ) -> Result<Configuration> {
        Self::upgrade_job_config(&mut configuration)?;
        Self::validate_job(&configuration)?;

        let owned_default_core;
        let core = match core_config {
            Some(c) => c,
            None => {
                owned_default_core = Self::default_core_config()?;
                &owned_default_core
            }
        };
        configuration.merge(core, false)?;

        if let Some(provider) = plugin_provider {
            let plugins = Self::collect_plugin_names(&configuration)?;
            let plugin_conf = Self::parse_plugin_config(&plugins, provider)?;
            configuration.merge(&plugin_conf, false)?;
        }

        Ok(configuration)
    }

    /// Normalizes legacy array forms of `job.content`, `reader.parameter.connection`,
    /// `reader.parameter.connection.jdbcUrl`, and `writer.parameter.connection` to single
    /// dictionary/scalar entries, matching `ConfigParser.upgradeJobConfig`.
    pub fn upgrade_job_config(configuration: &mut Configuration) -> Result<()> {
        let _ = configuration.get_necessary_value(JOB_CONTENT)?;

        if let Some(Value::Array(content_list)) = configuration.get(JOB_CONTENT)?.cloned() {
            if content_list.is_empty() {
                return Err(ConfigError::config(format!(
                    "The configuration item '{JOB_CONTENT}' cannot be an empty list."
                )));
            }
            if let Some(first) = content_list.into_iter().next() {
                let _ = configuration.set(JOB_CONTENT, first)?;
            }
        }

        if let Some(mut reader) = configuration.get_configuration(JOB_CONTENT_READER_PARAMETER)? {
            if let Some(Value::Array(conn_list)) = reader.get(CONNECTION)?.cloned() {
                if conn_list.is_empty() {
                    return Err(ConfigError::config(format!(
                        "The configuration item '{JOB_CONTENT_READER_PARAMETER_CONNECTION}' cannot be an empty list."
                    )));
                }
                if let Some(first) = conn_list.into_iter().next() {
                    let _ = reader.set(CONNECTION, first)?;
                }
            }
            if let Some(Value::Array(jdbc_list)) = reader.get("connection.jdbcUrl")?.cloned() {
                if jdbc_list.is_empty() {
                    return Err(ConfigError::config(
                        "The configuration item 'job.content.reader.parameter.connection.jdbcUrl' cannot be an empty list.",
                    ));
                }
                if let Some(first) = jdbc_list.into_iter().next() {
                    let _ = reader.set("connection.jdbcUrl", first)?;
                }
            }
            let _ = configuration.set_configuration(JOB_CONTENT_READER_PARAMETER, &reader)?;
        }

        if let Some(mut writer) = configuration.get_configuration(JOB_CONTENT_WRITER_PARAMETER)? {
            if let Some(Value::Array(conn_list)) = writer.get(CONNECTION)?.cloned() {
                if conn_list.is_empty() {
                    return Err(ConfigError::config(format!(
                        "The configuration item '{JOB_CONTENT_WRITER_PARAMETER_CONNECTION}' cannot be an empty list."
                    )));
                }
                if let Some(first) = conn_list.into_iter().next() {
                    let _ = writer.set(CONNECTION, first)?;
                }
            }
            let _ = configuration.set_configuration(JOB_CONTENT_WRITER_PARAMETER, &writer)?;
        }

        Ok(())
    }

    /// Validates that `job.content` is a non-empty object and that all 6 required job paths
    /// are present, matching `ConfigParser.validateJob`.
    pub fn validate_job(conf: &Configuration) -> Result<()> {
        let content = conf.get_map(JOB_CONTENT)?;
        if content.is_none_or(serde_json::Map::is_empty) {
            return Err(ConfigError::required_value(format!(
                "The configuration item '{JOB_CONTENT}' is required"
            )));
        }

        let valid_paths = [
            JOB_CONTENT_READER,
            JOB_CONTENT_WRITER,
            JOB_CONTENT_READER_NAME,
            JOB_CONTENT_READER_PARAMETER,
            JOB_CONTENT_WRITER_NAME,
            JOB_CONTENT_WRITER_PARAMETER,
        ];

        for path in valid_paths {
            if conf.get(path)?.is_none() {
                return Err(ConfigError::required_value(format!(
                    "The configuration item '{path}' is required"
                )));
            }
        }

        Ok(())
    }

    /// Collects the deduplicated list of plugin names referenced by `configuration`
    /// (`reader.name`, `writer.name`, and optional `preHandler`/`postHandler`).
    pub fn collect_plugin_names(configuration: &Configuration) -> Result<Vec<String>> {
        let mut plugins = IndexSet::new();
        for key in [
            JOB_CONTENT_READER_NAME,
            JOB_CONTENT_WRITER_NAME,
            JOB_PRE_HANDLER_PLUGIN_NAME,
            JOB_POST_HANDLER_PLUGIN_NAME,
        ] {
            if let Some(name) = configuration.get_string(key)?.filter(|s| !s.is_empty()) {
                plugins.insert(name);
            }
        }
        Ok(plugins.into_iter().collect())
    }

    /// Loads and merges plugin configurations for `want_plugin_names` under
    /// `plugin.<reader|writer>.<name>`, matching `ConfigParser.parsePluginConfig`.
    pub fn parse_plugin_config(
        want_plugin_names: &[String],
        provider: &dyn PluginConfigProvider,
    ) -> Result<Configuration> {
        let mut configuration = Configuration::new_default();

        for plugin in want_plugin_names {
            let plugin_type = if plugin.ends_with("reader") {
                "reader"
            } else {
                "writer"
            };
            let Some(plugin_conf) = provider.load_plugin_config(plugin_type, plugin)? else {
                return Err(ConfigError::plugin_init(format!(
                    "The plugin '{plugin}' has not installed yet"
                )));
            };

            let mut wrapped = Configuration::new_default();
            let _ = wrapped
                .set_configuration(&format!("plugin.{plugin_type}.{plugin}"), &plugin_conf)?;
            configuration.merge(&wrapped, true)?;
        }

        Ok(configuration)
    }
}
