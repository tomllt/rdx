//! Post-merge configuration validation hook mirroring
//! `com.wgzhao.addax.core.util.ConfigurationValidate`.

use crate::configuration::Configuration;
use crate::error::Result;

/// Namespace struct mirroring `ConfigurationValidate`.
pub struct ConfigurationValidate;

impl ConfigurationValidate {
    /// Runs core, plugin, and job validation hooks on `all_config`.
    ///
    /// Mirrors upstream `ConfigurationValidate.doValidate`, where structural validation
    /// is performed earlier in `ConfigParser` and these hooks remain extension points.
    pub fn do_validate(all_config: &Configuration) -> Result<()> {
        Self::core_validate(all_config)?;
        Self::plugin_validate(all_config)?;
        Self::job_validate(all_config)?;
        Ok(())
    }

    fn core_validate(_all_config: &Configuration) -> Result<()> {
        Ok(())
    }

    fn plugin_validate(_all_config: &Configuration) -> Result<()> {
        Ok(())
    }

    fn job_validate(_all_config: &Configuration) -> Result<()> {
        Ok(())
    }
}
