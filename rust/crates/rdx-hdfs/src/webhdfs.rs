//! Unified filesystem layer for HDFS supporting both local `file:///` paths
//! and WebHDFS REST API (`/webhdfs/v1/<path>?op=LISTSTATUS|OPEN|CREATE|MKDIRS|DELETE`,
//! handling `307 Temporary Redirect` to DataNode).

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rdx_core_types::{AddaxException, ErrorCode};
use reqwest::blocking::Client;
use reqwest::redirect::Policy;
use serde_json::Value;

/// Parsed HDFS location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HdfsLocation {
    /// Local filesystem directory or file (`file:///...` or plain path).
    Local(PathBuf),
    /// WebHDFS REST endpoint (e.g. `http://namenode:9870`, optional user).
    WebHdfs {
        /// Base HTTP URL without trailing slash.
        endpoint: String,
        /// Optional `user.name` query parameter.
        user: Option<String>,
    },
}

/// Parses `defaultFS` (and optional `hadoopConfig["dfs.webhdfs.endpoint"]` or `username`).
pub fn parse_hdfs_location(
    default_fs: &str,
    user: Option<&str>,
) -> Result<HdfsLocation, AddaxException> {
    let trimmed = default_fs.trim().trim_end_matches('/');
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("file://")
        || trimmed.eq_ignore_ascii_case("file:")
    {
        return Ok(HdfsLocation::Local(PathBuf::from("/")));
    }
    if let Some(rest) = trimmed.strip_prefix("file://") {
        let p = if rest.is_empty() { "/" } else { rest };
        return Ok(HdfsLocation::Local(PathBuf::from(p)));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return Ok(HdfsLocation::WebHdfs {
            endpoint: trimmed.to_owned(),
            user: user.map(str::to_owned).filter(|s| !s.is_empty()),
        });
    }
    if let Some(rest) = trimmed.strip_prefix("hdfs://") {
        let host_port = rest.split('/').next().unwrap_or(rest);
        let endpoint = if host_port.contains(':') {
            format!("http://{host_port}")
        } else {
            format!("http://{host_port}:9870")
        };
        return Ok(HdfsLocation::WebHdfs {
            endpoint,
            user: user.map(str::to_owned).filter(|s| !s.is_empty()),
        });
    }
    if trimmed.starts_with("webhdfs://") {
        return Ok(HdfsLocation::WebHdfs {
            endpoint: trimmed.replacen("webhdfs://", "http://", 1),
            user: user.map(str::to_owned).filter(|s| !s.is_empty()),
        });
    }
    Ok(HdfsLocation::Local(PathBuf::from(trimmed)))
}

/// Unified local / WebHDFS filesystem client.
#[derive(Debug, Clone)]
pub struct HdfsFs {
    location: HdfsLocation,
    client: Option<Client>,
}

impl HdfsFs {
    /// Creates a new [`HdfsFs`] from an [`HdfsLocation`].
    pub fn new(location: HdfsLocation) -> Result<Self, AddaxException> {
        let client = match location {
            HdfsLocation::Local(_) => None,
            HdfsLocation::WebHdfs { .. } => {
                let c = Client::builder()
                    .timeout(Duration::from_secs(60))
                    .redirect(Policy::none())
                    .build()
                    .map_err(|err| {
                        AddaxException::new(
                            ErrorCode::PluginInitError,
                            format!("failed to build WebHDFS HTTP client: {err}"),
                        )
                    })?;
                Some(c)
            }
        };
        Ok(Self { location, client })
    }

    fn webhdfs_url(&self, path: &str, op: &str, extra: &str) -> Result<String, AddaxException> {
        let HdfsLocation::WebHdfs { endpoint, user } = &self.location else {
            return Err(AddaxException::new(
                ErrorCode::RuntimeError,
                "expected WebHDFS location",
            ));
        };
        let norm_path = if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("/{path}")
        };
        let mut url = format!("{endpoint}/webhdfs/v1{norm_path}?op={op}");
        if let Some(u) = user {
            url.push_str("&user.name=");
            url.push_str(u);
        }
        if !extra.is_empty() {
            url.push('&');
            url.push_str(extra);
        }
        Ok(url)
    }

    fn http_client(&self) -> Result<&Client, AddaxException> {
        self.client.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "WebHDFS HTTP client missing")
        })
    }

    /// Lists file paths under `path` (returns `[path]` if `path` is a single file).
    pub fn list_files(&self, path: &str) -> Result<Vec<String>, AddaxException> {
        match &self.location {
            HdfsLocation::Local(_) => {
                let p = Path::new(path);
                if p.is_file() {
                    return Ok(vec![p.to_string_lossy().into_owned()]);
                }
                if !p.exists() {
                    return Err(AddaxException::new(
                        ErrorCode::IoError,
                        format!("local HDFS path does not exist: {}", p.display()),
                    ));
                }
                let mut files = Vec::new();
                collect_local_files(p, &mut files)?;
                files.sort();
                Ok(files)
            }
            HdfsLocation::WebHdfs { .. } => {
                let url = self.webhdfs_url(path, "LISTSTATUS", "")?;
                let resp = self.http_client()?.get(&url).send().map_err(|err| {
                    AddaxException::new(
                        ErrorCode::ConnectError,
                        format!("WebHDFS LISTSTATUS failed: {err}"),
                    )
                })?;
                if !resp.status().is_success() {
                    let st = resp.status().as_u16();
                    let body = resp.text().unwrap_or_default();
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("WebHDFS LISTSTATUS HTTP {st}: {body}"),
                    ));
                }
                let val: Value = serde_json::from_str(&resp.text().unwrap_or_default())
                    .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;
                let base = path.trim_end_matches('/');
                let mut out = Vec::new();
                if let Some(arr) = val
                    .get("FileStatuses")
                    .and_then(|fs| fs.get("FileStatus"))
                    .and_then(Value::as_array)
                {
                    for entry in arr {
                        let ftype = entry.get("type").and_then(Value::as_str).unwrap_or("FILE");
                        let suffix = entry
                            .get("pathSuffix")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if ftype.eq_ignore_ascii_case("FILE") {
                            if suffix.is_empty() {
                                out.push(base.to_owned());
                            } else {
                                out.push(format!("{base}/{suffix}"));
                            }
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    /// Reads the entire contents of a file.
    pub fn read_file(&self, path: &str) -> Result<Vec<u8>, AddaxException> {
        match &self.location {
            HdfsLocation::Local(_) => fs::read(path).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("failed to read local HDFS file '{path}': {err}"),
                )
            }),
            HdfsLocation::WebHdfs { .. } => {
                let url = self.webhdfs_url(path, "OPEN", "")?;
                let client = self.http_client()?;
                let mut resp = client.get(&url).send().map_err(|err| {
                    AddaxException::new(
                        ErrorCode::ConnectError,
                        format!("WebHDFS OPEN failed: {err}"),
                    )
                })?;
                if resp.status().is_redirection()
                    && let Some(loc) = resp.headers().get("location").and_then(|h| h.to_str().ok())
                {
                    let target = loc.to_owned();
                    resp = client.get(&target).send().map_err(|err| {
                        AddaxException::new(
                            ErrorCode::ConnectError,
                            format!("WebHDFS OPEN redirect failed: {err}"),
                        )
                    })?;
                }
                if !resp.status().is_success() {
                    let st = resp.status().as_u16();
                    let body = resp.text().unwrap_or_default();
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("WebHDFS OPEN HTTP {st}: {body}"),
                    ));
                }
                resp.bytes()
                    .map(|b| b.to_vec())
                    .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))
            }
        }
    }

    /// Ensures a directory exists.
    pub fn mkdirs(&self, path: &str) -> Result<(), AddaxException> {
        match &self.location {
            HdfsLocation::Local(_) => fs::create_dir_all(path).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("failed to create directory '{path}': {err}"),
                )
            }),
            HdfsLocation::WebHdfs { .. } => {
                let url = self.webhdfs_url(path, "MKDIRS", "")?;
                let resp = self.http_client()?.put(&url).send().map_err(|err| {
                    AddaxException::new(
                        ErrorCode::ConnectError,
                        format!("WebHDFS MKDIRS failed: {err}"),
                    )
                })?;
                if !resp.status().is_success() {
                    let st = resp.status().as_u16();
                    let body = resp.text().unwrap_or_default();
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("WebHDFS MKDIRS HTTP {st}: {body}"),
                    ));
                }
                Ok(())
            }
        }
    }

    /// Deletes a file or directory.
    pub fn delete(&self, path: &str, recursive: bool) -> Result<(), AddaxException> {
        match &self.location {
            HdfsLocation::Local(_) => {
                let p = Path::new(path);
                if !p.exists() {
                    return Ok(());
                }
                if p.is_dir() && recursive {
                    fs::remove_dir_all(p)
                } else if p.is_dir() {
                    fs::remove_dir(p)
                } else {
                    fs::remove_file(p)
                }
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))
            }
            HdfsLocation::WebHdfs { .. } => {
                let extra = format!("recursive={recursive}");
                let url = self.webhdfs_url(path, "DELETE", &extra)?;
                let resp = self.http_client()?.delete(&url).send().map_err(|err| {
                    AddaxException::new(
                        ErrorCode::ConnectError,
                        format!("WebHDFS DELETE failed: {err}"),
                    )
                })?;
                if !resp.status().is_success() {
                    let st = resp.status().as_u16();
                    let body = resp.text().unwrap_or_default();
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("WebHDFS DELETE HTTP {st}: {body}"),
                    ));
                }
                Ok(())
            }
        }
    }

    /// Writes `bytes` to `path` (following WebHDFS `307 Temporary Redirect` to DataNode).
    pub fn write_file(
        &self,
        path: &str,
        bytes: &[u8],
        overwrite: bool,
    ) -> Result<(), AddaxException> {
        match &self.location {
            HdfsLocation::Local(_) => {
                let p = Path::new(path);
                if let Some(parent) = p.parent() {
                    fs::create_dir_all(parent)
                        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
                }
                fs::write(p, bytes).map_err(|err| {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!("failed to write local HDFS file '{path}': {err}"),
                    )
                })
            }
            HdfsLocation::WebHdfs { .. } => {
                let extra = format!("overwrite={overwrite}");
                let url = self.webhdfs_url(path, "CREATE", &extra)?;
                let client = self.http_client()?;
                let resp = client.put(&url).send().map_err(|err| {
                    AddaxException::new(
                        ErrorCode::ConnectError,
                        format!("WebHDFS CREATE failed: {err}"),
                    )
                })?;
                let final_resp = if resp.status().is_redirection()
                    && let Some(loc) = resp.headers().get("location").and_then(|h| h.to_str().ok())
                {
                    let target = loc.to_owned();
                    client
                        .put(&target)
                        .body(bytes.to_vec())
                        .send()
                        .map_err(|err| {
                            AddaxException::new(
                                ErrorCode::ConnectError,
                                format!("WebHDFS CREATE upload failed: {err}"),
                            )
                        })?
                } else {
                    resp
                };
                if !final_resp.status().is_success() {
                    let st = final_resp.status().as_u16();
                    let body = final_resp.text().unwrap_or_default();
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("WebHDFS CREATE HTTP {st}: {body}"),
                    ));
                }
                Ok(())
            }
        }
    }
}

fn collect_local_files(dir: &Path, out: &mut Vec<String>) -> Result<(), AddaxException> {
    let entries =
        fs::read_dir(dir).map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    for entry in entries {
        let entry = entry.map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        let p = entry.path();
        if p.is_file() {
            if let Some(name) = p.file_name().and_then(|n| n.to_str())
                && !name.starts_with('.')
                && !name.starts_with('_')
            {
                out.push(p.to_string_lossy().into_owned());
            }
        } else if p.is_dir() {
            collect_local_files(&p, out)?;
        }
    }
    Ok(())
}
