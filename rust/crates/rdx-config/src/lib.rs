//! Pure-Rust port of Addax's configuration subsystem (`Configuration`, `ConfigParser`,
//! `ConfigurationValidate`, `StrUtil`, `EncryptUtil`, and sensitive-field masking).

pub mod config_parser;
pub mod configuration;
pub mod constants;
pub mod encrypt;
pub mod error;
pub mod json_format;
pub mod masking;
pub mod str_util;
pub mod validate;

pub use config_parser::{
    ConfigParser, DEFAULT_CORE_JSON, DirPluginProvider, MapPluginProvider, PluginConfigProvider,
};
pub use configuration::Configuration;
pub use encrypt::EncryptUtil;
pub use error::{ConfigError, ErrorCode, Result};
pub use masking::{filter_job_configuration, filter_sensitive_configuration};
pub use str_util::StrUtil;
pub use validate::ConfigurationValidate;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;

    use serde_json::{Value, json};
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn test_path_navigation_and_edge_cases() -> Result<()> {
        let cfg = Configuration::from_json(
            r#"{
                "a": {
                    "b": [
                        {"c": "hello", "num": 42},
                        {"c": "world", "nested": [[10, 20], [30, 40]]}
                    ]
                },
                "empty_str": "",
                "blank_str": "   ",
                "null_val": null
            }"#,
        )?;

        assert_eq!(cfg.get_string("a.b[0].c")?, Some("hello".to_string()));
        assert_eq!(cfg.get_int("a.b[0].num")?, Some(42));
        assert_eq!(cfg.get_int("a.b[1].nested[1][0]")?, Some(30));

        // Leading/trailing/double dots match Apache StringUtils.split(".", ...) semantics.
        assert_eq!(cfg.get_string(".a..b[0].c.")?, Some("hello".to_string()));
        // Empty path returns root object; whitespace-only path is rejected by checkPath.
        assert!(cfg.get("")?.is_some_and(Value::is_object));
        assert!(matches!(
            cfg.get("   "),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));

        // Absent key, null value, or out-of-range index returns Ok(None).
        assert_eq!(cfg.get("a.missing")?, None);
        assert_eq!(cfg.get("null_val")?, None);
        assert_eq!(cfg.get("a.b[99].c")?, None);

        // Blank segment between dots is rejected.
        let blank_err = cfg.get("a. .b");
        assert!(matches!(blank_err, Err(e) if e.code() == ErrorCode::ConfigError));

        // Non-numeric / negative list index is rejected.
        assert!(matches!(
            cfg.get("a.b[abc]"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));
        assert!(matches!(
            cfg.get("a.b[-1]"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));

        // Intermediate type mismatch (map access on scalar, list access on map) is rejected.
        assert!(matches!(
            cfg.get("a.b[0].c.sub"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));
        assert!(matches!(
            cfg.get("a[0]"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));

        // Root list addressing.
        let list_cfg = Configuration::from_json(r#"[{"k": "v"}]"#)?;
        assert_eq!(list_cfg.get_string("[0].k")?, Some("v".to_string()));
        Ok(())
    }

    #[test]
    fn test_typed_getters_and_blank_asymmetry() -> Result<()> {
        let cfg = Configuration::from_json(
            r#"{
                "s": "abc",
                "empty": "",
                "blank": "   ",
                "b_true": true,
                "b_yes": "YES",
                "b_no": "no",
                "b_bad": "1",
                "i": "123",
                "l": "9876543210",
                "d": "3.125",
                "arr": ["x", "y"]
            }"#,
        )?;

        assert_eq!(cfg.get_string_or("empty", "fallback")?, "");
        assert_eq!(cfg.get_unnecessary_value("empty", "fallback")?, "fallback");
        assert_eq!(cfg.get_unnecessary_value("blank", "fallback")?, "fallback");
        assert_eq!(cfg.get_unnecessary_value("s", "fallback")?, "abc");

        assert_eq!(cfg.get_char("s")?, Some('a'));
        assert_eq!(cfg.get_char_or("missing", 'z')?, 'z');
        assert!(cfg.get_char("empty").is_err());

        assert_eq!(cfg.get_bool("b_true")?, Some(true));
        assert_eq!(cfg.get_bool("b_yes")?, Some(true));
        assert_eq!(cfg.get_bool("b_no")?, Some(false));
        assert!(cfg.get_bool_or("missing", true)?);
        assert!(matches!(
            cfg.get_bool("b_bad"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));

        assert_eq!(cfg.get_int("i")?, Some(123));
        assert_eq!(cfg.get_int_or("missing", 7)?, 7);
        // Java getInt rejects blank strings, while getLong and getDouble return None.
        assert!(matches!(
            cfg.get_int("blank"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));
        assert_eq!(cfg.get_long("l")?, Some(9_876_543_210));
        assert_eq!(cfg.get_long("blank")?, None);
        assert_eq!(cfg.get_long_or("blank", 99)?, 99);
        assert_eq!(cfg.get_double("d")?, Some(3.125));
        assert_eq!(cfg.get_double("blank")?, None);
        assert_eq!(cfg.get_double_or("blank", 1.5)?, 1.5);

        assert_eq!(
            cfg.get_string_list("arr")?,
            vec!["x".to_string(), "y".to_string()]
        );
        assert!(cfg.get_string_list("missing")?.is_empty());

        // Necessary value checks.
        assert_eq!(cfg.get_necessary_value("s")?, "abc");
        let req_err = cfg.get_necessary_value("missing");
        assert!(matches!(
            req_err,
            Err(e) if e.code() == ErrorCode::RequiredValue
                && e.message() == "The required item missing is not found"
        ));
        let req_code_err = cfg.get_necessary_value_with_code("blank", ErrorCode::IllegalValue);
        assert!(matches!(
            req_code_err,
            Err(e) if e.code() == ErrorCode::IllegalValue
                && e.message() == "The required item 'blank' is not found"
        ));
        cfg.get_necessary_values(&["s", "i"])?;
        assert!(cfg.get_necessary_values(&["s", "missing"]).is_err());
        Ok(())
    }

    #[test]
    fn test_set_remove_keys_merge_and_clone() -> Result<()> {
        let mut cfg = Configuration::new_default();
        assert_eq!(cfg.set("a.b[2].c", json!("val"))?, None);
        assert_eq!(cfg.get_string("a.b[2].c")?, Some("val".to_string()));
        assert_eq!(cfg.get("a.b[0]")?, None);
        assert_eq!(cfg.get("a.b[1]")?, None);

        // Previous value is returned on overwrite.
        assert_eq!(cfg.set("a.b[2].c", json!("next"))?, Some(json!("val")));
        assert_eq!(cfg.get_string("a.b[2].c")?, Some("next".to_string()));

        // Setting scalar as root fails with RuntimeError.
        assert!(matches!(
            cfg.set("", json!(123)),
            Err(e) if e.code() == ErrorCode::RuntimeError
        ));

        // Remove leaves a null tombstone: get() returns None, to_json() omits map key,
        // get_keys() still retains the path.
        let mut map_cfg = Configuration::from_json(r#"{"x":1,"y":2,"empty":{}}"#)?;
        assert!(!map_cfg.get_keys().contains("empty"));
        assert_eq!(map_cfg.remove("x")?, json!(1));
        assert_eq!(map_cfg.get("x")?, None);
        assert_eq!(map_cfg.to_json(), r#"{"y":2,"empty":{}}"#);
        assert!(map_cfg.get_keys().contains("x"));
        assert!(matches!(
            map_cfg.remove("nonexistent"),
            Err(e) if e.code() == ErrorCode::RuntimeError
        ));

        // Merge precedence & index-level list merging.
        let mut base =
            Configuration::from_json(r#"{"a":1,"list":["user0"],"nested":{"keep":"yes"}}"#)?;
        let defaults = Configuration::from_json(
            r#"{"a":99,"b":2,"list":["def0","def1"],"nested":{"keep":"no","added":"ok"}}"#,
        )?;
        base.merge(&defaults, false)?;
        assert_eq!(base.get_int("a")?, Some(1));
        assert_eq!(base.get_int("b")?, Some(2));
        assert_eq!(base.get_string("list[0]")?, Some("user0".to_string()));
        assert_eq!(base.get_string("list[1]")?, Some("def1".to_string()));
        assert_eq!(base.get_string("nested.keep")?, Some("yes".to_string()));
        assert_eq!(base.get_string("nested.added")?, Some("ok".to_string()));

        // Overwriting merge (update_when_conflict = true).
        let override_cfg = Configuration::from_json(r#"{"a":500}"#)?;
        base.merge(&override_cfg, true)?;
        assert_eq!(base.get_int("a")?, Some(500));

        // Detached clone & get_configuration / get_list_configuration.
        let mut cloned = base.clone();
        let _ = cloned.set("a", json!(999))?;
        assert_eq!(base.get_int("a")?, Some(500));

        let sub = base.get_configuration("nested")?;
        assert_eq!(
            sub.as_ref()
                .and_then(|c| c.get_string("keep").ok())
                .flatten(),
            Some("yes".to_string())
        );
        let list_confs = Configuration::from_json(r#"{"items":[{"id":1},{"id":2}]}"#)?
            .get_list_configuration("items")?;
        assert_eq!(list_confs.len(), 2);
        assert_eq!(list_confs[1].get_int("id")?, Some(2));
        Ok(())
    }

    #[test]
    fn test_beautify_exact_match_addax_stdout() -> Result<()> {
        let job_json = r#"{
            "job": {
                "setting": {
                    "speed": {
                        "byte": -1,
                        "channel": 1
                    },
                    "errorLimit": {
                        "record": 0
                    }
                },
                "content": {
                    "reader": {
                        "name": "streamreader",
                        "parameter": {
                            "column": [
                                {"value": "hello 你好 🚀", "type": "string"},
                                {"value": -42, "type": "long"},
                                {"value": 3.125, "type": "double"},
                                {"value": true, "type": "bool"},
                                {"value": "1989-06-04 00:00:00", "type": "date"},
                                {"value": "addax", "type": "bytes"}
                            ],
                            "sliceRecordCount": 5
                        }
                    },
                    "writer": {
                        "name": "streamwriter",
                        "parameter": {
                            "print": true,
                            "encoding": "UTF-8"
                        }
                    }
                }
            }
        }"#;

        let expected = concat!(
            "{\n",
            "\t\"setting\":{\n",
            "\t\t\"speed\":{\n",
            "\t\t\t\"byte\":-1,\n",
            "\t\t\t\"channel\":1\n",
            "\t\t},\n",
            "\t\t\"errorLimit\":{\n",
            "\t\t\t\"record\":0\n",
            "\t\t}\n",
            "\t},\n",
            "\t\"content\":{\n",
            "\t\t\"reader\":{\n",
            "\t\t\t\"name\":\"streamreader\",\n",
            "\t\t\t\"parameter\":{\n",
            "\t\t\t\t\"column\":[\n",
            "\t\t\t\t\t{\n",
            "\t\t\t\t\t\t\"value\":\"hello 你好 🚀\",\n",
            "\t\t\t\t\t\t\"type\":\"string\"\n",
            "\t\t\t\t\t},\n",
            "\t\t\t\t\t{\n",
            "\t\t\t\t\t\t\"value\":-42,\n",
            "\t\t\t\t\t\t\"type\":\"long\"\n",
            "\t\t\t\t\t},\n",
            "\t\t\t\t\t{\n",
            "\t\t\t\t\t\t\"value\":3.125,\n",
            "\t\t\t\t\t\t\"type\":\"double\"\n",
            "\t\t\t\t\t},\n",
            "\t\t\t\t\t{\n",
            "\t\t\t\t\t\t\"value\":true,\n",
            "\t\t\t\t\t\t\"type\":\"bool\"\n",
            "\t\t\t\t\t},\n",
            "\t\t\t\t\t{\n",
            "\t\t\t\t\t\t\"value\":\"1989-06-04 00:00:00\",\n",
            "\t\t\t\t\t\t\"type\":\"date\"\n",
            "\t\t\t\t\t},\n",
            "\t\t\t\t\t{\n",
            "\t\t\t\t\t\t\"value\":\"addax\",\n",
            "\t\t\t\t\t\t\"type\":\"bytes\"\n",
            "\t\t\t\t\t}\n",
            "\t\t\t\t],\n",
            "\t\t\t\t\"sliceRecordCount\":5\n",
            "\t\t\t}\n",
            "\t\t},\n",
            "\t\t\"writer\":{\n",
            "\t\t\t\"name\":\"streamwriter\",\n",
            "\t\t\t\"parameter\":{\n",
            "\t\t\t\t\"print\":true,\n",
            "\t\t\t\t\"encoding\":\"UTF-8\"\n",
            "\t\t\t}\n",
            "\t\t}\n",
            "\t}\n",
            "}"
        );

        let cfg = Configuration::from_json(job_json)?;
        let actual = filter_job_configuration(&cfg)?;
        assert_eq!(actual, expected);
        Ok(())
    }

    #[test]
    fn test_fastjson2_compatibility_and_invalid_json() -> Result<()> {
        // Accepts // comments, trailing commas, single-quoted strings.
        let cfg = Configuration::from_json(
            r#"{
                // line comment
                'name': 'addax',
                "slashes": "prefix//not-a-comment",
                "items": [1, 2,],
            }"#,
        )?;
        assert_eq!(cfg.get_string("name")?, Some("addax".to_string()));
        assert_eq!(
            cfg.get_string("slashes")?,
            Some("prefix//not-a-comment".to_string())
        );
        assert_eq!(cfg.get_int("items[1]")?, Some(2));

        // Rejects /* */ block comments, unquoted keys, and empty input.
        assert!(matches!(
            Configuration::from_json(r#"/* block */ {"a": 1}"#),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));
        assert!(matches!(
            Configuration::from_json(r#"{a: 1}"#),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));
        assert!(matches!(
            Configuration::from_json("   "),
            Err(e) if e.code() == ErrorCode::ConfigError
                && e.message() == "The configure file is empty."
        ));
        Ok(())
    }

    #[test]
    fn test_yaml_parsing_and_errors() -> Result<()> {
        let yaml = r#"
# YAML job config
job:
  setting:
    speed:
      channel: 2
  content:
    reader:
      name: streamreader
      parameter:
        sliceRecordCount: ${rowCount}
    writer:
      name: streamwriter
      parameter:
        print: true
"#;
        let mut props = HashMap::new();
        props.insert("rowCount".to_string(), "5".to_string());

        let cfg = Configuration::from_yaml_with_props(yaml, &props)?;
        assert_eq!(cfg.get_int("job.setting.speed.channel")?, Some(2));
        assert_eq!(
            cfg.get_int("job.content.reader.parameter.sliceRecordCount")?,
            Some(5)
        );
        assert_eq!(
            cfg.get_bool("job.content.writer.parameter.print")?,
            Some(true)
        );

        // Blank, comment-only, scalar top-level, and malformed YAML return CONFIG_ERROR.
        assert!(matches!(
            Configuration::from_yaml("   "),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));
        assert!(matches!(
            Configuration::from_yaml("# only comments"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));
        assert!(matches!(
            Configuration::from_yaml("just_a_scalar"),
            Err(e) if e.code() == ErrorCode::ConfigError
                && e.message().contains("top-level node must be a map or list")
        ));
        assert!(matches!(
            Configuration::from_yaml("a: [1, 2"),
            Err(e) if e.code() == ErrorCode::ConfigError
        ));

        // File dispatch by .yml / .YAML extension.
        let dir = TempDir::new().map_err(|e| ConfigError::runtime(e.to_string()))?;
        let yml_path = dir.path().join("job.YML");
        fs::write(&yml_path, yaml).map_err(|e| ConfigError::runtime(e.to_string()))?;
        let from_file = Configuration::from_file_with_props(&yml_path, &props)?;
        assert_eq!(
            from_file.get_string("job.content.reader.name")?,
            Some("streamreader".to_string())
        );
        Ok(())
    }

    #[test]
    fn test_variable_substitution_precedence_and_cli_params() -> Result<()> {
        // Test CLI `-p` param parsing with quotes & spaces.
        let props = StrUtil::parse_cli_params(
            r#"-DrowCount=3 -Dmsg='hello world' -Dtag="v1 \"quoted\"" -DrowCount=7 -Xmx1G"#,
        );
        assert_eq!(props.get("rowCount").map(String::as_str), Some("7"));
        assert_eq!(props.get("msg").map(String::as_str), Some("hello world"));
        assert_eq!(props.get("tag").map(String::as_str), Some(r#"v1 "quoted""#));
        assert!(!props.contains_key("Xmx1G"));

        // Precedence: props override env; blank props fall back; unresolved stays verbatim.
        let mut override_props = HashMap::new();
        override_props.insert("foo".to_string(), "from_prop".to_string());
        override_props.insert("foobar".to_string(), "from_foobar".to_string());
        override_props.insert("blank".to_string(), "   ".to_string());

        let env_map: HashMap<&str, &str> =
            HashMap::from([("foo", "from_env"), ("only_env", "env_val")]);

        let result = StrUtil::replace_variable_with_lookup(
            "${foo} $foobar ${only_env} ${blank} ${missing} ${enc:AbCd==} ${a.b}",
            |var| {
                if let Some(v) = override_props.get(var).filter(|s| !s.trim().is_empty()) {
                    return Some(v.clone());
                }
                env_map.get(var).map(|s| (*s).to_string())
            },
        );
        assert_eq!(
            result,
            "from_prop from_foobar env_val ${blank} ${missing} ${enc:AbCd==} ${a.b}"
        );

        // JSON unquoted number placeholder substitution.
        let mut num_props = HashMap::new();
        num_props.insert("rowCount".to_string(), "42".to_string());
        let cfg = Configuration::from_json_with_props(r#"{"count": ${rowCount}}"#, &num_props)?;
        assert_eq!(cfg.get_int("count")?, Some(42));
        Ok(())
    }

    #[test]
    fn test_sensitive_masking() -> Result<()> {
        let mut cfg = Configuration::from_json(
            r#"{
                "job": {
                    "setting": {
                        "password": "setting-not-masked"
                    },
                    "content": {
                        "reader": {
                            "name": "mysqlreader",
                            "parameter": {
                                "password": "secret",
                                "jdbcPassword": "secret2",
                                "PASSWORD": "secret3",
                                "accessKey": "ak123",
                                "secretAccessKey": "sak456",
                                "token": "tok1",
                                "auth_token": "tok2",
                                "passwordFile": "/etc/pw",
                                "accessKeyId": "id123",
                                "tokenEndpoint": "/oauth/token",
                                "numericPassword": 123456,
                                "tokens": ["arr_tok_not_masked"],
                                "servers": [
                                    {"apiToken": "nested_tok"}
                                ]
                            }
                        },
                        "writer": {
                            "name": "streamwriter",
                            "parameter": {}
                        }
                    }
                }
            }"#,
        )?;

        let masked_pretty = filter_job_configuration(&cfg)?;
        let masked = Configuration::from_json(&masked_pretty)?;

        // Masked string leaves inside job.content:
        assert_eq!(
            masked.get_string("content.reader.parameter.password")?,
            Some("*****".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.jdbcPassword")?,
            Some("*****".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.PASSWORD")?,
            Some("*****".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.accessKey")?,
            Some("*****".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.secretAccessKey")?,
            Some("*****".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.token")?,
            Some("*****".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.auth_token")?,
            Some("*****".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.servers[0].apiToken")?,
            Some("*****".to_string())
        );

        // Non-matching suffixes, non-strings, array-of-strings, and job.setting stay intact:
        assert_eq!(
            masked.get_string("setting.password")?,
            Some("setting-not-masked".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.passwordFile")?,
            Some("/etc/pw".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.accessKeyId")?,
            Some("id123".to_string())
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.tokenEndpoint")?,
            Some("/oauth/token".to_string())
        );
        assert_eq!(
            masked.get_int("content.reader.parameter.numericPassword")?,
            Some(123_456)
        );
        assert_eq!(
            masked.get_string("content.reader.parameter.tokens[0]")?,
            Some("arr_tok_not_masked".to_string())
        );

        // Original cfg was not mutated by filter_job_configuration.
        assert_eq!(
            cfg.get_string("job.content.reader.parameter.password")?,
            Some("secret".to_string())
        );

        // Direct in-place filter_sensitive_configuration mutates cfg.
        filter_sensitive_configuration(&mut cfg)?;
        assert_eq!(
            cfg.get_string("job.content.reader.parameter.password")?,
            Some("*****".to_string())
        );
        Ok(())
    }

    #[test]
    fn test_config_parser_core_legacy_upgrade_and_plugins() -> Result<()> {
        let core = ConfigParser::default_core_config()?;
        assert_eq!(
            core.get_string("common.column.timeZone")?,
            Some("PRC".to_string())
        );
        assert_eq!(core.get_int("core.container.taskGroup.channel")?, Some(5));
        assert_eq!(
            core.get_long("core.transport.channel.byteCapacity")?,
            Some(67_108_864)
        );

        // Legacy array forms for job.content, reader connection/jdbcUrl, and writer connection.
        let legacy_job = r#"{
            "job": {
                "content": [
                    {
                        "reader": {
                            "name": "mysqlreader",
                            "parameter": {
                                "connection": [
                                    {"jdbcUrl": ["jdbc:mysql://localhost:3306/db"], "table": ["t1"]}
                                ]
                            }
                        },
                        "writer": {
                            "name": "streamwriter",
                            "parameter": {
                                "connection": [{"jdbcUrl": "jdbc:mysql://localhost:3306/out"}]
                            }
                        }
                    }
                ]
            },
            "core": {
                "container": {
                    "taskGroup": {
                        "channel": 9
                    }
                }
            }
        }"#;

        let mut provider = MapPluginProvider::new();
        provider.register(
            "mysqlreader",
            Configuration::from_json(r#"{"name":"mysqlreader","class":"MysqlReader"}"#)?,
        );
        provider.register(
            "streamwriter",
            Configuration::from_json(r#"{"name":"streamwriter","class":"StreamWriter"}"#)?,
        );

        let merged = ConfigParser::parse_from_str(
            legacy_job,
            false,
            &HashMap::new(),
            None,
            Some(&provider),
        )?;

        // Job overrides core.json.
        assert_eq!(merged.get_int("core.container.taskGroup.channel")?, Some(9));
        // Core defaults fill missing keys.
        assert_eq!(
            merged.get_int("core.transport.channel.capacity")?,
            Some(512)
        );
        // Legacy arrays normalized.
        assert_eq!(
            merged.get_string("job.content.reader.parameter.connection.jdbcUrl")?,
            Some("jdbc:mysql://localhost:3306/db".to_string())
        );
        assert_eq!(
            merged.get_string("job.content.writer.parameter.connection.jdbcUrl")?,
            Some("jdbc:mysql://localhost:3306/out".to_string())
        );
        // Plugin configs merged under plugin.<reader|writer>.<name>.
        assert_eq!(
            merged.get_string("plugin.reader.mysqlreader.class")?,
            Some("MysqlReader".to_string())
        );
        assert_eq!(
            merged.get_string("plugin.writer.streamwriter.class")?,
            Some("StreamWriter".to_string())
        );

        ConfigurationValidate::do_validate(&merged)?;

        // Missing plugin yields exact PluginInitError message.
        let empty_provider = MapPluginProvider::new();
        let err = ConfigParser::parse_from_str(
            legacy_job,
            false,
            &HashMap::new(),
            None,
            Some(&empty_provider),
        );
        assert!(matches!(
            err,
            Err(e) if e.code() == ErrorCode::PluginInitError
                && e.message() == "The plugin 'mysqlreader' has not installed yet"
        ));

        // DirPluginProvider reads plugin/<type>/<name>/plugin.json.
        let dir = TempDir::new().map_err(|e| ConfigError::runtime(e.to_string()))?;
        let reader_dir = dir.path().join("reader").join("streamreader");
        let writer_dir = dir.path().join("writer").join("streamwriter");
        fs::create_dir_all(&reader_dir).map_err(|e| ConfigError::runtime(e.to_string()))?;
        fs::create_dir_all(&writer_dir).map_err(|e| ConfigError::runtime(e.to_string()))?;
        fs::write(
            reader_dir.join("plugin.json"),
            r#"{"name":"streamreader","class":"StreamReader"}"#,
        )
        .map_err(|e| ConfigError::runtime(e.to_string()))?;
        fs::write(
            writer_dir.join("plugin.json"),
            r#"{"name":"streamwriter","class":"StreamWriter"}"#,
        )
        .map_err(|e| ConfigError::runtime(e.to_string()))?;

        let dir_provider = DirPluginProvider::new(dir.path());
        let plugin_conf = ConfigParser::parse_plugin_config(
            &["streamreader".to_string(), "streamwriter".to_string()],
            &dir_provider,
        )?;
        assert_eq!(
            plugin_conf.get_string("plugin.reader.streamreader.path")?,
            Some(reader_dir.to_string_lossy().into_owned())
        );

        // Missing required writer path fails validate_job.
        let missing_writer =
            r#"{"job":{"content":{"reader":{"name":"streamreader","parameter":{}}}}}"#;
        assert!(matches!(
            ConfigParser::parse_from_str(missing_writer, false, &HashMap::new(), None, None),
            Err(e) if e.code() == ErrorCode::RequiredValue
                && e.message() == "The configuration item 'job.content.writer' is required"
        ));
        Ok(())
    }

    #[test]
    fn test_encrypt_util_deterministic_roundtrip() -> Result<()> {
        let plain = "s3cr3t!Passw0rd#你好";
        let enc1 = EncryptUtil::encrypt(plain)?;
        let enc2 = EncryptUtil::encrypt(plain)?;
        assert_eq!(enc1, enc2);
        assert_ne!(enc1, plain);
        assert_eq!(EncryptUtil::decrypt(&enc1)?, plain);

        // Empty string round-trip.
        let empty_enc = EncryptUtil::encrypt("")?;
        assert_eq!(EncryptUtil::decrypt(&empty_enc)?, "");

        // Wrapped ${enc:...} helper.
        let wrapped = EncryptUtil::wrap_encrypted("my_pw")?;
        assert!(wrapped.starts_with("${enc:") && wrapped.ends_with('}'));
        assert_eq!(EncryptUtil::decrypt_if_wrapped(&wrapped)?, "my_pw");
        assert_eq!(EncryptUtil::decrypt_if_wrapped("plain_pw")?, "plain_pw");

        // Invalid Base64 & corrupted ciphertext fail cleanly.
        assert!(matches!(
            EncryptUtil::decrypt("!!!not-base64!!!"),
            Err(e) if e.code() == ErrorCode::IllegalValue
        ));
        assert!(matches!(
            EncryptUtil::decrypt("AAAA"),
            Err(e) if e.code() == ErrorCode::RuntimeError
        ));
        Ok(())
    }

    #[test]
    fn test_str_util_stringify_and_compress_middle() -> Result<()> {
        assert_eq!(StrUtil::stringify(512), "512B");
        assert_eq!(StrUtil::stringify(1024), "1.00KB");
        assert_eq!(StrUtil::stringify(1536), "1.50KB");
        assert_eq!(StrUtil::stringify(1024 * 1024), "1.00MB");
        assert_eq!(StrUtil::stringify(1024 * 1024 * 1024), "1.00GB");
        assert_eq!(StrUtil::stringify(1024_i64.pow(4)), "1.00TB");

        assert_eq!(StrUtil::compress_middle("abcdefghij", 3, 2)?, "abc...ij");
        assert_eq!(StrUtil::compress_middle("short", 3, 3)?, "short");
        assert!(StrUtil::compress_middle("abc", 0, 1).is_err());
        assert!(StrUtil::compress_middle("abc", 1, 0).is_err());
        Ok(())
    }
}
