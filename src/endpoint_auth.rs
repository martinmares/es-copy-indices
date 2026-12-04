use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct AuthConfig {
    pub(crate) username: Option<String>,
    pub(crate) password: Option<String>,
    pub(crate) username_file: Option<String>,
    pub(crate) password_file: Option<String>,
    pub(crate) username_env_name: Option<String>,
    pub(crate) password_env_name: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct Credentials {
    pub(crate) username: String,
    pub(crate) password: Option<String>,
}

pub(crate) fn resolve(
    auth: Option<&AuthConfig>,
    auth_file: Option<&str>,
    config_path: &Path,
) -> Result<Option<Credentials>, String> {
    match (auth, auth_file) {
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err("choose either inline auth settings or auth_file".to_string()),
        (None, Some(file)) => {
            let content = read_file(config_path, file, "auth_file")?;
            toml::from_str(&content).map(Some).map_err(|_| {
                format!(
                    "invalid auth_file {file:?}: expected TOML with username and optional password"
                )
            })
        }
        (Some(auth), None) => {
            let username = resolve_value(
                "username",
                auth.username.as_deref(),
                auth.username_file.as_deref(),
                auth.username_env_name.as_deref(),
                config_path,
            )?
            .ok_or_else(|| "missing username, username_file or username_env_name".to_string())?;
            let password = resolve_value(
                "password",
                auth.password.as_deref(),
                auth.password_file.as_deref(),
                auth.password_env_name.as_deref(),
                config_path,
            )?;
            Ok(Some(Credentials { username, password }))
        }
    }
}

impl AuthConfig {
    pub(crate) fn env_names(&self) -> impl Iterator<Item = &str> {
        [
            self.username_env_name.as_deref(),
            self.password_env_name.as_deref(),
        ]
        .into_iter()
        .flatten()
    }
}

pub(crate) fn absolute_file(config_path: &Path, file: &str) -> Result<String, String> {
    let path = file_path(config_path, file);
    std::path::absolute(&path)
        .map_err(|err| format!("cannot make {path:?} absolute: {err}"))?
        .into_os_string()
        .into_string()
        .map_err(|path| format!("credential file path {path:?} is not valid UTF-8"))
}

fn file_path(config_path: &Path, file: &str) -> std::path::PathBuf {
    config_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(file)
}

fn read_file(config_path: &Path, file: &str, field: &str) -> Result<String, String> {
    let path = file_path(config_path, file);
    std::fs::read_to_string(&path).map_err(|err| format!("cannot read {field} {path:?}: {err}"))
}

fn resolve_value(
    field: &str,
    value: Option<&str>,
    file: Option<&str>,
    env_name: Option<&str>,
    config_path: &Path,
) -> Result<Option<String>, String> {
    match (value, file, env_name) {
        (None, None, None) => Ok(None),
        (Some(value), None, None) => Ok(Some(value.to_owned())),
        (None, Some(file), None) => {
            let content = read_file(config_path, file, &format!("{field}_file"))?;
            let value = content
                .strip_suffix("\r\n")
                .or_else(|| content.strip_suffix('\n'))
                .unwrap_or(&content);
            Ok(Some(value.to_owned()))
        }
        (None, None, Some(name)) => std::env::var(name).map(Some).map_err(|_| {
            format!("{field}_env_name references a missing or invalid variable {name:?}")
        }),
        _ => Err(format!(
            "choose only one of {field}, {field}_file or {field}_env_name"
        )),
    }
}
