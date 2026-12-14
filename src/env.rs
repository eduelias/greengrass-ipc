//! Discovery of the Greengrass IPC connection parameters from the environment.
//!
//! When the nucleus launches a component, it injects two environment variables into the process:
//!
//! - `AWS_GG_NUCLEUS_DOMAIN_SOCKET_FILEPATH_FOR_COMPONENT` — the path of the Unix domain socket the
//!   nucleus's IPC server listens on.
//! - `SVCUID` — the per-component authentication token, sent in the `Connect` handshake so the
//!   nucleus can identify and authorize this component.

use crate::error::{Error, Result};
use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

/// Environment variable holding the IPC socket path.
pub const SOCKET_PATH_ENV: &str = "AWS_GG_NUCLEUS_DOMAIN_SOCKET_FILEPATH_FOR_COMPONENT";

/// Environment variable holding the component auth token.
pub const AUTH_TOKEN_ENV: &str = "SVCUID";

/// The connection parameters needed to reach and authenticate with the nucleus IPC server.
///
/// [`fmt::Debug`] redacts `auth_token` so logging an `IpcEnv` never leaks the component's `SVCUID`.
#[derive(Clone, PartialEq, Eq)]
pub struct IpcEnv {
    /// Path to the nucleus IPC Unix domain socket.
    pub socket_path: PathBuf,
    /// The `SVCUID` auth token for this component.
    pub auth_token: String,
}

impl fmt::Debug for IpcEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IpcEnv")
            .field("socket_path", &self.socket_path)
            .field("auth_token", &"[REDACTED]")
            .finish()
    }
}

impl IpcEnv {
    /// Reads [`IpcEnv`] from the process environment.
    ///
    /// Returns [`Error::NotUnderGreengrass`] if either required variable is missing or empty, which
    /// lets a caller detect "not running under Greengrass" and fall back gracefully.
    pub fn from_env() -> Result<Self> {
        Self::from_vars(
            std::env::var_os(SOCKET_PATH_ENV),
            std::env::var(AUTH_TOKEN_ENV).ok(),
        )
    }

    fn from_vars(socket_path: Option<OsString>, auth_token: Option<String>) -> Result<Self> {
        let socket_path = socket_path
            .filter(|p| !p.is_empty())
            .ok_or(Error::NotUnderGreengrass(SOCKET_PATH_ENV))?;
        let auth_token = auth_token
            .filter(|t| !t.is_empty())
            .ok_or(Error::NotUnderGreengrass(AUTH_TOKEN_ENV))?;

        Ok(Self {
            socket_path: PathBuf::from(socket_path),
            auth_token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_auth_token() {
        let env = IpcEnv {
            socket_path: PathBuf::from("/tmp/ipc.sock"),
            auth_token: "super-secret-svcuid".into(),
        };
        let rendered = format!("{env:?}");
        assert!(rendered.contains("/tmp/ipc.sock"));
        assert!(rendered.contains("[REDACTED]"));
        assert!(!rendered.contains("super-secret-svcuid"));
    }

    #[test]
    fn from_vars_rejects_missing_or_empty_values() {
        assert!(matches!(
            IpcEnv::from_vars(None, Some("tok".into())),
            Err(Error::NotUnderGreengrass(SOCKET_PATH_ENV))
        ));
        assert!(matches!(
            IpcEnv::from_vars(Some(OsString::new()), Some("tok".into())),
            Err(Error::NotUnderGreengrass(SOCKET_PATH_ENV))
        ));
        assert!(matches!(
            IpcEnv::from_vars(Some(OsString::from("/tmp/s")), None),
            Err(Error::NotUnderGreengrass(AUTH_TOKEN_ENV))
        ));
        assert!(matches!(
            IpcEnv::from_vars(Some(OsString::from("/tmp/s")), Some(String::new())),
            Err(Error::NotUnderGreengrass(AUTH_TOKEN_ENV))
        ));
        let ok = IpcEnv::from_vars(Some(OsString::from("/tmp/s")), Some("tok".into())).unwrap();
        assert_eq!(ok.socket_path, PathBuf::from("/tmp/s"));
        assert_eq!(ok.auth_token, "tok");
    }
}
