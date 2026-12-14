//! Everything that oap-backup does in Kubernetes: the pods that make the backups.

mod helper;
mod sidecar;

use std::time::Duration;

use kube::config::KubeConfigOptions;
use kube::{Client, Config};

use crate::ctx::Ctx;
use crate::error::{Error, Result};

pub use helper::{
    HELPER_CONTAINER, Helpers, MANAGED_BY_LABEL, MANAGED_BY_VALUE, SA_TOKEN_MOUNT_PATH,
    build_helper_pod, helper_pod_name,
};
pub use sidecar::{
    BackupPods, PARTS_SCRIPT_DIR, SCRIPT_DIR, SCRIPT_FILE, Sidecars, UPLOAD_CONTAINER,
};

/// Connects with the service account of the pod, or for local development with a kubeconfig file (`$KUBECONFIG`,
/// `~/.kube/config`).
pub async fn client() -> Result<Client> {
    crate::tls::provider();
    let config = if std::env::var_os("KUBERNETES_SERVICE_HOST").is_some() {
        Config::incluster().map_err(|e| Error::chain(&e))?
    } else {
        Config::from_kubeconfig(&KubeConfigOptions::default())
            .await
            .map_err(|e| Error::chain(&e))?
    };
    Client::try_from(config).map_err(|e| Error::chain(&e))
}

/// Limits a request that does not stream, in case the connection is dead without anybody noticing.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Waits for the answer to a request, at most until ctx ends.
pub async fn request<T>(
    ctx: &Ctx,
    request: impl Future<Output = Result<T, kube::Error>>,
) -> Result<T, RequestError> {
    match ctx
        .run(tokio::time::timeout(REQUEST_TIMEOUT, request))
        .await
    {
        Ok(Ok(result)) => result.map_err(RequestError::from),
        Ok(Err(_)) => Err(Error::new("the Kubernetes API does not answer").into()),
        Err(e) => Err(e.into()),
    }
}

/// Why a request to the Kubernetes API failed.
#[derive(Clone, Debug)]
pub struct RequestError {
    pub error: Error,
    /// The object does not exist.
    pub not_found: bool,
    /// The role does not allow it.
    pub forbidden: bool,
}

impl From<Error> for RequestError {
    fn from(error: Error) -> RequestError {
        RequestError {
            error,
            not_found: false,
            forbidden: false,
        }
    }
}

impl From<RequestError> for Error {
    fn from(e: RequestError) -> Error {
        e.error
    }
}

impl From<kube::Error> for RequestError {
    fn from(e: kube::Error) -> RequestError {
        match e {
            kube::Error::Api(status) => {
                let text = match (status.message.as_str(), status.reason.as_str()) {
                    ("", "") => format!("the Kubernetes API answered with status {}", status.code),
                    ("", reason) => reason.into(),
                    (message, _) => message.into(),
                };
                RequestError {
                    error: Error::new(text),
                    not_found: status.is_not_found(),
                    forbidden: status.is_forbidden(),
                }
            }
            e => Error::chain(&e).into(),
        }
    }
}
