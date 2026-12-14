//! The part of the Kubernetes API that oap-backup uses, in memory.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use http::{Method, Request, Response, StatusCode};
use http_body_util::BodyExt;
use k8s_openapi::api::core::v1::{Event, Pod, PodStatus, Secret};
use kube::client::Body;
use kube::{Client, ResourceExt};
use serde_json::{Value, json};

type Change = Box<dyn Fn(&mut Pod) + Send>;

#[derive(Default)]
pub struct Cluster {
    /// By `<namespace>/<name>`.
    pub pods: BTreeMap<String, Pod>,
    pub secrets: Vec<Secret>,
    pub events: Vec<Event>,
    /// All requests: method, path, body.
    pub requests: Vec<(Method, String, Value)>,
    /// What the kubelet does with a new pod.
    pub on_create: Option<Change>,
    /// Changes a pod whenever it is read by name.
    pub on_get: Option<Change>,
    /// The answer to requests for this path.
    pub fail: Option<(String, StatusCode, &'static str)>,
}

#[derive(Clone, Default)]
pub struct FakeKube(Arc<Mutex<Cluster>>);

fn status(code: StatusCode, message: &str) -> (StatusCode, Value) {
    let reason = code.canonical_reason().unwrap_or_default().replace(' ', "");
    let state = if code.is_success() {
        "Success"
    } else {
        "Failure"
    };
    let body = json!({
        "kind": "Status", "apiVersion": "v1", "metadata": {}, "status": state, "message": message, "reason": reason,
        "code": code.as_u16(),
    });
    (code, body)
}

fn list<T: serde::Serialize>(kind: &str, items: Vec<T>) -> (StatusCode, Value) {
    (
        StatusCode::OK,
        json!({"kind": kind, "apiVersion": "v1", "metadata": {}, "items": items}),
    )
}

impl FakeKube {
    pub fn new(pods: impl IntoIterator<Item = Pod>) -> FakeKube {
        let fake = FakeKube::default();
        for pod in pods {
            fake.put(pod);
        }
        fake
    }

    pub fn lock(&self) -> MutexGuard<'_, Cluster> {
        self.0.lock().unwrap()
    }

    pub fn put(&self, pod: Pod) {
        self.lock().pods.insert(
            format!("{}/{}", pod.namespace().unwrap(), pod.name_any()),
            pod,
        );
    }

    pub fn remove(&self, key: &str) {
        self.lock().pods.remove(key);
    }

    /// Every new pod gets the UID uid-1 and this status.
    pub fn set_status(&self, status: PodStatus) {
        self.lock().on_create = Some(Box::new(move |pod| {
            pod.metadata.uid = Some("uid-1".into());
            pod.status = Some(status.clone());
        }));
    }

    pub fn client(&self) -> Client {
        let fake = self.clone();
        let service = tower::service_fn(move |request: Request<Body>| {
            let fake = fake.clone();
            async move {
                let (parts, body) = request.into_parts();
                let body = body.collect().await?.to_bytes();
                let (code, body) = fake.answer(parts.method, &parts.uri, &body);
                let body = match body {
                    Value::String(log) => log,
                    body => body.to_string(),
                };
                let response = Response::builder()
                    .status(code)
                    .body(Body::from(body.into_bytes()))
                    .unwrap();
                Ok::<_, kube::Error>(response)
            }
        });
        Client::new(service, "default")
    }

    fn answer(&self, method: Method, uri: &http::Uri, body: &[u8]) -> (StatusCode, Value) {
        let mut cluster = self.lock();
        let cluster = &mut *cluster;
        let (path, query) = (uri.path().to_string(), uri.query().unwrap_or_default());
        let body: Value = serde_json::from_slice(body).unwrap_or_default();
        cluster
            .requests
            .push((method.clone(), path.clone(), body.clone()));
        if let Some((_, code, message)) = cluster
            .fail
            .as_ref()
            .filter(|(failing, ..)| *failing == path)
        {
            return status(*code, message);
        }
        let path: Vec<&str> = path.trim_start_matches("/api/v1/").split('/').collect();
        match (method.as_str(), path.as_slice()) {
            ("GET", ["pods"]) => {
                let helpers = query.contains("labelSelector");
                let pods = cluster
                    .pods
                    .values()
                    .filter(|p| !helpers || !p.labels().is_empty());
                list("PodList", pods.collect())
            }
            ("GET", ["namespaces", namespace, "pods"]) => {
                let pods = cluster
                    .pods
                    .values()
                    .filter(|p| p.namespace().as_deref() == Some(*namespace));
                list("PodList", pods.collect())
            }
            ("GET", ["namespaces", _, "events"]) => list("EventList", cluster.events.clone()),
            ("POST", ["namespaces", _, "secrets"]) => {
                cluster
                    .secrets
                    .push(serde_json::from_value(body.clone()).unwrap());
                (StatusCode::CREATED, body)
            }
            ("POST", ["namespaces", namespace, "pods"]) => {
                let mut pod: Pod = serde_json::from_value(body).unwrap();
                if let Some(change) = &cluster.on_create {
                    change(&mut pod);
                }
                cluster
                    .pods
                    .insert(format!("{namespace}/{}", pod.name_any()), pod.clone());
                (StatusCode::CREATED, serde_json::to_value(pod).unwrap())
            }
            ("GET", ["namespaces", _, "pods", _, "log"]) => {
                (StatusCode::OK, "a line of the log\r\n\n".into())
            }
            (_, ["namespaces", namespace, "pods", name]) => {
                let key = format!("{namespace}/{name}");
                if method == Method::DELETE && cluster.pods.remove(&key).is_some() {
                    return status(StatusCode::OK, "");
                }
                match cluster.pods.get(&key).cloned() {
                    Some(mut pod) => {
                        if let Some(change) = &cluster.on_get {
                            change(&mut pod);
                        }
                        (StatusCode::OK, serde_json::to_value(pod).unwrap())
                    }
                    None => status(StatusCode::NOT_FOUND, &format!("pods {name:?} not found")),
                }
            }
            _ => status(StatusCode::METHOD_NOT_ALLOWED, "not part of the fake"),
        }
    }
}
