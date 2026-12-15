use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use reqwest::{Client, Method, RequestBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::Placement;

pub struct Kubernetes {
    pub http: Client,
    pub endpoint: String,
    pub token: PathBuf,
    pub audience: String,
}

impl Kubernetes {
    pub fn in_cluster(environment: &str) -> Result<Self> {
        let mount = PathBuf::from("/var/run/secrets/kubernetes.io/serviceaccount");
        let ca = reqwest::Certificate::from_pem(&std::fs::read(mount.join("ca.crt"))?)?;
        Ok(Self {
            http: Client::builder()
                .no_proxy()
                .add_root_certificate(ca)
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()?,
            endpoint: "https://kubernetes.default.svc".into(),
            token: mount.join("token"),
            audience: format!("walshadow-tenant-api.{environment}"),
        })
    }

    async fn request(&self, method: Method, path: &str) -> Result<RequestBuilder> {
        let token = tokio::fs::read_to_string(&self.token).await?;
        Ok(self
            .http
            .request(method, format!("{}{path}", self.endpoint))
            .bearer_auth(token.trim()))
    }

    pub async fn authenticate(&self, token: &str) -> Result<Option<String>> {
        let response: Value = self
            .request(Method::POST, "/apis/authentication.k8s.io/v1/tokenreviews")
            .await?
            .json(
                &json!({"apiVersion":"authentication.k8s.io/v1","kind":"TokenReview",
                          "spec":{"token":token,"audiences":[self.audience]}}),
            )
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let status = &response["status"];
        if status["authenticated"] != true
            || !status["audiences"]
                .as_array()
                .is_some_and(|values| values.iter().any(|v| v == &self.audience))
        {
            return Ok(None);
        }
        Ok(status["user"]["username"].as_str().map(str::to_owned))
    }

    async fn external_secret(&self, p: &Placement<'_>, method: Method) -> Result<RequestBuilder> {
        self.request(
            method,
            &format!(
                "/apis/external-secrets.io/v1/namespaces/{}/externalsecrets/{}",
                p.release.namespace, p.source.external_secret
            ),
        )
        .await
    }

    pub async fn refresh(&self, p: &Placement<'_>) -> Result<()> {
        let sync = uuid::Uuid::new_v4();
        self.external_secret(p, Method::PATCH)
            .await?
            .header("Content-Type", "application/merge-patch+json")
            .json(&json!({"metadata": {"annotations": {"force-sync": sync}}}))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    pub async fn refreshed(&self, p: &Placement<'_>, after: i64, now: i64) -> Result<bool> {
        let response: Value = self
            .external_secret(p, Method::GET)
            .await?
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let meta = &response["metadata"];
        let spec = &response["spec"];
        let prefix = p.key_prefix();
        let source = &spec["dataFrom"][0];
        let rewrite = &source["rewrite"][0]["regexp"];
        ensure!(
            meta["name"] == p.source.external_secret
                && meta["labels"]["app.kubernetes.io/instance"] == p.release.release
                && source["find"]["path"] == prefix
                && source["find"]["name"]["regexp"]
                    == format!("^{prefix}[a-z0-9_-]{{1,63}}/snowflake-key$")
                && rewrite["source"] == format!("^{prefix}([a-z0-9_-]{{1,63}})/snowflake-key$")
                && rewrite["target"] == "${1}.p8"
                && spec["target"]["name"]
                    .as_str()
                    .is_none_or(|s| s == p.source.external_secret),
            "wrong tenant key ExternalSecret"
        );
        let status = &response["status"];
        let ready = status["conditions"].as_array().is_some_and(|v| {
            v.iter()
                .any(|c| c["type"] == "Ready" && c["status"] == "True")
        });
        let refreshed = status["refreshTime"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.timestamp());
        Ok(ready && refreshed.is_some_and(|t| t > after && t <= now))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Priming,
    Active,
    Pending,
    Detached,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    pub phase: Phase,
    pub sampled_at: i64,
    pub lag_bytes: Option<u64>,
    pub backfill_copy_rows: Option<u64>,
    pub freshness_seconds: Option<f64>,
    pub reason: Option<String>,
}

#[derive(Deserialize)]
struct Series {
    metric: BTreeMap<String, String>,
    values: Vec<(f64, String)>,
}

pub const FRESH: i64 = 90;

pub fn prometheus_client(credentials: &std::path::Path) -> Result<Client> {
    let mut client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10));
    let ca = credentials.join("prometheus-ca.crt");
    if ca.try_exists()? {
        let roots = reqwest::Certificate::from_pem_bundle(&std::fs::read(ca)?)?;
        ensure!(!roots.is_empty(), "empty Prometheus CA bundle");
        for root in roots {
            client = client.add_root_certificate(root);
        }
    }
    Ok(client.build()?)
}

pub async fn observe(
    http: &Client,
    p: &Placement<'_>,
    now: i64,
    revision: Option<&str>,
) -> Result<Option<Observation>> {
    let url = format!(
        "{}/api/v1/query",
        p.cfg.inventory.prometheus_url.trim_end_matches('/')
    );
    let query = format!(
        r#"{{__name__=~"walshadow_tenant_(info|registry_applied|lag_bytes|backfill_copy_rows|detach_reason)|heartbeat_freshness_seconds",namespace="{}",walshadow_release="{}",tenant="{}"}}[{FRESH}s]"#,
        p.release.namespace, p.release.release, p.id
    );
    let request = http.get(url).query(&[("query", query)]);
    let token = p.cfg.credentials.join("prometheus-token");
    let request = if tokio::fs::try_exists(&token).await? {
        let bearer = tokio::fs::read_to_string(token).await?;
        let bearer = bearer.trim();
        ensure!(
            !bearer.is_empty() && !bearer.contains(char::is_whitespace),
            "invalid Prometheus token"
        );
        request.bearer_auth(bearer)
    } else {
        request
    };
    let response: Value = request.send().await?.error_for_status()?.json().await?;
    ensure!(
        response["status"] == "success"
            && response["data"]["resultType"] == "matrix"
            && response.get("warnings").is_none(),
        "metrics unavailable"
    );
    let series: Vec<Series> = serde_json::from_value(response["data"]["result"].clone())?;
    observation(series, p, now, revision)
}

fn observation(
    series: Vec<Series>,
    p: &Placement<'_>,
    now: i64,
    revision: Option<&str>,
) -> Result<Option<Observation>> {
    let mut samples: BTreeMap<&str, (f64, f64, &BTreeMap<String, String>)> = BTreeMap::new();
    for series in &series {
        let labels = &series.metric;
        ensure!(
            labels.get("namespace") == Some(&p.release.namespace)
                && labels.get("walshadow_release") == Some(&p.release.release)
                && labels.get("tenant").map(String::as_str) == Some(p.id),
            "wrong metric scope"
        );
        let name = labels.get("__name__").context("unnamed metric")?.as_str();
        let Some((time, raw)) = series.values.last() else {
            continue;
        };
        if *time < (now - FRESH) as f64 || *time >= (now + 1) as f64 {
            continue;
        }
        let value: f64 = raw.parse()?;
        if !value.is_finite() || value < 0.0 {
            continue;
        }
        if matches!(
            name,
            "walshadow_tenant_info" | "walshadow_tenant_detach_reason"
        ) && value != 1.0
        {
            continue;
        }
        if name == "walshadow_tenant_info" {
            ensure!(
                labels.get("dbname").map(String::as_str) == Some(p.dbname)
                    && labels.get("destination").is_none_or(|s| s == "snowflake"),
                "wrong database or destination"
            );
        }
        if let Some((last, _, previous)) = samples.get(name) {
            ensure!(
                previous.get("instance") == labels.get("instance")
                    && previous.get("pod") == labels.get("pod"),
                "ambiguous release"
            );
            ensure!(time != last, "ambiguous metrics");
            if last > time {
                continue;
            }
        }
        samples.insert(name, (*time, value, labels));
    }
    let Some((at, _, info)) = samples.get("walshadow_tenant_info") else {
        return Ok(None);
    };
    let phase = serde_json::from_value(json!(info.get("phase")))?;
    let same_scrape = |time: &f64, m: &BTreeMap<String, String>| {
        time == at
            && ["instance", "pod"]
                .iter()
                .any(|k| info.get(*k).is_some_and(|s| !s.is_empty()))
            && m.get("instance") == info.get("instance")
            && m.get("pod") == info.get("pod")
    };
    if phase != Phase::Pending
        && !samples
            .get("walshadow_tenant_registry_applied")
            .is_some_and(|(time, value, labels)| {
                *value == 1.0
                    && same_scrape(time, labels)
                    && labels.get("registry_schema") == Some(&p.source.registry_schema)
                    && revision
                        .is_some_and(|rev| labels.get("revision").is_some_and(|value| value == rev))
            })
    {
        return Ok(None);
    }
    let reason = samples
        .get("walshadow_tenant_detach_reason")
        .filter(|(when, _, m)| phase == Phase::Detached && same_scrape(when, m))
        .and_then(|(_, _, m)| m.get("reason"))
        .filter(|s| {
            matches!(
                s.as_str(),
                "stall" | "lag" | "error" | "open" | "attach" | "operator"
            )
        })
        .cloned();
    let number = |key| {
        samples
            .get(key)
            .filter(|(time, _, m)| key == "heartbeat_freshness_seconds" || same_scrape(time, m))
            .map(|(_, v, _)| *v)
    };
    Ok(Some(Observation {
        sampled_at: *at as i64,
        phase,
        reason,
        lag_bytes: number("walshadow_tenant_lag_bytes").map(|v| v as u64),
        backfill_copy_rows: number("walshadow_tenant_backfill_copy_rows").map(|v| v as u64),
        freshness_seconds: number("heartbeat_freshness_seconds"),
    }))
}
