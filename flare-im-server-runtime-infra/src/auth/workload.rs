//! Application- and operation-scoped workload tickets for control-plane gRPC.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use tonic::{Request, Status};

use super::{TOKEN_USE_CONTROL, TokenService};

const MAX_TICKET_BYTES: usize = 8192;
const MAX_TICKET_TTL: usize = 60;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkloadGrant {
    pub subject: String,
    pub audience: String,
    pub operations: HashSet<String>,
    pub apps: HashSet<String>,
    #[serde(default)]
    pub deployment_scope: bool,
}

pub struct WorkloadIssuer {
    pub issuer: String,
    pub public_key: String,
    pub grants: Vec<WorkloadGrant>,
}

struct IssuerEntry {
    verifier: TokenService,
    grants: Vec<WorkloadGrant>,
}

#[derive(Clone)]
pub struct WorkloadRegistry(Arc<HashMap<String, IssuerEntry>>);

#[derive(Debug, PartialEq, Eq)]
pub struct VerifiedWorkload {
    pub subject: String,
    pub app_id: String,
}

impl WorkloadRegistry {
    pub fn new(entries: impl IntoIterator<Item = WorkloadIssuer>) -> Result<Self> {
        let mut issuers = HashMap::new();
        for entry in entries {
            ensure!(
                !entry.issuer.is_empty() && !issuers.contains_key(&entry.issuer),
                "empty or duplicate control ticket issuer"
            );
            ensure!(
                !entry.grants.is_empty(),
                "control ticket issuer grants are required"
            );
            for grant in &entry.grants {
                ensure!(
                    !grant.subject.is_empty()
                        && !grant.audience.is_empty()
                        && !grant.operations.is_empty()
                        && (grant.deployment_scope || !grant.apps.is_empty()),
                    "incomplete control ticket grant"
                );
                ensure!(
                    !grant.apps.contains("*") || grant.apps.len() == 1,
                    "wildcard application must stand alone"
                );
                ensure!(
                    !grant.operations.iter().any(|op| op.is_empty() || op == "*"),
                    "control ticket grant requires explicit operation names"
                );
            }
            let verifier = TokenService::from_ed25519_public_key(&entry.public_key, &entry.issuer)?;
            issuers.insert(
                entry.issuer,
                IssuerEntry {
                    verifier,
                    grants: entry.grants,
                },
            );
        }
        ensure!(
            !issuers.is_empty(),
            "control ticket issuer registry is empty"
        );
        Ok(Self(Arc::new(issuers)))
    }

    pub fn verify_grpc<T>(
        &self,
        request: &Request<T>,
        audience: &str,
        operation: &str,
    ) -> Result<VerifiedWorkload, Status> {
        let mut headers = request.metadata().get_all("authorization").iter();
        let value = headers
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token)
            .ok_or_else(invalid_ticket)?;
        if headers.next().is_some() {
            return Err(invalid_ticket());
        }
        self.verify(value, audience, operation)
    }

    pub fn verify(
        &self,
        token: &str,
        audience: &str,
        operation: &str,
    ) -> Result<VerifiedWorkload, Status> {
        if token.is_empty()
            || token.len() > MAX_TICKET_BYTES
            || token.chars().any(char::is_whitespace)
        {
            return Err(invalid_ticket());
        }
        let name = issuer_selector(token)?;
        let registry = self.0.get(&name).ok_or_else(invalid_ticket)?;
        let claims = registry
            .verifier
            .validate_ed25519_with_use(token, TOKEN_USE_CONTROL, audience)
            .map_err(|_| invalid_ticket())?;
        if claims.exp - claims.iat > MAX_TICKET_TTL {
            return Err(invalid_ticket());
        }
        let app = claims
            .app_id
            .filter(|app| !app.is_empty())
            .ok_or_else(invalid_ticket)?;
        if !registry
            .grants
            .iter()
            .any(|grant| grant.subject == claims.sub)
        {
            return Err(invalid_ticket());
        }
        let permitted = registry.grants.iter().any(|grant| {
            grant.subject == claims.sub
                && grant.audience == audience
                && grant.operations.contains(operation)
                && if app == "*" {
                    grant.deployment_scope
                } else {
                    grant.apps.contains("*") || grant.apps.contains(&app)
                }
        });
        if !permitted {
            return Err(Status::permission_denied(
                "control ticket grant does not authorize this request",
            ));
        }
        Ok(VerifiedWorkload {
            subject: claims.sub,
            app_id: app,
        })
    }
}

fn issuer_selector(token: &str) -> Result<String, Status> {
    #[derive(Deserialize)]
    struct Selector {
        iss: String,
    }

    let encoded = token.split('.').nth(1).ok_or_else(invalid_ticket)?;
    let claims = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| invalid_ticket())?;
    // Only chooses a configured verifier. Its verification pins this same issuer.
    Ok(serde_json::from_slice::<Selector>(&claims)
        .map_err(|_| invalid_ticket())?
        .iss)
}

fn invalid_ticket() -> Status {
    Status::unauthenticated("invalid control ticket")
}
