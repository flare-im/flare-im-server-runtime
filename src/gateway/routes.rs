mod gateway;
mod inspect;
pub mod passthrough;

pub use gateway::{AudienceConfig, Gateway};
pub use inspect::{INSPECT_SERVICE, InspectionConfig, inspection_channel};

use std::{collections::HashSet, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use flare_im_core_protocol_grpc::{
    flare::gateway::v1::{
        Route,
        route::{Audience, Auth, Kind, Requirement, Response, Scope},
    },
    google::api::{HttpRule, http_rule::Pattern},
};
use http::Method;
use percent_encoding::percent_decode_str;
use prost_reflect::{DescriptorPool, Kind as ProtoKind, MethodDescriptor, ReflectMessage};
use regex::Regex;
use sha2::{Digest, Sha256};

pub(crate) const HEALTH: &str = "/health";
pub(crate) const READINESS: &str = "/readyz";
pub(crate) const OPENAPI: &str = "/api-doc/openapi.json";
pub(crate) const METRICS: &str = "/metrics";

#[derive(Clone)]
pub struct Binding {
    pub method: Method,
    pub path: String,
    pub(crate) body: String,
    pub(crate) response_body: String,
    pub options: Route,
    pub rpc: MethodDescriptor,
    pub(crate) template: Template,
    pub(crate) permission: PermissionPattern,
}

impl Binding {
    pub fn rpc_path(&self) -> String {
        rpc_path(&self.rpc)
    }

    /// Resolve a declared permission against the validated HTTP captures.
    pub fn permission_for(&self, captures: &[(String, String)]) -> Option<String> {
        self.permission.resolve(|name| {
            captures
                .iter()
                .find(|(field, _)| field == name)
                .map(|(_, value)| value.clone())
        })
    }

    pub fn deadline(&self) -> Duration {
        Duration::from_millis(u64::from(self.options.timeout_ms))
    }
}

pub(crate) fn rpc_path(method: &MethodDescriptor) -> String {
    format!("/{}/{}", method.parent_service().full_name(), method.name())
}

#[derive(Clone)]
pub struct Routes {
    digest: [u8; 32],
    bindings: Vec<Binding>,
}

impl Routes {
    /// The configured digest comes from release metadata, independent of the descriptor bytes.
    pub fn load(descriptors: &[u8], expected_sha256: [u8; 32]) -> Result<Self> {
        ensure!(
            descriptor_digest(descriptors) == expected_sha256,
            "descriptor digest mismatch"
        );
        let pool = DescriptorPool::decode(descriptors)?;
        let route = pool
            .get_extension_by_name("flare.gateway.v1.route")
            .context("gateway option missing from descriptor set")?;
        let mut bindings = Vec::new();
        let mut seen = HashSet::new();
        for rpc in pool
            .services()
            .flat_map(|service| service.methods().collect::<Vec<_>>())
        {
            let options = rpc.options();
            let exposures = options.get_extension(&route);
            for exposure in exposures
                .as_list()
                .context("expected a list of route exposures")?
            {
                let mut policy: Route = exposure
                    .as_message()
                    .context("invalid route exposure")?
                    .transcode_to()?;
                let rule = policy.http.take().context("missing HTTP binding")?;
                ensure!(
                    rule.additional_bindings.is_empty(),
                    "use a separate route exposure for each HTTP binding"
                );
                validate_policy(&rpc, &policy)?;
                let binding = build_binding(rpc.clone(), policy, &rule)
                    .with_context(|| format!("invalid binding for {}", rpc.full_name()))?;
                ensure!(
                    seen.insert((
                        binding.options.audience,
                        binding.method.clone(),
                        binding.template.signature.clone()
                    )),
                    "duplicate HTTP binding {} {}",
                    binding.method,
                    binding.path
                );
                bindings.push(binding);
            }
        }
        bindings.sort_by(|a, b| {
            b.template
                .specificity
                .cmp(&a.template.specificity)
                .then_with(|| a.path.cmp(&b.path))
                .then_with(|| a.method.as_str().cmp(b.method.as_str()))
        });
        Ok(Self {
            digest: expected_sha256,
            bindings,
        })
    }

    pub(crate) fn validate_audiences(&self, audiences: &[Audience]) -> Result<()> {
        let mut paths = HashSet::new();
        for binding in self
            .bindings
            .iter()
            .filter(|binding| audiences.contains(&binding.options.audience()))
        {
            ensure!(
                paths.insert((&binding.method, binding.template.signature.as_str())),
                "ambiguous HTTP binding for selected audiences: {} {}",
                binding.method,
                binding.path
            );
        }
        Ok(())
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Select the gRPC services hosted by this gateway from its verified descriptor set.
    pub fn for_services(mut self, service_names: &[&str]) -> Self {
        self.bindings
            .retain(|binding| service_names.contains(&binding.rpc.parent_service().full_name()));
        self
    }

    /// Apply deployment ceilings without broadening the limits declared by any route.
    pub fn with_limits(mut self, max_body_bytes: usize, max_timeout: Option<Duration>) -> Self {
        let max_body_bytes = u32::try_from(max_body_bytes).unwrap_or(u32::MAX);
        let timeout_ms =
            max_timeout.map(|timeout| u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX));
        for binding in &mut self.bindings {
            binding.options.max_body_bytes = binding.options.max_body_bytes.min(max_body_bytes);
            if let Some(timeout_ms) = timeout_ms {
                binding.options.timeout_ms = binding.options.timeout_ms.min(timeout_ms);
            }
        }
        self
    }

    pub fn bindings(&self) -> &[Binding] {
        &self.bindings
    }

    pub fn find(
        &self,
        audiences: &[Audience],
        method: &Method,
        path: &str,
    ) -> Option<(&Binding, Vec<(String, String)>)> {
        self.bindings.iter().find_map(|binding| {
            if binding.method != method || !audiences.contains(&binding.options.audience()) {
                return None;
            }
            binding
                .template
                .bind(path, binding.options.audience())
                .map(|params| (binding, params))
        })
    }
}

pub fn descriptor_digest(descriptors: &[u8]) -> [u8; 32] {
    Sha256::digest(descriptors).into()
}

fn validate_policy(rpc: &MethodDescriptor, policy: &Route) -> Result<()> {
    ensure!(
        Audience::try_from(policy.audience)? != Audience::Unspecified,
        "audience is required"
    );
    ensure!(
        Auth::try_from(policy.auth)? != Auth::Unspecified,
        "auth is required"
    );
    ensure!(
        Scope::try_from(policy.scope)? != Scope::Unspecified,
        "scope is required"
    );
    ensure!(
        Kind::try_from(policy.kind)? != Kind::Unspecified,
        "kind is required"
    );
    let audit = Requirement::try_from(policy.audit_reason)?;
    let idempotency = Requirement::try_from(policy.idempotency)?;
    ensure!(
        idempotency != Requirement::Optional,
        "choose required or no idempotency"
    );
    ensure!(
        policy.kind() == Kind::Command || idempotency == Requirement::None,
        "only commands can require idempotency"
    );
    ensure!(
        audit == Requirement::None
            || (policy.audience() == Audience::Staff && policy.auth() == Auth::Required),
        "the audit reason requires a protected staff route"
    );
    ensure!(
        !policy.staff_reauthentication
            || (policy.audience() == Audience::Staff && policy.auth() == Auth::Required),
        "staff reauthentication requires a protected staff route"
    );
    let additional = &policy.additional_staff_permissions;
    ensure!(
        additional.is_empty()
            || (policy.audience() == Audience::Staff
                && policy.auth() == Auth::Required
                && policy.scope() == Scope::App
                && additional.len() <= 8
                && additional.iter().all(|code| {
                    !code.is_empty()
                        && code.len() <= 128
                        && code.bytes().all(|byte| byte.is_ascii_graphic())
                        && !code.contains('*')
                })),
        "additional staff permissions require a protected application route"
    );
    match policy.audience() {
        Audience::User => ensure!(
            policy.permission.is_empty(),
            "user exposures cannot declare a permission"
        ),
        Audience::Service => ensure!(
            policy.auth() == Auth::Required
                && !policy.permission.is_empty()
                && policy.scope() == Scope::App,
            "service exposures require an API Key scope and application scope"
        ),
        Audience::Staff => ensure!(
            (policy.auth() == Auth::Required) != policy.permission.is_empty(),
            "only protected staff exposures declare a permission"
        ),
        Audience::Unspecified => unreachable!("validated above"),
    }
    ensure!(
        policy.scope() != Scope::Deployment || policy.app_param.is_empty(),
        "deployment routes cannot bind an application parameter"
    );
    ensure!(
        !rpc.is_client_streaming(),
        "client streaming cannot be exposed over HTTP"
    );
    let response = Response::try_from(policy.response)?;
    ensure!(
        rpc.is_server_streaming() == matches!(response, Response::Sse | Response::HttpBodyStream),
        "response mode differs from RPC streaming shape"
    );
    ensure!(
        response != Response::DataJson || policy.audience() == Audience::Service,
        "the data JSON envelope requires a service audience"
    );
    let output = rpc.output();
    match response {
        Response::HttpBody | Response::HttpBodyStream => ensure!(
            output.full_name() == "google.api.HttpBody",
            "expected google.api.HttpBody"
        ),
        Response::HttpRedirect => ensure!(
            output.full_name() == "flare.gateway.v1.HttpRedirect",
            "expected flare.gateway.v1.HttpRedirect"
        ),
        _ => {}
    }
    ensure!(
        policy.max_response_bytes <= 48 * 1024 * 1024,
        "response message limit exceeds 48 MiB"
    );
    ensure!(
        policy.timeout_ms > 0 && policy.max_body_bytes > 0 && !policy.budget.is_empty(),
        "timeout, body size and budget must be configured"
    );
    Ok(())
}

fn build_binding(rpc: MethodDescriptor, options: Route, rule: &HttpRule) -> Result<Binding> {
    let (method, path) = match rule.pattern.as_ref().context("HTTP method required")? {
        Pattern::Get(path) => (Method::GET, path),
        Pattern::Put(path) => (Method::PUT, path),
        Pattern::Post(path) => (Method::POST, path),
        Pattern::Delete(path) => (Method::DELETE, path),
        Pattern::Patch(path) => (Method::PATCH, path),
        Pattern::Custom(custom) => (Method::from_bytes(custom.kind.as_bytes())?, &custom.path),
    };
    ensure!(
        matches!(
            method,
            Method::GET
                | Method::HEAD
                | Method::POST
                | Method::PUT
                | Method::PATCH
                | Method::DELETE
                | Method::OPTIONS
        ),
        "unsupported HTTP method"
    );
    ensure!(
        !matches!(path.as_str(), HEALTH | READINESS | OPENAPI | METRICS),
        "fixed toolkit endpoint"
    );
    ensure!(
        !matches!(method, Method::GET | Method::HEAD)
            || (options.kind() == Kind::Query && rule.body.is_empty()),
        "GET and HEAD require bodyless queries"
    );
    let template = Template::parse(path)?;
    for field in &template.fields {
        let descriptor = field_at(rpc.input(), field).context("unknown path field")?;
        ensure!(
            !descriptor.is_list()
                && !descriptor.is_map()
                && !matches!(descriptor.kind(), ProtoKind::Message(_)),
            "path fields must be scalar"
        );
    }
    if !options.app_param.is_empty() {
        let public_body = options.auth() == Auth::Public
            && options.scope() == Scope::App
            && method == Method::POST
            && rule.body == "*"
            && !options.app_param.contains('.');
        ensure!(
            template.fields.contains(&options.app_param) || public_body,
            "app parameter must be path-bound or declared in a public POST body"
        );
        ensure!(
            field_at(rpc.input(), &options.app_param)
                .is_some_and(|field| field.kind() == ProtoKind::String),
            "app parameter must be a string"
        );
    }
    if !rule.body.is_empty() && rule.body != "*" {
        ensure!(
            field_at(rpc.input(), &rule.body).is_some_and(
                |field| !field.is_list() && matches!(field.kind(), ProtoKind::Message(_))
            ),
            "invalid body field"
        );
    }
    if !rule.response_body.is_empty() {
        ensure!(
            matches!(
                options.response(),
                Response::Json | Response::ApiJson | Response::DataJson | Response::Sse
            ) && field_at(rpc.output(), &rule.response_body).is_some(),
            "invalid response body field"
        );
    }
    let permission = PermissionPattern::parse(&options, &rpc, &template)?;
    Ok(Binding {
        method,
        path: path.clone(),
        body: rule.body.clone(),
        response_body: rule.response_body.clone(),
        options,
        rpc,
        template,
        permission,
    })
}

#[derive(Clone)]
pub(crate) enum PermissionPattern {
    Literal(String),
    Template(Vec<PermissionSegment>),
}

#[derive(Clone)]
pub(crate) enum PermissionSegment {
    Literal(String),
    Field(String),
}

impl PermissionPattern {
    fn parse(policy: &Route, rpc: &MethodDescriptor, template: &Template) -> Result<Self> {
        ensure!(policy.permission.len() <= 128, "permission too long");
        if !policy.permission.contains(['{', '}']) {
            ensure!(
                policy
                    .permission
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b".:_-".contains(&byte)),
                "invalid route permission"
            );
            return Ok(Self::Literal(policy.permission.clone()));
        }
        let mut segments = Vec::new();
        for segment in policy.permission.split(':') {
            let part = if let Some(name) = segment
                .strip_prefix('{')
                .and_then(|part| part.strip_suffix('}'))
            {
                ensure!(
                    policy.audience() == Audience::Staff
                        && template.fields.iter().any(|field| field == name)
                        && field_at(rpc.input(), name)
                            .is_some_and(|field| field.kind() == ProtoKind::String),
                    "permission template field must be a staff string path binding"
                );
                PermissionSegment::Field(name.to_owned())
            } else {
                ensure!(
                    valid_permission_segment(segment),
                    "invalid permission segment"
                );
                PermissionSegment::Literal(segment.to_owned())
            };
            segments.push(part);
        }
        Ok(Self::Template(segments))
    }

    pub(crate) fn is_template(&self) -> bool {
        matches!(self, Self::Template(_))
    }

    pub(crate) fn resolve(&self, mut get: impl FnMut(&str) -> Option<String>) -> Option<String> {
        let segments = match self {
            Self::Literal(value) => return Some(value.clone()),
            Self::Template(segments) => segments,
        };
        let mut parts = Vec::with_capacity(segments.len());
        for segment in segments {
            let value = match segment {
                PermissionSegment::Literal(value) => value.clone(),
                PermissionSegment::Field(name) => {
                    get(name).filter(|value| valid_permission_segment(value))?
                }
            };
            parts.push(value);
        }
        let permission = parts.join(":");
        (permission.len() <= 128).then_some(permission)
    }
}

/// Identifier alphabet for one management path segment.
pub fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && !matches!(value, "." | "..")
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':' | b'+')
        })
}

fn valid_permission_segment(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

pub(crate) fn field_at(
    mut message: prost_reflect::MessageDescriptor,
    path: &str,
) -> Option<prost_reflect::FieldDescriptor> {
    let mut parts = path.split('.').peekable();
    while let Some(part) = parts.next() {
        let field = message.get_field_by_name(part)?;
        if parts.peek().is_none() {
            return Some(field);
        }
        if field.is_list() || field.is_map() {
            return None;
        }
        let ProtoKind::Message(child) = field.kind() else {
            return None;
        };
        message = child;
    }
    None
}

pub(crate) fn string_at(message: &prost_reflect::DynamicMessage, path: &str) -> Option<String> {
    let (head, tail) = path.split_once('.').unwrap_or((path, ""));
    let field = message.descriptor().get_field_by_name(head)?;
    let value = message.get_field(&field);
    if tail.is_empty() {
        return value.as_str().map(str::to_owned);
    }
    string_at(value.as_message()?, tail)
}

#[derive(Clone)]
pub(crate) struct Template {
    regex: Regex,
    signature: String,
    pub(crate) fields: Vec<String>,
    single_segment: Vec<bool>,
    specificity: Vec<u8>,
}

impl Template {
    fn parse(template: &str) -> Result<Self> {
        let mut input = template
            .strip_prefix('/')
            .context("template requires an absolute path")?;
        let mut pattern = String::from("^");
        let mut fields = Vec::new();
        let mut single_segment = Vec::new();
        let mut specificity = Vec::new();
        let mut signature = String::new();
        while !input.is_empty() {
            let (segment, rest) = if input.starts_with('{') {
                let end = input.find('}').context("unclosed path variable")? + 1;
                (&input[..end], &input[end..])
            } else {
                let end = input.find(['/', ':']).unwrap_or(input.len());
                (&input[..end], &input[end..])
            };
            ensure!(!segment.is_empty(), "empty path segment");
            pattern.push('/');
            signature.push('/');
            if let Some(variable) = segment
                .strip_prefix('{')
                .and_then(|part| part.strip_suffix('}'))
            {
                let (field, value) = variable.split_once('=').unwrap_or((variable, "*"));
                ensure!(
                    !fields.iter().any(|other| other == field),
                    "duplicate path field"
                );
                fields.push(field.to_owned());
                single_segment.push(value == "*");
                signature.push_str(value);
                pattern.push('(');
                let mut parts = value.split('/').peekable();
                while let Some(part) = parts.next() {
                    let is_last = parts.peek().is_none() && !rest.starts_with('/');
                    append_segment(part, is_last, &mut pattern, &mut specificity)?;
                    if !parts.peek().is_none_or(|part| *part == "**") {
                        pattern.push('/');
                    } else if parts.peek().is_some() {
                        pattern.push_str("(?:/");
                        parts.next();
                        ensure!(
                            is_last || (!rest.starts_with('/') && parts.peek().is_none()),
                            "recursive wildcard must be last"
                        );
                        pattern.push_str(".*)?");
                        specificity.push(1);
                    }
                }
                pattern.push(')');
            } else {
                signature.push_str(segment);
                append_segment(
                    segment,
                    !rest.starts_with('/'),
                    &mut pattern,
                    &mut specificity,
                )?;
            }
            input = if let Some(next) = rest.strip_prefix('/') {
                ensure!(!next.is_empty(), "trailing slash in template");
                next
            } else if let Some(verb) = rest.strip_prefix(':') {
                ensure!(valid_literal(verb), "invalid custom verb");
                signature.push(':');
                signature.push_str(verb);
                pattern.push(':');
                pattern.push_str(&regex::escape(verb));
                specificity.push(4);
                ""
            } else {
                ensure!(rest.is_empty(), "invalid path template");
                ""
            };
        }
        ensure!(!specificity.is_empty(), "empty path template");
        pattern.push('$');
        Ok(Self {
            regex: Regex::new(&pattern)?,
            signature,
            fields,
            single_segment,
            specificity,
        })
    }

    fn bind(&self, path: &str, audience: Audience) -> Option<Vec<(String, String)>> {
        let captures = self.regex.captures(path)?;
        self.fields
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let value = captures.get(index + 1)?.as_str();
                let decoded = percent_decode_str(value).decode_utf8().ok()?;
                if decoded.chars().any(char::is_control) {
                    return None;
                }
                if audience == Audience::Staff && self.single_segment[index] {
                    let id = decoded.as_ref();
                    let normalized_version;
                    let identifier = if name == "version" && id.contains('+') {
                        normalized_version = id.replace('+', "-");
                        &normalized_version
                    } else {
                        id
                    };
                    if matches!(id, "." | "..") || !valid_identifier(identifier) {
                        return None;
                    }
                }
                Some((name.clone(), decoded.into_owned()))
            })
            .collect()
    }
}

fn append_segment(
    part: &str,
    last: bool,
    pattern: &mut String,
    specificity: &mut Vec<u8>,
) -> Result<()> {
    let priority = match part {
        "*" => {
            pattern.push_str("[^/]+");
            2
        }
        "**" if last => {
            pattern.push_str(".*");
            1
        }
        _ if valid_literal(part) => {
            pattern.push_str(&regex::escape(part));
            3
        }
        _ => bail!("invalid template segment"),
    };
    specificity.push(priority);
    Ok(())
}

fn valid_literal(part: &str) -> bool {
    !part.is_empty()
        && part
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b'~'))
}
