use std::collections::{BTreeSet, HashMap, HashSet};

use flare_im_core_protocol_grpc::flare::gateway::v1::route::{
    Audience, Auth, Kind as OperationKind, Requirement, Response, Scope,
};
use prost_reflect::{FieldDescriptor, Kind, MessageDescriptor};
use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::gateway::routes::{Binding, Routes, field_at};
use crate::gateway::{
    context::STAFF_REAUTH_HEADER,
    transcode::{JSON_VALUE, uses_decimal_string},
};

#[derive(Serialize)]
pub struct CatalogEntry {
    pub method: String,
    pub path: String,
    pub rpc: String,
    pub audience: &'static str,
    pub scope: &'static str,
    pub kind: &'static str,
    pub permission: String,
    pub audit_reason_required: bool,
    pub idempotency_required: bool,
}

#[derive(Serialize)]
pub struct Catalog {
    pub descriptor_sha256: String,
    pub routes: Vec<CatalogEntry>,
    pub permissions: BTreeSet<String>,
    #[serde(skip)]
    openapi: Value,
}

impl Catalog {
    pub fn new(routes: &Routes, audiences: &[Audience]) -> anyhow::Result<Self> {
        routes.validate_audiences(audiences)?;
        let descriptor_sha256 = routes
            .digest()
            .into_iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let mut entries = Vec::new();
        let mut permissions = BTreeSet::new();
        let mut paths: Map<String, Value> = Map::new();
        let mut schemas = Map::new();
        let mut ids = HashMap::new();
        for binding in routes
            .bindings()
            .iter()
            .filter(|binding| audiences.contains(&binding.options.audience()))
        {
            let options = &binding.options;
            let audience = match options.audience() {
                Audience::User => "user",
                Audience::Service => "service",
                Audience::Staff => "staff",
                Audience::Unspecified => continue,
            };
            let scope = if options.scope() == Scope::App {
                "app"
            } else {
                "deployment"
            };
            let entry = CatalogEntry {
                method: binding.method.to_string(),
                path: binding.path.clone(),
                rpc: binding.rpc_path(),
                audience,
                scope,
                permission: options.permission.clone(),
                kind: if options.kind() == OperationKind::Command {
                    "command"
                } else {
                    "query"
                },
                audit_reason_required: options.audit_reason() == Requirement::Required,
                idempotency_required: options.idempotency() == Requirement::Required,
            };
            if !entry.permission.is_empty() && !binding.permission.is_template() {
                permissions.insert(entry.permission.clone());
            }
            let path = openapi_path(&binding.path);
            let argument = paths.entry(path).or_insert_with(|| json!({}));
            let method = binding.method.as_str().to_ascii_lowercase();
            let sequence = ids
                .entry((binding.rpc.full_name().to_owned(), audience))
                .or_insert(0usize);
            *sequence += 1;
            let operation_id = format!("{}.{}.{}", binding.rpc.full_name(), audience, sequence);
            argument[method] = operation(binding, &entry, operation_id, &mut schemas);
            entries.push(entry);
        }
        let openapi = json!({
            "openapi": "3.1.0",
            "info": { "title": "Gateway API", "version": "1" },
            "x-descriptor-sha256": descriptor_sha256,
            "paths": paths,
            "components": {
                "schemas": schemas,
                "securitySchemes": {
                    "user": { "type": "http", "scheme": "bearer", "bearerFormat": "JWT" },
                    "service": { "type": "http", "scheme": "bearer" },
                    "staff": { "type": "apiKey", "in": "header", "name": "x-flare-ctx" }
                }
            }
        });
        Ok(Self {
            descriptor_sha256,
            routes: entries,
            permissions,
            openapi,
        })
    }

    pub fn openapi(&self) -> &Value {
        &self.openapi
    }
}

fn operation(
    binding: &Binding,
    entry: &CatalogEntry,
    id: String,
    schemas: &mut Map<String, Value>,
) -> Value {
    let input = binding.rpc.input();
    let mut parameters = Vec::new();
    for param in &binding.template.fields {
        if let Some(field) = field_at(input.clone(), param) {
            parameters.push(json!({"name": param, "in": "path", "required": true, "schema": field_schema(&field, schemas)}));
        }
    }
    if binding.body != "*" {
        query_parameters(
            input.clone(),
            "",
            binding,
            &mut parameters,
            &mut HashSet::new(),
            schemas,
        );
    }
    for (header, requirement) in [
        ("Idempotency-Key", binding.options.idempotency()),
        ("X-Audit-Reason", binding.options.audit_reason()),
    ] {
        if requirement != Requirement::None {
            parameters.push(json!({"name": header, "in": "header",
                "required": requirement == Requirement::Required, "schema": {"type": "string"}}));
        }
    }
    if binding.options.staff_reauthentication {
        parameters.push(
            json!({"name":STAFF_REAUTH_HEADER,"in":"header","required":false,
            "schema":{"type":"string","maxLength":8192}}),
        );
    }
    let responses = responses(binding, schemas);
    let mut operation = json!({
        "operationId": id, "x-rpc": entry.rpc, "x-audience": entry.audience,
        "x-proto-source": binding.rpc.parent_file().name(),
        "x-permission": entry.permission, "x-http-template": binding.path, "x-scope": entry.scope,
        "x-kind": entry.kind, "x-audit-reason-required": entry.audit_reason_required,
        "x-idempotency-required": entry.idempotency_required,
        "parameters": parameters, "responses": responses,
    });
    if binding.options.auth() == Auth::Required {
        operation["security"] = json!([{ (entry.audience): [] }]);
    }
    if !binding.body.is_empty() {
        let schema = if binding.body == "*" {
            let mut schema = message_schema(input.clone(), schemas);
            if let Some(mut request_schema) = schemas.get(input.full_name()).cloned()
                && let Some(properties) = request_schema
                    .get_mut("properties")
                    .and_then(Value::as_object_mut)
            {
                for field in &binding.template.fields {
                    if !field.contains('.') {
                        properties.remove(field);
                    }
                }
                schema = request_schema;
            }
            schema
        } else {
            field_at(input, &binding.body)
                .map(|field| field_schema(&field, schemas))
                .unwrap_or_default()
        };
        operation["requestBody"] = json!({ "content": { "application/json": { "schema": schema }}});
    }
    operation
}

fn responses(binding: &Binding, schemas: &mut Map<String, Value>) -> Value {
    let mut responses = json!({
        "default": { "description": "Gateway or service error", "content": {
            "application/json": { "schema": {"type": "object", "required": ["code", "reason"], "properties": {
                "code": {"type": "integer"}, "reason": {"type": "string"},
                "message": {"type": "string"}, "track": {"type": "string"}
            }}}
        }}
    });
    let mode = binding.options.response();
    if mode == Response::DataJson {
        responses["default"]["content"]["application/json"]["schema"] = json!({
            "type": "object", "required": ["error"],
            "properties": {"error": {"type": "object", "required": ["code"],
                "properties": {"code": {"type": "string"}}}}
        });
    }
    if mode != Response::HttpRedirect {
        let (mime, schema) = match mode {
            Response::Json | Response::ApiJson | Response::DataJson => {
                let output = binding.rpc.output();
                let schema = if let Some(field) = field_at(output.clone(), &binding.response_body) {
                    field_schema(&field, schemas)
                } else {
                    message_schema(output, schemas)
                };
                let schema = if mode == Response::ApiJson {
                    json!({"type":"object","required":["code","data"],"properties":{
                        "code": {"type":"integer","const":0}, "data": schema
                    }})
                } else if mode == Response::DataJson {
                    json!({"type":"object","required":["data"],"properties":{"data":schema}})
                } else {
                    schema
                };
                ("application/json", schema)
            }
            Response::Sse => ("text/event-stream", json!({"type": "string"})),
            _ => (
                "application/octet-stream",
                json!({"type": "string", "format": "binary"}),
            ),
        };
        responses["200"] =
            json!({"description": "Success", "content": { (mime): { "schema": schema }}});
        if matches!(binding.method, http::Method::GET | http::Method::HEAD) {
            responses["304"] = json!({"description": "Not modified"});
        }
    }
    if matches!(mode, Response::HttpRedirect | Response::HttpBodyStream) {
        responses["307"] = json!({"description": "Temporary redirect", "headers": {
            "Location": {"required": true, "schema": {"type": "string", "format": "uri-reference"}}
        }});
    }
    responses
}

fn query_parameters(
    message: MessageDescriptor,
    prefix: &str,
    binding: &Binding,
    parameters: &mut Vec<Value>,
    ancestors: &mut HashSet<String>,
    schemas: &mut Map<String, Value>,
) {
    if !ancestors.insert(message.full_name().to_owned()) {
        return;
    }
    for field in message.fields() {
        let name = format!("{prefix}{}", field.name());
        if field.is_map() || binding.template.fields.contains(&name) || name == binding.body {
            continue;
        }
        match field.kind() {
            Kind::Message(child) if !field.is_list() => query_parameters(
                child,
                &format!("{name}."),
                binding,
                parameters,
                ancestors,
                schemas,
            ),
            Kind::Message(_) => {}
            _ => parameters.push(
                json!({"name": name, "in": "query", "schema": field_schema(&field, schemas)}),
            ),
        }
    }
    ancestors.remove(message.full_name());
}

fn field_schema(field: &FieldDescriptor, schemas: &mut Map<String, Value>) -> Value {
    if field.is_map() {
        let Kind::Message(entry) = field.kind() else {
            return json!({"type": "object"});
        };
        let value = entry
            .get_field(2)
            .map(|value| field_schema(&value, schemas))
            .unwrap_or_default();
        return json!({"type": "object", "additionalProperties": value});
    }
    let element = match field.kind() {
        Kind::Message(message) => message_schema(message, schemas),
        Kind::Enum(values) => {
            json!({"type": "string", "enum": values.values().map(|value| value.name().to_owned()).collect::<Vec<_>>()})
        }
        Kind::String => json!({"type": "string"}),
        Kind::Bytes => json!({"type": "string", "contentEncoding": "base64"}),
        Kind::Bool => json!({"type": "boolean"}),
        Kind::Float | Kind::Double => json!({"type": "number"}),
        _ if uses_decimal_string(field) => json!({"type": "string"}),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 | Kind::Uint64 | Kind::Fixed64 => {
            json!({"type": "integer", "format": "int64"})
        }
        _ => json!({"type": "integer", "format": "int32"}),
    };
    if field.is_list() {
        json!({"type": "array", "items": element})
    } else {
        element
    }
}

fn message_schema(message: MessageDescriptor, schemas: &mut Map<String, Value>) -> Value {
    if message.full_name() == JSON_VALUE {
        return json!({});
    }
    let name = message.full_name().to_owned();
    let well_known = match name.as_str() {
        "google.protobuf.Timestamp" => Some(json!({"type": "string", "format": "date-time"})),
        "google.protobuf.Duration" | "google.protobuf.FieldMask" => Some(json!({"type": "string"})),
        "google.protobuf.Struct" => Some(json!({"type": "object"})),
        "google.protobuf.Value" => Some(json!({})),
        "google.protobuf.ListValue" => Some(json!({"type": "array"})),
        _ => None,
    };
    if let Some(schema) = well_known {
        return schema;
    }
    if !schemas.contains_key(&name) {
        schemas.insert(name.clone(), Value::Null);
        let properties: Map<_, _> = message
            .fields()
            .map(|field| (field.name().to_owned(), field_schema(&field, schemas)))
            .collect();
        schemas.insert(
            name.clone(),
            json!({"type": "object", "properties": properties}),
        );
    }
    json!({"$ref": format!("#/components/schemas/{name}")})
}

fn openapi_path(path: &str) -> String {
    let mut output = String::new();
    let mut remaining = path;
    while let Some((prefix, variable)) = remaining.split_once('{') {
        let Some((variable, rest)) = variable.split_once('}') else {
            break;
        };
        let name = variable.split_once('=').map_or(variable, |(name, _)| name);
        output.push_str(prefix);
        output.push('{');
        output.push_str(name);
        output.push('}');
        remaining = rest;
    }
    output.push_str(remaining);
    output
}
