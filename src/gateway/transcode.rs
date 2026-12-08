use axum::{
    Json,
    body::Body,
    response::{
        IntoResponse, Response,
        sse::{Event, Sse},
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Buf, BufMut, Bytes};
use flare_im_core_protocol_grpc::{
    flare::gateway::v1::{HttpRedirect, route::Response as Mode},
    google::api::HttpBody,
};
use crate::transport::http::response::ApiResponse;
use futures_util::StreamExt;
use http::{
    HeaderMap, HeaderValue, StatusCode,
    header::{CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE, ETAG, IF_NONE_MATCH, LOCATION},
    uri::PathAndQuery,
};
use prost::Message;
use prost_reflect::{
    DynamicMessage, FieldDescriptor, Kind, MessageDescriptor, ReflectMessage, SerializeOptions,
};
use prost_types::field_options::JsType;
use serde_json::{Map, Value, json};
use tonic::{
    Request, Status,
    body::Body as GrpcBody,
    client::{Grpc, GrpcService},
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    metadata::MetadataMap,
};

use crate::gateway::{
    errors::GatewayError,
    routes::{Binding, field_at},
};

pub fn decode_request(
    binding: &Binding,
    params: &[(String, String)],
    query: Option<&str>,
    body: &[u8],
) -> Result<DynamicMessage, GatewayError> {
    let descriptor = binding.rpc.input();
    let mut input = Map::new();
    if !body.is_empty() {
        if binding.body.is_empty() {
            return Err(GatewayError::invalid("UNEXPECTED_REQUEST_BODY"));
        }
        let value =
            serde_json::from_slice(body).map_err(|_| GatewayError::invalid("INVALID_JSON"))?;
        if binding.body == "*" {
            let Value::Object(object) = value else {
                return Err(GatewayError::invalid("INVALID_JSON"));
            };
            input = object;
        } else {
            insert_field(&mut input, &binding.body, value, false)?;
        }
    }
    if let Some(query) = query.filter(|query| !query.is_empty()) {
        if binding.body == "*" {
            return Err(GatewayError::invalid("UNEXPECTED_QUERY"));
        }
        for (name, value) in form_urlencoded::parse(query.as_bytes()) {
            let field = field_at(descriptor.clone(), &name)
                .ok_or_else(|| GatewayError::invalid("UNKNOWN_QUERY_FIELD"))?;
            if params.iter().any(|(path, _)| path == &name)
                || (!binding.body.is_empty()
                    && (name == binding.body
                        || name
                            .strip_prefix(&binding.body)
                            .is_some_and(|tail| tail.starts_with('.'))))
                || field.is_map()
                || matches!(field.kind(), Kind::Message(_))
            {
                return Err(GatewayError::invalid("INVALID_QUERY_FIELD"));
            }
            insert_field(
                &mut input,
                &name,
                parameter(field.kind(), &value)?,
                field.is_list(),
            )?;
        }
    }
    for (name, value) in params {
        let field = field_at(descriptor.clone(), name)
            .ok_or_else(|| GatewayError::invalid("UNKNOWN_PATH_FIELD"))?;
        insert_field(&mut input, name, parameter(field.kind(), value)?, false)?;
    }
    let mut input = Value::Object(input);
    visit_json_fields(&descriptor, &mut input, encode_extension_value)?;
    DynamicMessage::deserialize(descriptor, input)
        .map_err(|_| GatewayError::invalid("INVALID_PROTO_JSON"))
}

fn parameter(kind: Kind, value: &str) -> Result<Value, GatewayError> {
    match kind {
        Kind::Bool => value
            .parse::<bool>()
            .map(Value::Bool)
            .map_err(|_| GatewayError::invalid("INVALID_BOOLEAN")),
        Kind::Enum(_) => Ok(value.parse::<i32>().map_or_else(
            |_| Value::String(value.to_owned()),
            |number| Value::Number(number.into()),
        )),
        _ => Ok(Value::String(value.to_owned())),
    }
}

fn insert_field(
    object: &mut Map<String, Value>,
    path: &str,
    value: Value,
    repeated: bool,
) -> Result<(), GatewayError> {
    let invalid = || GatewayError::invalid("DUPLICATE_REQUEST_FIELD");
    if let Some((head, tail)) = path.split_once('.') {
        let nested = object
            .entry(head.to_owned())
            .or_insert_with(|| Value::Object(Map::new()));
        return insert_field(
            nested.as_object_mut().ok_or_else(invalid)?,
            tail,
            value,
            repeated,
        );
    }
    if repeated {
        let values = object
            .entry(path.to_owned())
            .or_insert_with(|| Value::Array(Vec::new()));
        values.as_array_mut().ok_or_else(invalid)?.push(value);
    } else if object.contains_key(path) {
        return Err(invalid());
    } else {
        object.insert(path.to_owned(), value);
    }
    Ok(())
}

pub fn encode_json(message: &DynamicMessage) -> Result<Value, serde_json::Error> {
    encode_json_fields(message, false)
}

fn encode_json_fields(
    message: &DynamicMessage,
    emit_defaults: bool,
) -> Result<Value, serde_json::Error> {
    let mut json = message.serialize_with_options(
        serde_json::value::Serializer,
        &SerializeOptions::new()
            .use_proto_field_name(true)
            .skip_default_fields(!emit_defaults)
            .stringify_64_bit_integers(false),
    )?;
    stringify_exact_integers(&message.descriptor(), &mut json);
    Ok(json)
}

pub(crate) fn uses_decimal_string(field: &FieldDescriptor) -> bool {
    matches!(
        field.kind(),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 | Kind::Uint64 | Kind::Fixed64
    ) && field
        .field_descriptor_proto()
        .options
        .as_ref()
        .is_some_and(|options| options.jstype() == JsType::JsString)
}

fn stringify_exact_integers(descriptor: &MessageDescriptor, value: &mut Value) {
    let Some(fields) = value.as_object_mut() else {
        return;
    };
    for (name, value) in fields {
        let Some(field) = descriptor.get_field_by_name(name) else {
            continue;
        };
        if field.is_list() {
            if let Some(elements) = value.as_array_mut() {
                for element in elements {
                    stringify_field(&field, element);
                }
            }
        } else if field.is_map() {
            if let Kind::Message(entry) = field.kind()
                && let Some(value_field) = entry.get_field(2)
                && let Some(entries) = value.as_object_mut()
            {
                for entry in entries.values_mut() {
                    stringify_field(&value_field, entry);
                }
            }
        } else {
            stringify_field(&field, value);
        }
    }
}

fn stringify_field(field: &FieldDescriptor, value: &mut Value) {
    if let Kind::Message(descriptor) = field.kind() {
        stringify_exact_integers(&descriptor, value);
    } else if uses_decimal_string(field)
        && let Value::Number(number) = value
    {
        *value = Value::String(number.to_string());
    }
}

pub async fn call<T>(
    binding: &Binding,
    upstream: T,
    message: DynamicMessage,
    metadata: MetadataMap,
    request_headers: &HeaderMap,
    auth: &dyn crate::gateway::auth::AuthProvider,
) -> Result<Response, GatewayError>
where
    T: GrpcService<GrpcBody, ResponseBody = GrpcBody> + Send,
    T::Future: Send,
{
    let mut grpc = Grpc::new(upstream);
    if binding.options.max_response_bytes != 0 {
        grpc = grpc.max_decoding_message_size(binding.options.max_response_bytes as usize);
    }
    grpc.ready()
        .await
        .map_err(|_| GatewayError::from_rpc(Status::unavailable("upstream unavailable")))?;
    let path = PathAndQuery::try_from(binding.rpc_path()).map_err(|_| invalid_response())?;
    let mut request = Request::new(Bytes::from(message.encode_to_vec()));
    *request.metadata_mut() = metadata;
    if !binding.rpc.is_server_streaming() {
        request.set_timeout(binding.deadline());
    }
    if binding.rpc.is_server_streaming() {
        let response = grpc
            .server_streaming(request, path, BytesCodec)
            .await
            .map_err(GatewayError::from_rpc)?;
        stream_response(binding, response, request_headers, auth).await
    } else {
        let response = grpc
            .unary(request, path, BytesCodec)
            .await
            .map_err(GatewayError::from_rpc)?;
        unary_response(binding, response, request_headers, auth)
    }
}

fn unary_response(
    binding: &Binding,
    response: tonic::Response<Bytes>,
    request: &HeaderMap,
    auth: &dyn crate::gateway::auth::AuthProvider,
) -> Result<Response, GatewayError> {
    let (metadata, data, _) = response.into_parts();
    let mut headers = response_headers(&metadata)?;
    headers.extend(auth.exchange_response(binding, &metadata)?);
    if let Some(response) = not_modified(binding, request, &headers) {
        return Ok(response);
    }
    let mut response = match binding.options.response() {
        Mode::Json => Json(json_data(binding, data)?).into_response(),
        Mode::ApiJson => Json(ApiResponse::success(json_data(binding, data)?)).into_response(),
        Mode::DataJson => Json(json!({"data": json_data(binding, data)?})).into_response(),
        Mode::HttpBody => {
            let body = HttpBody::decode(data).map_err(|_| invalid_response())?;
            binary_response(&body.content_type, Body::from(body.data))?
        }
        Mode::HttpRedirect => {
            redirect_response(HttpRedirect::decode(data).map_err(|_| invalid_response())?)?
        }
        _ => return Err(invalid_response()),
    };
    response.headers_mut().extend(headers);
    Ok(response)
}

async fn stream_response(
    binding: &Binding,
    response: tonic::Response<tonic::Streaming<Bytes>>,
    request: &HeaderMap,
    auth: &dyn crate::gateway::auth::AuthProvider,
) -> Result<Response, GatewayError> {
    let (metadata, mut stream, _) = response.into_parts();
    let mut headers = response_headers(&metadata)?;
    headers.extend(auth.exchange_response(binding, &metadata)?);
    if let Some(response) = not_modified(binding, request, &headers) {
        return Ok(response);
    }
    let mut response = match binding.options.response() {
        Mode::Sse => {
            let binding = binding.clone();
            Sse::new(stream.map(move |item| {
                let event = match item {
                    Ok(bytes) => Event::default()
                        .json_data(json_data(&binding, bytes).map_err(|_| "invalid SSE payload")?)
                        .map_err(|_| "invalid SSE payload")?,
                    Err(status) => {
                        let error = GatewayError::from_rpc(status);
                        Event::default().event("error").data(error.reason)
                    }
                };
                Ok::<_, &'static str>(event)
            }))
            .into_response()
        }
        Mode::HttpBodyStream => {
            let first = stream
                .message()
                .await
                .map_err(GatewayError::from_rpc)?
                .ok_or_else(invalid_response)?;
            let body = HttpBody::decode(first).map_err(|_| invalid_response())?;
            if let Some(redirect) = streaming_redirect(&body)? {
                redirect_response(redirect)?
            } else {
                let content_type = body.content_type.clone();
                let chunks = stream.map(move |item| {
                    let bytes =
                        item.map_err(|_| std::io::Error::other("upstream download interrupted"))?;
                    let part = HttpBody::decode(bytes).map_err(std::io::Error::other)?;
                    if part
                        .extensions
                        .iter()
                        .any(|ext| ext.type_url == REDIRECT_TYPE)
                        || (!part.content_type.is_empty() && part.content_type != content_type)
                    {
                        return Err(std::io::Error::other("invalid upstream download frame"));
                    }
                    Ok(Bytes::from(part.data))
                });
                let chunks = futures_util::stream::once(async move { Ok(Bytes::from(body.data)) })
                    .chain(chunks);
                binary_response(&body.content_type, Body::from_stream(chunks))?
            }
        }
        _ => return Err(invalid_response()),
    };
    response.headers_mut().extend(headers);
    Ok(response)
}

fn json_data(binding: &Binding, payload: Bytes) -> Result<Value, GatewayError> {
    let message =
        DynamicMessage::decode(binding.rpc.output(), payload).map_err(|_| invalid_response())?;
    let mut value = encode_json_fields(&message, binding.options.emit_json_defaults)
        .map_err(|_| invalid_response())?;
    visit_json_fields(&binding.rpc.output(), &mut value, decode_extension_value)?;
    if binding.response_body.is_empty() {
        return Ok(value);
    }
    Ok(project_json(
        binding.rpc.output(),
        &value,
        &binding.response_body,
    ))
}

fn project_json(descriptor: MessageDescriptor, value: &Value, path: &str) -> Value {
    let parent = match path.rsplit_once('.') {
        Some((prefix, _)) => prefix
            .split('.')
            .try_fold(value, |inner, field| inner.get(field)),
        None => Some(value),
    };
    let Some(parent) = parent else {
        return Value::Null;
    };
    let leaf = path.rsplit('.').next().unwrap_or(path);
    if let Some(value) = parent.get(leaf) {
        return value.clone();
    }
    // Protobuf JSON omits unset collections. An explicitly projected
    // collection still has the array or object shape declared in OpenAPI.
    match field_at(descriptor, path) {
        Some(field) if field.is_list() => Value::Array(Vec::new()),
        Some(field) if field.is_map() => Value::Object(Map::new()),
        _ => Value::Null,
    }
}

pub(crate) const JSON_VALUE: &str = "flare.gateway.v1.JsonValue";

fn visit_json_fields(
    descriptor: &MessageDescriptor,
    value: &mut Value,
    convert: fn(&mut Value) -> Result<(), GatewayError>,
) -> Result<(), GatewayError> {
    if descriptor.full_name() == JSON_VALUE {
        return convert(value);
    }
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };
    for (name, value) in object {
        let field = descriptor
            .get_field_by_name(name)
            .or_else(|| descriptor.get_field_by_json_name(name));
        if let Some(field) = field
            && let Kind::Message(ty) = field.kind()
        {
            visit_message_values(&field, &ty, value, convert)?;
        }
    }
    Ok(())
}

fn visit_message_values(
    field: &FieldDescriptor,
    ty: &MessageDescriptor,
    value: &mut Value,
    convert: fn(&mut Value) -> Result<(), GatewayError>,
) -> Result<(), GatewayError> {
    if field.is_map() {
        if let Kind::Message(entry) = ty.map_entry_value_field().kind()
            && let Some(values) = value.as_object_mut()
        {
            for value in values.values_mut() {
                visit_json_fields(&entry, value, convert)?;
            }
        }
    } else if field.is_list() {
        if let Some(values) = value.as_array_mut() {
            for value in values {
                visit_json_fields(ty, value, convert)?;
            }
        }
    } else {
        visit_json_fields(ty, value, convert)?;
    }
    Ok(())
}

fn encode_extension_value(value: &mut Value) -> Result<(), GatewayError> {
    let utf8 = serde_json::to_vec(value).map_err(|_| GatewayError::invalid("INVALID_JSON"))?;
    *value = json!({"utf8": STANDARD.encode(utf8)});
    Ok(())
}

fn decode_extension_value(value: &mut Value) -> Result<(), GatewayError> {
    let data = value
        .get("utf8")
        .and_then(Value::as_str)
        .ok_or_else(invalid_response)?;
    let bytes = STANDARD.decode(data).map_err(|_| invalid_response())?;
    *value = serde_json::from_slice(&bytes).map_err(|_| invalid_response())?;
    Ok(())
}

const REDIRECT_TYPE: &str = "type.googleapis.com/flare.gateway.v1.HttpRedirect";

fn streaming_redirect(body: &HttpBody) -> Result<Option<HttpRedirect>, GatewayError> {
    let mut redirects = body
        .extensions
        .iter()
        .filter(|ext| ext.type_url == REDIRECT_TYPE);
    let Some(ext) = redirects.next() else {
        return Ok(None);
    };
    let redirect = HttpRedirect::decode(ext.value.as_slice()).map_err(|_| invalid_response())?;
    if redirects.next().is_some() || !body.data.is_empty() || redirect.status != 307 {
        return Err(invalid_response());
    }
    Ok(Some(redirect))
}

fn redirect_response(redirect: HttpRedirect) -> Result<Response, GatewayError> {
    let status = match redirect.status {
        307 => StatusCode::TEMPORARY_REDIRECT,
        308 => StatusCode::PERMANENT_REDIRECT,
        _ => return Err(invalid_response()),
    };
    let uri: http::Uri = redirect.location.parse().map_err(|_| invalid_response())?;
    let absolute = matches!(uri.scheme_str(), Some("http" | "https"))
        && uri
            .authority()
            .is_some_and(|authority| !authority.as_str().contains('@'));
    let relative = redirect.location.starts_with('/') && !redirect.location.starts_with("//");
    if (!absolute && !relative)
        || redirect.location.len() > 8192
        || redirect.location.contains('\\')
    {
        return Err(invalid_response());
    }
    let target = HeaderValue::from_str(&redirect.location).map_err(|_| invalid_response())?;
    Ok((status, [(LOCATION, target)]).into_response())
}

fn binary_response(content_type: &str, body: Body) -> Result<Response, GatewayError> {
    if content_type.is_empty() {
        return Err(invalid_response());
    }
    let content_type = HeaderValue::from_str(content_type).map_err(|_| invalid_response())?;
    let headers = [
        (CONTENT_TYPE, content_type),
        (
            http::header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ),
    ];
    Ok((headers, body).into_response())
}

fn response_headers(metadata: &MetadataMap) -> Result<HeaderMap, GatewayError> {
    let mut headers = HeaderMap::new();
    for (source, header) in [
        ("x-flare-etag", ETAG),
        ("content-disposition", CONTENT_DISPOSITION),
        ("cache-control", CACHE_CONTROL),
    ] {
        let mut values = metadata.get_all(source).iter();
        if let Some(value) = values.next() {
            if values.next().is_some() {
                return Err(invalid_response());
            }
            headers.insert(
                header,
                HeaderValue::from_bytes(value.as_encoded_bytes())
                    .map_err(|_| invalid_response())?,
            );
        }
    }
    if metadata
        .get("idempotent-replayed")
        .is_some_and(|value| value == "true")
    {
        headers.insert("idempotent-replayed", HeaderValue::from_static("true"));
    }
    Ok(headers)
}

fn not_modified(binding: &Binding, request: &HeaderMap, response: &HeaderMap) -> Option<Response> {
    if !matches!(binding.method, http::Method::GET | http::Method::HEAD) {
        return None;
    }
    let etag = response.get(ETAG)?.to_str().ok()?;
    let compare = |tag: &str| tag.strip_prefix("W/").unwrap_or(tag).to_owned();
    let matches = request
        .get_all(IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| {
            value.trim() == "*"
                || value
                    .split(',')
                    .any(|tag| compare(tag.trim()) == compare(etag))
        });
    matches.then(|| (StatusCode::NOT_MODIFIED, response.clone()).into_response())
}

fn invalid_response() -> GatewayError {
    GatewayError::new(
        StatusCode::BAD_GATEWAY,
        "INVALID_UPSTREAM_RESPONSE",
        "invalid upstream response",
    )
}

#[derive(Clone, Copy)]
pub struct BytesCodec;

impl Codec for BytesCodec {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self::Encoder {
        *self
    }
    fn decoder(&mut self) -> Self::Decoder {
        *self
    }
}

impl Encoder for BytesCodec {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put(item);
        Ok(())
    }
}

impl Decoder for BytesCodec {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projected_collections_keep_their_shape_when_empty() {
        let pool =
            prost_reflect::DescriptorPool::decode(flare_im_core_protocol_grpc::FILE_DESCRIPTOR_SET)
                .unwrap();
        let file = pool
            .get_message_by_name("google.protobuf.FileDescriptorProto")
            .unwrap();
        assert_eq!(
            project_json(file.clone(), &json!({}), "dependency"),
            json!([])
        );
        assert_eq!(
            project_json(
                file.clone(),
                &json!({"dependency":["other.proto"]}),
                "dependency"
            ),
            json!(["other.proto"])
        );
        assert_eq!(
            project_json(
                file.clone(),
                &json!({"source_code_info":{}}),
                "source_code_info.location"
            ),
            json!([])
        );
        assert_eq!(
            project_json(file, &json!({}), "source_code_info.location"),
            Value::Null
        );
        let object = prost_reflect::DescriptorPool::global()
            .get_message_by_name("google.protobuf.Struct")
            .unwrap();
        assert_eq!(project_json(object, &json!({}), "fields"), json!({}));
    }

    #[test]
    fn redirects_allow_absolute_http_and_same_origin_paths_without_credentials() {
        let redirect = |location: &str| {
            redirect_response(HttpRedirect {
                location: location.to_owned(),
                status: 307,
            })
        };
        for location in ["https://files.example.test/avatar", "/assets/avatar"] {
            let response = redirect(location).unwrap();
            assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
            assert_eq!(response.headers()[LOCATION], location);
        }
        for location in [
            "https://untrusted:secret@files.example.test/avatar",
            "//files.example.test/avatar",
            "javascript:bad",
        ] {
            assert!(redirect(location).is_err());
        }
        assert!(redirect(&format!("/{}", "a".repeat(8192))).is_err());
    }
}
