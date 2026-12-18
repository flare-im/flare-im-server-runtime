use super::{
    Algorithm, Header, INTERNAL_CONTEXT_ISSUER, INTERNAL_CONTEXT_TTL_SECS, LEGACY_KID,
    SignedActorType, SignedContextClaims, SignedContextIdentity, SignedContextSigner,
    SignedContextVerifier, SystemTime, UNIX_EPOCH, Uuid, Validation, decode, encode, valid_kid,
};
use anyhow::{Result, anyhow, ensure};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{DecodePrivateKey, EncodePublicKey},
};

#[derive(Clone, Copy)]
struct Target<'a> {
    method: &'a str,
    path: &'a str,
}

impl<'a> Target<'a> {
    fn checked(method: &'a str, path: &'a str) -> Result<Self> {
        ensure!(
            !method.is_empty()
                && method.len() <= 16
                && method.bytes().all(|byte| byte.is_ascii_uppercase()),
            "invalid HTTP context method"
        );
        ensure!(
            path.starts_with('/')
                && !path.starts_with("//")
                && path.len() <= 2048
                && !path.contains(['?', '#', '\\'])
                && path.bytes().all(|byte| byte.is_ascii_graphic())
                && !path.split('/').any(|segment| matches!(segment, "." | "..")),
            "invalid HTTP context path"
        );
        Ok(Self { method, path })
    }
}

impl SignedContextSigner {
    /// Construct a signer and the public-key-only verifier for a process-local recipient.
    pub fn local_pair(material: &str, kid: &str) -> Result<(Self, SignedContextVerifier)> {
        let document = super::key_document(material)?;
        let key = if document.starts_with(b"-----BEGIN ") {
            SigningKey::from_pkcs8_pem(std::str::from_utf8(&document)?)
        } else {
            SigningKey::from_pkcs8_der(&document)
        }
        .map_err(|_| anyhow!("invalid Ed25519 private key"))?;
        let public = key.verifying_key().to_public_key_pem(Default::default())?;
        let mut keys = super::KeySet::empty();
        keys.insert(kid, &public)?;
        Ok((
            Self::from_private_key(material)?.with_kid(kid)?,
            SignedContextVerifier::from_key_set(keys).require_staff_kid([kid]),
        ))
    }

    pub fn sign(&self, identity: &SignedContextIdentity) -> Result<String> {
        self.sign_target(identity, None, None)
    }

    /// Restrict the existing RPC exp claim to the verified credential's Unix expiry.
    /// An expired input cannot be rounded up into a new capability.
    pub fn sign_until(&self, identity: &SignedContextIdentity, expires_at: u64) -> Result<String> {
        self.sign_target(identity, None, Some(expires_at))
    }

    /// Sign the method and canonical path the HTTP recipient will actually receive.
    /// The regular RPC verifier rejects tokens for an HTTP target.
    pub fn sign_http(
        &self,
        identity: &SignedContextIdentity,
        method: &str,
        path: &str,
    ) -> Result<String> {
        let target = Target::checked(method, path)?;
        if identity.actor_type != SignedActorType::Staff || self.kid().is_none() {
            return Err(anyhow!(
                "HTTP context requires an explicitly registered staff issuer"
            ));
        }
        self.sign_target(identity, Some(target), None)
    }

    fn sign_target(
        &self,
        identity: &SignedContextIdentity,
        target: Option<Target>,
        expires_at: Option<u64>,
    ) -> Result<String> {
        identity.validate()?;
        let key = self
            .0
            .encoding_key
            .as_ref()
            .ok_or_else(|| anyhow!("public-key verifier cannot sign tokens"))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let limit = now + INTERNAL_CONTEXT_TTL_SECS;
        let exp = expires_at.map_or(limit, |expiry| expiry.min(limit));
        ensure!(exp > now, "credential expired before context signing");
        let claims = SignedContextClaims {
            sub: identity.actor_id.clone(),
            iss: INTERNAL_CONTEXT_ISSUER.to_owned(),
            aud: self.2.clone(),
            token_use: self.3.clone(),
            iat: now,
            exp,
            jti: Uuid::new_v4().to_string(),
            actor_type: identity.actor_type,
            actor_id: identity.actor_id.clone(),
            app_id: identity.app_id.clone(),
            roles: identity.roles.clone(),
            credential_id: identity.credential_id.clone(),
            request_id: identity.request_id.clone(),
            tenant_id: identity.tenant_id.clone(),
            tenant_scope: identity.tenant_scope.clone(),
            permission: identity.permission.clone(),
            additional_staff_permissions: identity.additional_staff_permissions.clone(),
            perm_version: identity.perm_version,
            trace_id: identity.trace_id.clone(),
            session_id: identity.session_id.clone(),
            device_id: identity.device_id.clone(),
            reason: identity.reason.clone(),
            kid: String::new(),
        };
        let mut header = Header::new(Algorithm::EdDSA);
        header.kid = self.1.clone();
        let Some(target) = target else {
            return Ok(encode(&header, &claims, key)?);
        };
        let mut value = serde_json::to_value(claims)?;
        value["http_method"] = target.method.into();
        value["http_path"] = target.path.into();
        Ok(encode(&header, &value, key)?)
    }
}

impl SignedContextVerifier {
    pub fn verify(&self, token: &str) -> Result<SignedContextClaims> {
        self.verify_target(token, None)
    }

    pub fn verify_http(
        &self,
        token: &str,
        method: &str,
        path: &str,
    ) -> Result<SignedContextClaims> {
        self.verify_target(token, Some(Target::checked(method, path)?))
    }

    fn verify_target(&self, token: &str, target: Option<Target>) -> Result<SignedContextClaims> {
        let header = jsonwebtoken::decode_header(token)?;
        if header.alg != Algorithm::EdDSA {
            return Err(anyhow!("invalid signed context algorithm"));
        }
        let kid = header.kid.as_deref();
        if target.is_some() && kid.is_none() {
            return Err(anyhow!("HTTP context requires an explicit issuer"));
        }
        if let Some(kid) = kid
            && !valid_kid(kid)
        {
            return Err(anyhow!("invalid signed context key id"));
        }
        let key = self
            .keys
            .resolve(kid)
            .ok_or_else(|| anyhow!("unknown signed context key id"))?;
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[INTERNAL_CONTEXT_ISSUER]);
        validation.set_audience(&[&self.audience]);
        validation.set_required_spec_claims(&[
            "sub",
            "iss",
            "aud",
            "token_use",
            "iat",
            "exp",
            "jti",
            "actor_type",
            "actor_id",
            "app_id",
            "roles",
            "request_id",
        ]);
        validation.leeway = 0;
        let mut claims = if let Some(target) = target {
            let mut wire =
                decode::<serde_json::Map<String, serde_json::Value>>(token, key, &validation)?
                    .claims;
            if wire
                .remove("http_method")
                .as_ref()
                .and_then(serde_json::Value::as_str)
                != Some(target.method)
                || wire
                    .remove("http_path")
                    .as_ref()
                    .and_then(serde_json::Value::as_str)
                    != Some(target.path)
            {
                return Err(anyhow!("HTTP context target does not match"));
            }
            let claims: SignedContextClaims = serde_json::from_value(wire.into())?;
            if claims.actor_type != SignedActorType::Staff {
                return Err(anyhow!("HTTP context requires a staff actor"));
            }
            claims
        } else {
            decode::<SignedContextClaims>(token, key, &validation)?.claims
        };
        claims.kid = kid.unwrap_or(LEGACY_KID).to_owned();
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        claims.validate(now, &self.audience, &self.token_use)?;
        if claims.actor_type == SignedActorType::Staff
            && let Some(allowed) = &self.staff_kids
            && !allowed.iter().any(|accepted| accepted == &claims.kid)
        {
            return Err(anyhow!(
                "staff context signed by a key id this service does not accept"
            ));
        }
        Ok(claims)
    }
}
