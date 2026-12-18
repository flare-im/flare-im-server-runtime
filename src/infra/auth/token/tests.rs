use super::TokenService;
use super::*;
use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};

fn ed_services() -> (TokenService, TokenService) {
    let key = SigningKey::from_bytes(&[42; 32]);
    let private = key.to_pkcs8_pem(Default::default()).unwrap();
    let public = key
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    (
        TokenService::from_ed25519_private_key(&private, "test-issuer", 60).unwrap(),
        TokenService::from_ed25519_public_key(&public, "test-issuer").unwrap(),
    )
}

fn signed_context_services() -> (SignedContextSigner, SignedContextVerifier) {
    let key = SigningKey::from_bytes(&[52; 32]);
    let private = key.to_pkcs8_pem(Default::default()).unwrap();
    let public = key
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    (
        SignedContextSigner::from_private_key(&private).unwrap(),
        SignedContextVerifier::from_public_key(&public).unwrap(),
    )
}

fn changed_signed_context(
    signer: &SignedContextSigner,
    update: impl FnOnce(&mut serde_json::Value),
) -> String {
    let token = signer
        .sign(&SignedContextIdentity::new(
            SignedActorType::User,
            "user-1",
            "app-1",
            "request-1",
        ))
        .unwrap();
    let payload = token.split('.').nth(1).unwrap();
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .unwrap();
    let mut claims: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    update(&mut claims);
    encode(
        &Header::new(Algorithm::EdDSA),
        &claims,
        signer.0.encoding_key.as_ref().unwrap(),
    )
    .unwrap()
}

#[test]
fn scoped_workload_contexts_mutually_reject_default_and_other_purposes() {
    let (signer, verifier) = signed_context_services();
    let workload_signer = signer
        .clone()
        .with_scope("identity-facts.v1", "workload_facts")
        .unwrap();
    let workload_verifier = verifier
        .clone()
        .with_scope("identity-facts.v1", "workload_facts")
        .unwrap();
    let identity =
        SignedContextIdentity::new(SignedActorType::Service, "im-hook", "app-1", "request-1");
    let standard = signer.sign(&identity).unwrap();
    let workload = workload_signer.sign(&identity).unwrap();
    assert!(verifier.verify(&standard).is_ok());
    assert!(workload_verifier.verify(&workload).is_ok());
    assert!(verifier.verify(&workload).is_err());
    assert!(workload_verifier.verify(&standard).is_err());
    assert!(
        workload_verifier
            .clone()
            .with_scope("other-audience", "workload_facts")
            .unwrap()
            .verify(&workload)
            .is_err()
    );
    assert!(
        workload_verifier
            .with_scope("identity-facts.v1", "other_use")
            .unwrap()
            .verify(&workload)
            .is_err()
    );
    assert!(signer.with_scope("", "workload_facts").is_err());
    assert!(
        verifier
            .with_scope("identity facts", "workload_facts")
            .is_err()
    );
}

#[test]
fn signed_context_never_outlives_the_original_credential() {
    let (signer, verifier) = signed_context_services();
    let identity = SignedContextIdentity::new(SignedActorType::User, "member", "app", "request");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let claims = verifier
        .verify(&signer.sign_until(&identity, now + 10).unwrap())
        .unwrap();
    assert_eq!(claims.exp, now + 10);
    let claims = verifier
        .verify(&signer.sign_until(&identity, now + 600).unwrap())
        .unwrap();
    assert_eq!(claims.exp - claims.iat, INTERNAL_CONTEXT_TTL_SECS);
    assert!(signer.sign_until(&identity, now).is_err());
}

#[test]
fn signed_context_console_literal_preserves_http_signing() {
    let (private, _) = pem_pair(61);
    let (signer, verifier) = SignedContextSigner::local_pair(&private, "console").unwrap();
    // Keep this exhaustive: Console constructs the public identity by literal.
    let identity = SignedContextIdentity {
        actor_type: SignedActorType::Staff,
        actor_id: "operator".into(),
        app_id: "app".into(),
        roles: vec![],
        credential_id: None,
        request_id: "console-request".into(),
        tenant_id: None,
        tenant_scope: None,
        permission: Some("core:plugins:read".into()),
        perm_version: Some(3),
        additional_staff_permissions: vec![],
        trace_id: None,
        session_id: None,
        device_id: None,
        reason: None,
    };
    let path = "/api/v1/admin/plugin-admin/sample/read/query";
    let token = signer.sign_http(&identity, "POST", path).unwrap();
    let claims = verifier.verify_http(&token, "POST", path).unwrap();
    assert_eq!(claims.exp - claims.iat, INTERNAL_CONTEXT_TTL_SECS);
    assert_eq!(claims.permission, identity.permission);
    assert!(verifier.verify_http(&token, "GET", path).is_err());
    assert!(verifier.verify(&token).is_err());
}

#[test]
fn signed_context_roundtrip_has_typed_actor_and_bounded_lifetime() {
    let (signer, verifier) = signed_context_services();
    let identity =
        SignedContextIdentity::new(SignedActorType::AppAdmin, "staff-7", "app-1", "request-42")
            .with_roles(vec!["control".to_owned()])
            .with_credential_id("credential-9");
    let token = signer.sign(&identity).unwrap();
    let claims = verifier.verify(&token).unwrap();
    assert_eq!(claims.actor_type, SignedActorType::AppAdmin);
    assert_eq!(claims.actor_id, "staff-7");
    assert_eq!(claims.app_id, "app-1");
    assert_eq!(claims.roles, vec!["control"]);
    assert_eq!(claims.credential_id.as_deref(), Some("credential-9"));
    assert_eq!(claims.request_id, "request-42");
    assert_eq!(claims.exp - claims.iat, INTERNAL_CONTEXT_TTL_SECS);
    assert!(Uuid::parse_str(&claims.jti).is_ok());
    assert_eq!(
        jsonwebtoken::decode_header(&token).unwrap().alg,
        Algorithm::EdDSA
    );
}

#[test]
fn staff_identity_carries_its_grant_and_may_be_platform_scoped() {
    let (signer, verifier) = signed_context_services();
    let platform = SignedContextIdentity::new(SignedActorType::Staff, "101", "", "request-1")
        .with_roles(vec!["platform:super_admin".to_owned()])
        .with_staff_grant(None, Some("im:apps".to_owned()), 9);
    let claims = verifier.verify(&signer.sign(&platform).unwrap()).unwrap();
    assert_eq!(claims.actor_type, SignedActorType::Staff);
    assert_eq!(claims.app_id, "");
    assert_eq!(claims.tenant_id, None);
    assert_eq!(claims.permission.as_deref(), Some("im:apps"));
    assert_eq!(claims.perm_version, Some(9));
    let tenant = SignedContextIdentity::new(SignedActorType::Staff, "202", "0", "request-2")
        .with_staff_grant(Some("1000000000000000001".to_owned()), None, 0)
        .with_credential_id("pat:17");
    let claims = verifier.verify(&signer.sign(&tenant).unwrap()).unwrap();
    assert_eq!(claims.tenant_id.as_deref(), Some("1000000000000000001"));
    assert_eq!(claims.permission, None);
    assert_eq!(claims.credential_id.as_deref(), Some("pat:17"));
}

#[test]
fn signed_staff_application_permissions_retain_scope() {
    let (signer, verifier) = signed_context_services();
    let staff = SignedContextIdentity::new(SignedActorType::Staff, "staff-a", "app-a", "request")
        .with_staff_grant(Some("tenant-a".into()), Some("items:read".into()), 9)
        .with_additional_staff_permissions(vec!["evidence:read".into()]);
    let claims = verifier.verify(&signer.sign(&staff).unwrap()).unwrap();
    assert_eq!(claims.app_id, "app-a");
    assert_eq!(claims.permission.as_deref(), Some("items:read"));
    assert_eq!(claims.additional_staff_permissions, vec!["evidence:read"]);
    let platform = SignedContextIdentity::new(SignedActorType::Staff, "staff-a", "", "request")
        .with_additional_staff_permissions(vec!["evidence:read".into()]);
    let user = SignedContextIdentity::new(SignedActorType::User, "user-a", "app-a", "request")
        .with_additional_staff_permissions(vec!["evidence:read".into()]);
    assert!(signer.sign(&platform).is_err());
    assert!(signer.sign(&user).is_err());
}

#[test]
fn only_staff_may_omit_the_app_or_carry_a_grant() {
    let (signer, _) = signed_context_services();
    for actor_type in [
        SignedActorType::User,
        SignedActorType::Service,
        SignedActorType::AppAdmin,
        SignedActorType::System,
        SignedActorType::Guest,
    ] {
        assert!(
            signer
                .sign(&SignedContextIdentity::new(actor_type, "a", "", "r"))
                .is_err(),
            "{actor_type:?} with an empty app"
        );
        assert!(
            signer
                .sign(
                    &SignedContextIdentity::new(actor_type, "a", "t", "r")
                        .with_staff_grant(None, None, 1)
                )
                .is_err(),
            "{actor_type:?} with a staff grant"
        );
    }
    let staff = SignedContextIdentity::new(SignedActorType::Staff, "a", "t", "r");
    assert!(
        signer
            .sign(&SignedContextIdentity {
                permission: Some(" padded".to_owned()),
                ..staff.clone()
            })
            .is_err()
    );
    assert!(
        signer
            .sign(&SignedContextIdentity {
                tenant_id: Some(String::new()),
                ..staff
            })
            .is_err()
    );
}

#[test]
fn tokens_without_grant_fields_still_verify() {
    let (signer, verifier) = signed_context_services();
    let token = changed_signed_context(&signer, |claims| {
        let object = claims.as_object_mut().unwrap();
        object.remove("tenant_id");
        object.remove("permission");
        object.remove("perm_version");
    });
    let claims = verifier.verify(&token).unwrap();
    assert_eq!(claims.tenant_id, None);
    assert_eq!(claims.permission, None);
    assert_eq!(claims.perm_version, None);
    let token = changed_signed_context(&signer, |claims| {
        claims["permission"] = serde_json::json!("im:apps");
    });
    assert!(
        verifier.verify(&token).is_err(),
        "a user token cannot smuggle a staff grant"
    );
}

#[test]
fn signed_context_rejects_wrong_key_purpose_audience_and_tampering() {
    let (signer, verifier) = signed_context_services();
    let identity =
        SignedContextIdentity::new(SignedActorType::User, "user-1", "app-1", "request-1");
    let token = signer.sign(&identity).unwrap();
    let other_public = SigningKey::from_bytes(&[53; 32])
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    assert!(
        SignedContextVerifier::from_public_key(&other_public)
            .unwrap()
            .verify(&token)
            .is_err()
    );
    for (field, value) in [
        ("token_use", "control"),
        ("aud", "other-service"),
        ("iss", "other-issuer"),
        ("actor_id", "other-user"),
    ] {
        let token = changed_signed_context(&signer, |claims| claims[field] = value.into());
        assert!(verifier.verify(&token).is_err(), "accepted {field}");
    }
    let mut parts: Vec<_> = token.split('.').map(str::to_owned).collect();
    parts[1] =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"actor_id":"attacker"}"#);
    assert!(verifier.verify(&parts.join(".")).is_err());
    let control = signer
        .0
        .generate_with_ed25519("staff", Some("app-1"), "control", "flare-internal")
        .unwrap();
    assert!(verifier.verify(&control).is_err());
    assert!(verifier.key_set().is_single_key());
}

fn pem_pair(seed: u8) -> (String, String) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    (
        key.to_pkcs8_pem(Default::default()).unwrap().to_string(),
        key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
}

fn staff(permission: &str) -> SignedContextIdentity {
    SignedContextIdentity::new(SignedActorType::Staff, "staff-1", "app-1", "request-1")
        .with_staff_grant(None, Some(permission.to_owned()), 3)
}

#[test]
fn kid_header_selects_the_component_key_and_no_kid_is_legacy() {
    let (gateway_private, gateway_public) = pem_pair(61);
    let (legacy_private, legacy_public) = pem_pair(62);
    let mut keys = KeySet::single(&legacy_public).unwrap();
    keys.insert("gateway", &gateway_public).unwrap();
    let verifier = SignedContextVerifier::from_key_set(keys);
    let gateway = SignedContextSigner::from_private_key(&gateway_private)
        .unwrap()
        .with_kid("gateway")
        .unwrap();
    assert_eq!(gateway.kid(), Some("gateway"));
    let legacy = SignedContextSigner::from_private_key(&legacy_private).unwrap();
    assert_eq!(legacy.kid(), None);
    let identity = SignedContextIdentity::new(SignedActorType::User, "u", "t", "r");

    let token = gateway.sign(&identity).unwrap();
    assert_eq!(
        jsonwebtoken::decode_header(&token).unwrap().kid.as_deref(),
        Some("gateway")
    );
    assert_eq!(verifier.verify(&token).unwrap().kid, "gateway");
    let token = legacy.sign(&identity).unwrap();
    assert_eq!(jsonwebtoken::decode_header(&token).unwrap().kid, None);
    assert_eq!(verifier.verify(&token).unwrap().kid, LEGACY_KID);

    // The gateway key without a kid is checked against the legacy key and fails; the
    // legacy key claiming to be the gateway fails; an unregistered kid is unknown.
    let unlabeled_gateway = SignedContextSigner::from_private_key(&gateway_private).unwrap();
    assert!(
        verifier
            .verify(&unlabeled_gateway.sign(&identity).unwrap())
            .is_err()
    );
    let impostor = SignedContextSigner::from_private_key(&legacy_private)
        .unwrap()
        .with_kid("gateway")
        .unwrap();
    assert!(verifier.verify(&impostor.sign(&identity).unwrap()).is_err());
    let hook = SignedContextSigner::from_private_key(&gateway_private)
        .unwrap()
        .with_kid("hook")
        .unwrap();
    assert!(verifier.verify(&hook.sign(&identity).unwrap()).is_err());
    assert!(
        SignedContextSigner::from_private_key(&gateway_private)
            .unwrap()
            .with_kid("bad kid")
            .is_err()
    );
}

#[test]
fn single_key_deployment_verifies_any_kid_until_component_keys_exist() {
    let (private, public) = pem_pair(63);
    let verifier = SignedContextVerifier::from_public_key(&public).unwrap();
    let signer = SignedContextSigner::from_private_key(&private)
        .unwrap()
        .with_kid("gateway")
        .unwrap();
    let identity = SignedContextIdentity::new(SignedActorType::Service, "svc", "t", "r");
    let claims = verifier.verify(&signer.sign(&identity).unwrap()).unwrap();
    assert_eq!(claims.kid, "gateway", "the declared kid is kept");
    let mut keys = KeySet::single(&public).unwrap();
    keys.insert("hook", &pem_pair(64).1).unwrap();
    let pinned = SignedContextVerifier::from_key_set(keys);
    assert!(
        pinned.verify(&signer.sign(&identity).unwrap()).is_err(),
        "a component set no longer falls back to the legacy key"
    );
}

#[test]
fn staff_kid_pinning_rejects_staff_from_other_components_only() {
    let (gateway_private, gateway_public) = pem_pair(65);
    let (hook_private, hook_public) = pem_pair(66);
    let mut keys = KeySet::empty();
    keys.insert("gateway", &gateway_public).unwrap();
    keys.insert("hook", &hook_public).unwrap();
    let verifier = SignedContextVerifier::from_key_set(keys).require_staff_kid(["gateway"]);
    let gateway = SignedContextSigner::from_private_key(&gateway_private)
        .unwrap()
        .with_kid("gateway")
        .unwrap();
    let hook = SignedContextSigner::from_private_key(&hook_private)
        .unwrap()
        .with_kid("hook")
        .unwrap();
    let claims = verifier
        .verify(&gateway.sign(&staff("core:users:kick")).unwrap())
        .unwrap();
    assert_eq!(claims.permission.as_deref(), Some("core:users:kick"));
    assert_eq!(claims.kid, "gateway");
    assert!(
        verifier
            .verify(&hook.sign(&staff("core:users:kick")).unwrap())
            .is_err(),
        "a hook key cannot sign staff"
    );
    let service = SignedContextIdentity::new(SignedActorType::Service, "hook-1", "t", "r");
    assert_eq!(
        verifier.verify(&hook.sign(&service).unwrap()).unwrap().kid,
        "hook"
    );
    let unpinned = SignedContextVerifier::from_key_set(verifier.key_set().clone());
    assert!(
        unpinned
            .verify(&hook.sign(&staff("core:users:kick")).unwrap())
            .is_ok()
    );
}

#[test]
fn a_staff_reason_is_signed_bounded_and_staff_only() {
    let (signer, verifier) = signed_context_services();
    let reason = "清理违规内容 ticket-9";
    let claims = verifier
        .verify(
            &signer
                .sign(&staff("core:users:kick").with_reason(reason))
                .unwrap(),
        )
        .unwrap();
    assert_eq!(claims.reason.as_deref(), Some(reason));
    let without = verifier
        .verify(&signer.sign(&staff("core:users:kick")).unwrap())
        .unwrap();
    assert_eq!(without.reason, None);
    let longest = "r".repeat(super::super::stated_reason::MAX_STATED_REASON_BYTES);
    assert!(
        signer
            .sign(&staff("core:users:kick").with_reason(longest.clone()))
            .is_ok()
    );
    for bad in [
        format!("{longest}r"),
        " ".into(),
        "a\nb".into(),
        String::new(),
        " padded ".into(),
        "refund \u{202E}001".into(),
        "\u{200B}".into(),
        "a\u{2028}b".into(),
    ] {
        assert!(
            signer
                .sign(&staff("core:users:kick").with_reason(bad.clone()))
                .is_err(),
            "{bad:?}"
        );
    }
    for actor_type in [SignedActorType::User, SignedActorType::Service] {
        assert!(
            signer
                .sign(&SignedContextIdentity::new(actor_type, "a", "t", "r").with_reason("why"))
                .is_err(),
            "{actor_type:?} with a reason"
        );
    }
    // A forged reason on another actor type fails verification.
    let token = changed_signed_context(&signer, |claims| {
        claims["reason"] = serde_json::json!("forged");
    });
    assert!(verifier.verify(&token).is_err());
}

#[test]
fn trace_id_roundtrips_and_is_bounded() {
    let (signer, verifier) = signed_context_services();
    let identity =
        SignedContextIdentity::new(SignedActorType::User, "u", "t", "r").with_trace_id("trace-1");
    let claims = verifier.verify(&signer.sign(&identity).unwrap()).unwrap();
    assert_eq!(claims.trace_id.as_deref(), Some("trace-1"));
    let without = verifier
        .verify(
            &signer
                .sign(&SignedContextIdentity::new(
                    SignedActorType::User,
                    "u",
                    "t",
                    "r",
                ))
                .unwrap(),
        )
        .unwrap();
    assert_eq!(without.trace_id, None);
    assert!(
        signer
            .sign(&identity.clone().with_trace_id("x".repeat(129)))
            .is_err()
    );
    assert!(signer.sign(&identity.with_trace_id(" padded")).is_err());
    let token = changed_signed_context(&signer, |claims| {
        claims["trace_id"] = serde_json::json!("y".repeat(129));
    });
    assert!(verifier.verify(&token).is_err());
}

#[test]
fn signed_context_rejects_expired_future_overlong_and_missing_claims() {
    let (signer, verifier) = signed_context_services();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    for field in [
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
    ] {
        let token = changed_signed_context(&signer, |claims| {
            claims.as_object_mut().unwrap().remove(field);
        });
        assert!(verifier.verify(&token).is_err(), "accepted missing {field}");
    }
    let ttl = INTERNAL_CONTEXT_TTL_SECS;
    let later = now + 3_600;
    for (case, iat, exp) in [
        ("expired", now - ttl - 1, now - 1),
        ("future-issued", later, later + ttl),
        ("overlong", now - 1, later),
    ] {
        let token = changed_signed_context(&signer, |claims| {
            claims["iat"] = iat.into();
            claims["exp"] = exp.into();
        });
        assert!(verifier.verify(&token).is_err(), "accepted {case} interval");
    }
}

#[test]
fn signed_context_session_is_optional_bounded_and_user_only() {
    let (signer, verifier) = signed_context_services();
    let user = SignedContextIdentity::new(SignedActorType::User, "alice", "app-a", "req");
    let token = signer.sign(&user).unwrap();
    assert_eq!(verifier.verify(&token).unwrap().session_id, None);
    let token = signer
        .sign(&user.clone().with_session_id("session-a"))
        .unwrap();
    assert_eq!(
        verifier.verify(&token).unwrap().session_id.as_deref(),
        Some("session-a")
    );
    for invalid in [
        "".to_string(),
        " spaced ".into(),
        "bad\nvalue".into(),
        "x".repeat(257),
    ] {
        assert!(signer.sign(&user.clone().with_session_id(invalid)).is_err());
    }
    let service = SignedContextIdentity::new(SignedActorType::Service, "worker", "app-a", "req");
    assert!(signer.sign(&service.with_session_id("session-a")).is_err());
    let forged = changed_signed_context(&signer, |claims| {
        claims["actor_type"] = "service".into();
        claims["session_id"] = "session-a".into();
    });
    assert!(verifier.verify(&forged).is_err());
}

#[test]
fn signed_context_rejects_invalid_identity_before_issuing() {
    let (signer, _) = signed_context_services();
    let base =
        SignedContextIdentity::new(SignedActorType::Guest, "anonymous", "app-1", "request-1");
    assert!(signer.sign(&base).is_ok());
    assert!(
        signer
            .sign(&base.clone().with_roles(vec!["control".into()]))
            .is_err()
    );
    let mut missing_app = base.clone();
    missing_app.app_id.clear();
    assert!(signer.sign(&missing_app).is_err());
    let mut bad_request = base;
    bad_request.request_id = "invalid\nheader".to_owned();
    assert!(signer.sign(&bad_request).is_err());
}

fn custom_ed_token(service: &TokenService, update: impl FnOnce(&mut serde_json::Value)) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut claims = serde_json::json!({"sub":"employee-7", "iss":"test-issuer", "iat":now, "exp":now+60,
        "jti":"test-id", "app_id":"env-a", "token_use":"control", "aud":"flare-internal"});
    update(&mut claims);
    encode(
        &Header::new(Algorithm::EdDSA),
        &claims,
        service.encoding_key.as_ref().unwrap(),
    )
    .unwrap()
}

#[test]
fn ed25519_roundtrip_preserves_actor_and_app() {
    let (issuer, verifier) = ed_services();
    let token = issuer
        .generate_with_ed25519("employee-7", Some("env-a"), "control", "flare-internal")
        .unwrap();
    let claims = verifier
        .validate_ed25519_with_use(&token, "control", "flare-internal")
        .unwrap();
    assert_eq!(claims.sub, "employee-7");
    assert_eq!(claims.app_id.as_deref(), Some("env-a"));
    assert_eq!(claims.exp - claims.iat, 60);
    assert_eq!(
        jsonwebtoken::decode_header(&token).unwrap().alg,
        Algorithm::EdDSA
    );
}

#[test]
fn ed25519_rejects_wrong_audience_use_issuer_and_key() {
    let (issuer, verifier) = ed_services();
    let token = issuer
        .generate_with_ed25519("employee", None, "control", "flare-internal")
        .unwrap();
    assert!(
        verifier
            .validate_ed25519_with_use(&token, "control", "other-aud")
            .is_err()
    );
    assert!(
        verifier
            .validate_ed25519_with_use(&token, "access", "flare-internal")
            .is_err()
    );
    let wrong_issuer = custom_ed_token(&issuer, |c| c["iss"] = "attacker".into());
    assert!(
        verifier
            .validate_ed25519_with_use(&wrong_issuer, "control", "flare-internal")
            .is_err()
    );
    let other_key = SigningKey::from_bytes(&[43; 32])
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    let other = TokenService::from_ed25519_public_key(&other_key, "test-issuer").unwrap();
    assert!(
        other
            .validate_ed25519_with_use(&token, "control", "flare-internal")
            .is_err()
    );
}

#[test]
fn ed25519_rejects_expired_future_and_missing_claims_without_leeway() {
    let (issuer, verifier) = ed_services();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    for field in ["exp", "iat", "iss", "sub", "aud", "token_use", "jti"] {
        let token = custom_ed_token(&issuer, |c| {
            c.as_object_mut().unwrap().remove(field);
        });
        assert!(
            verifier
                .validate_ed25519_with_use(&token, "control", "flare-internal")
                .is_err(),
            "accepted missing {field}"
        );
    }
    for exp in [now - 1, now] {
        let token = custom_ed_token(&issuer, |c| {
            c["iat"] = (now - 60).into();
            c["exp"] = exp.into();
        });
        assert!(
            verifier
                .validate_ed25519_with_use(&token, "control", "flare-internal")
                .is_err()
        );
    }
    let token = custom_ed_token(&issuer, |c| c["iat"] = (now + 30).into());
    assert!(
        verifier
            .validate_ed25519_with_use(&token, "control", "flare-internal")
            .is_err()
    );
}

#[test]
fn ed25519_rejects_payload_tampering_and_hmac_confusion() {
    let (issuer, verifier) = ed_services();
    let token = issuer
        .generate_with_ed25519("employee", None, "control", "flare-internal")
        .unwrap();
    let mut parts: Vec<String> = token.split('.').map(str::to_owned).collect();
    parts[1] = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"sub":"attacker"}"#);
    assert!(
        verifier
            .validate_ed25519_with_use(&parts.join("."), "control", "flare-internal")
            .is_err()
    );
    let hmac = TokenService::new("test-secret", "test-issuer", 60)
        .generate_token_with_use(
            "attacker",
            None,
            None,
            Duration::from_secs(60),
            Some("control"),
        )
        .unwrap();
    assert!(
        verifier
            .validate_ed25519_with_use(&hmac, "control", "flare-internal")
            .is_err()
    );
    assert!(
        verifier
            .generate_with_ed25519("employee", None, "control", "flare-internal")
            .is_err()
    );
    assert!(issuer.generate_token("employee", None, None).is_err());
    assert!(issuer.validate_token(&hmac).is_err());
}

#[test]
fn ed25519_accepts_base64_key_documents_and_rejects_malformed_keys() {
    let key = SigningKey::from_bytes(&[42; 32]);
    let private = STANDARD.encode(key.to_pkcs8_der().unwrap().as_bytes());
    let public = STANDARD.encode(
        key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    );
    let issuer = TokenService::from_ed25519_private_key(&private, "test-issuer", 60).unwrap();
    let verifier = TokenService::from_ed25519_public_key(&public, "test-issuer").unwrap();
    let token = issuer
        .generate_with_ed25519("employee", None, "control", "flare-internal")
        .unwrap();
    assert!(
        verifier
            .validate_ed25519_with_use(&token, "control", "flare-internal")
            .is_ok()
    );
    for material in ["", "not-base64", "c2hvcnQ="] {
        assert!(TokenService::from_ed25519_private_key(material, "test", 60).is_err());
        assert!(TokenService::from_ed25519_public_key(material, "test").is_err());
    }
    assert!(hmac_verifier_factory(&Algorithm::EdDSA, &DecodingKey::from_ed_der(&[0; 4])).is_err());
}

#[test]
fn hs256_token_roundtrip_uses_hmac_provider() {
    let service = TokenService::new("insecure-secret", "flare-im-core", 3600);
    let token = service
        .generate_token("user-1", Some("device-1"), Some("app-1"))
        .expect("token should be generated with HMAC provider");

    let claims = service
        .validate_token(&token)
        .expect("token should be validated with HMAC provider");

    assert_eq!(claims.sub, "user-1");
    assert_eq!(claims.iss, "flare-im-core");
    assert_eq!(claims.device_id.as_deref(), Some("device-1"));
    assert_eq!(claims.app_id.as_deref(), Some("app-1"));
}

#[test]
fn normal_access_validation_rejects_refresh_and_control_tokens() {
    let service = TokenService::new("insecure-secret", "flare-im-core", 3600);
    let access = service
        .generate_token("user-1", Some("device-1"), Some("app-1"))
        .unwrap();
    let refresh = service
        .generate_refresh_token("user-1", Some("device-1"), Some("app-1"))
        .unwrap();
    let control = service
        .generate_token_with_use(
            "operator-1",
            None,
            Some("app-1"),
            Duration::from_secs(60),
            Some("control"),
        )
        .unwrap();

    assert!(service.validate_access_token(&access).is_ok());
    assert!(service.validate_access_token(&refresh).is_err());
    assert!(service.validate_access_token(&control).is_err());
}
