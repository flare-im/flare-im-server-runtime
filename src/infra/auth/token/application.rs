use anyhow::{Result, anyhow, ensure};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{DecodePrivateKey, EncodePrivateKey},
};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::Serialize;

use super::{AudienceClaims, TokenClaims, key_document};

/// An access-token issuer whose key and session identifier are carried on the wire.
pub struct ApplicationTokenSigner {
    header: Header,
    signing_key: EncodingKey,
    public_key: [u8; 32],
}

impl ApplicationTokenSigner {
    pub fn new(material: &str, key_id: &str) -> Result<Self> {
        ensure!(
            super::super::valid_kid(key_id),
            "invalid application token key id"
        );
        let document = key_document(material)?;
        let key = if document.starts_with(b"-----BEGIN ") {
            SigningKey::from_pkcs8_pem(std::str::from_utf8(&document)?)
        } else {
            SigningKey::from_pkcs8_der(&document)
        }
        .map_err(|_| anyhow!("invalid application token signing key"))?;
        let mut header = Header::new(Algorithm::EdDSA);
        header.kid = Some(key_id.into());
        Ok(Self {
            header,
            signing_key: EncodingKey::from_ed_der(key.to_pkcs8_der()?.as_bytes()),
            public_key: key.verifying_key().to_bytes(),
        })
    }

    pub fn public_key(&self) -> [u8; 32] {
        self.public_key
    }

    pub fn sign(&self, claims: TokenClaims, audience: &str, session_id: &str) -> Result<String> {
        #[derive(Serialize)]
        struct SessionClaims<'a> {
            #[serde(flatten)]
            audience: AudienceClaims,
            sid: &'a str,
        }

        super::install_hmac_jwt_provider();
        Ok(encode(
            &self.header,
            &SessionClaims {
                audience: AudienceClaims {
                    claims,
                    aud: audience.into(),
                },
                sid: session_id,
            },
            &self.signing_key,
        )?)
    }
}
