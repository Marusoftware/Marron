//! Small tenant-bound credential vault used by discovery backends.
//!
//! The database stores only AES-256-GCM ciphertext and a random nonce. The
//! master key is supplied out of band through MARRON_CREDENTIAL_MASTER_KEY or
//! MARRON_CREDENTIAL_MASTER_KEY_FILE and is never persisted by Marron.

use std::{env, fmt, fs};

use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use serde_json::Value;
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

const KEY_LENGTH: usize = 32;
const NONCE_LENGTH: usize = 12;
const MAX_CREDENTIAL_BYTES: usize = 16 * 1024;

pub struct EncryptedCredential {
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
}

#[derive(Clone)]
pub struct SecretValue(Value);

impl SecretValue {
    pub fn expose(&self) -> &Value {
        &self.0
    }

    pub fn redact_string(&self, text: &mut String) {
        let mut secrets = Vec::new();
        collect_strings(&self.0, &mut secrets);
        secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
        secrets.dedup();
        *text = redact_text(text, &secrets);
    }

    pub fn redact(&self, value: &mut Value) {
        match value {
            Value::String(text) => self.redact_string(text),
            Value::Array(items) => items.iter_mut().for_each(|item| self.redact(item)),
            Value::Object(items) => items.values_mut().for_each(|item| self.redact(item)),
            _ => {}
        }
    }
}

fn redact_text(text: &str, secrets: &[&str]) -> String {
    let mut redacted = String::with_capacity(text.len());
    let mut offset = 0;
    while offset < text.len() {
        let remainder = &text[offset..];
        if let Some(secret) = secrets
            .iter()
            .copied()
            .find(|secret| !secret.is_empty() && remainder.starts_with(secret))
        {
            redacted.push_str("[REDACTED]");
            offset += secret.len();
        } else {
            let character = remainder
                .chars()
                .next()
                .expect("offset is always a UTF-8 character boundary");
            redacted.push(character);
            offset += character.len_utf8();
        }
    }
    redacted
}

fn collect_strings<'a>(value: &'a Value, output: &mut Vec<&'a str>) {
    match value {
        Value::String(text) => output.push(text),
        Value::Array(items) => items.iter().for_each(|item| collect_strings(item, output)),
        Value::Object(items) => items
            .values()
            .for_each(|item| collect_strings(item, output)),
        _ => {}
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SecretValue")
            .field(&"[REDACTED]")
            .finish()
    }
}

impl Drop for SecretValue {
    fn drop(&mut self) {
        zeroize_json(&mut self.0);
    }
}

fn zeroize_json(value: &mut Value) {
    match value {
        Value::String(text) => text.zeroize(),
        Value::Array(items) => items.iter_mut().for_each(zeroize_json),
        Value::Object(items) => items.values_mut().for_each(zeroize_json),
        _ => {}
    }
    *value = Value::Null;
}

pub struct CredentialVault {
    key: aead::LessSafeKey,
    random: SystemRandom,
}

impl CredentialVault {
    pub fn from_env() -> Result<Option<Self>, String> {
        let encoded = if let Ok(path) = env::var("MARRON_CREDENTIAL_MASTER_KEY_FILE") {
            let metadata = fs::metadata(&path).map_err(|_| "credential key file is unavailable")?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o077 != 0 {
                    return Err("credential key file permissions must be 0600 or stricter".into());
                }
            }
            fs::read_to_string(path).map_err(|_| "credential key file is unreadable")?
        } else {
            match env::var("MARRON_CREDENTIAL_MASTER_KEY") {
                Ok(value) => value,
                Err(_) => return Ok(None),
            }
        };
        let encoded = encoded.trim();
        if encoded.len() != KEY_LENGTH * 2 || !encoded.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(
                "MARRON_CREDENTIAL_MASTER_KEY must be exactly 64 hexadecimal characters".into(),
            );
        }
        let mut key_bytes = [0_u8; KEY_LENGTH];
        for (index, chunk) in encoded.as_bytes().chunks_exact(2).enumerate() {
            let high = (chunk[0] as char)
                .to_digit(16)
                .ok_or("invalid credential key")?;
            let low = (chunk[1] as char)
                .to_digit(16)
                .ok_or("invalid credential key")?;
            key_bytes[index] = ((high << 4) | low) as u8;
        }
        let unbound = aead::UnboundKey::new(&aead::AES_256_GCM, &key_bytes)
            .map_err(|_| "could not initialize credential encryption")?;
        key_bytes.fill(0);
        Ok(Some(Self {
            key: aead::LessSafeKey::new(unbound),
            random: SystemRandom::new(),
        }))
    }

    #[cfg(test)]
    pub fn new_for_test(key_bytes: [u8; KEY_LENGTH]) -> Self {
        let unbound = aead::UnboundKey::new(&aead::AES_256_GCM, &key_bytes)
            .expect("AES-256-GCM accepts a 32 byte key");
        Self {
            key: aead::LessSafeKey::new(unbound),
            random: SystemRandom::new(),
        }
    }

    pub fn encrypt(
        &self,
        tenant_id: Uuid,
        credential: &Value,
    ) -> Result<EncryptedCredential, String> {
        if !credential.is_object() {
            return Err("credential payload must be a JSON object".into());
        }
        let mut ciphertext = serde_json::to_vec(credential)
            .map_err(|_| "credential payload could not be serialized")?;
        if ciphertext.is_empty() || ciphertext.len() > MAX_CREDENTIAL_BYTES {
            ciphertext.zeroize();
            return Err("credential payload must be at most 16 KiB".into());
        }
        let mut nonce = [0_u8; NONCE_LENGTH];
        if self.random.fill(&mut nonce).is_err() {
            ciphertext.zeroize();
            return Err("could not generate an encryption nonce".into());
        }
        if self
            .key
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(tenant_id.as_bytes()),
                &mut ciphertext,
            )
            .is_err()
        {
            ciphertext.zeroize();
            return Err("credential encryption failed".into());
        }
        Ok(EncryptedCredential {
            ciphertext,
            nonce: nonce.to_vec(),
        })
    }

    pub fn decrypt(
        &self,
        tenant_id: Uuid,
        encrypted: &[u8],
        nonce: &[u8],
    ) -> Result<SecretValue, String> {
        if nonce.len() != NONCE_LENGTH {
            return Err("stored credential nonce is invalid".into());
        }
        let mut nonce_bytes = [0_u8; NONCE_LENGTH];
        nonce_bytes.copy_from_slice(nonce);
        let mut plaintext = Zeroizing::new(encrypted.to_vec());
        let opened = self
            .key
            .open_in_place(
                aead::Nonce::assume_unique_for_key(nonce_bytes),
                aead::Aad::from(tenant_id.as_bytes()),
                &mut plaintext,
            )
            .map_err(|_| "credential decryption failed or tenant binding did not match")?;
        let parsed = serde_json::from_slice(opened);
        plaintext.fill(0);
        let parsed = parsed.map_err(|_| "decrypted credential payload is invalid")?;
        Ok(SecretValue(parsed))
    }
}

#[cfg(test)]
mod tests {
    use super::CredentialVault;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn encrypts_credentials_and_binds_them_to_the_tenant() {
        let vault = CredentialVault::new_for_test([7; 32]);
        let tenant_id = Uuid::new_v4();
        let encrypted = vault
            .encrypt(
                tenant_id,
                &json!({"username":"operator","password":"secret-value","short":"abc"}),
            )
            .unwrap();
        assert_ne!(
            encrypted.ciphertext,
            br#"{"username":"operator","password":"secret-value"}"#
        );
        let decrypted = vault
            .decrypt(tenant_id, &encrypted.ciphertext, &encrypted.nonce)
            .unwrap();
        assert_eq!(decrypted.expose()["password"], "secret-value");
        assert!(!format!("{decrypted:?}").contains("secret-value"));
        let mut discovered = json!({"banner":"connected with secret-value", "short":"abc"});
        decrypted.redact(&mut discovered);
        assert_eq!(discovered["banner"], "connected with [REDACTED]");
        let mut short_value = "abc".to_owned();
        decrypted.redact_string(&mut short_value);
        assert_eq!(short_value, "[REDACTED]");
        assert!(
            vault
                .decrypt(Uuid::new_v4(), &encrypted.ciphertext, &encrypted.nonce)
                .is_err()
        );
    }

    #[test]
    fn redacts_short_embedded_overlapping_and_unicode_secrets_once() {
        let vault = CredentialVault::new_for_test([19; 32]);
        let tenant_id = Uuid::new_v4();
        let encrypted = vault
            .encrypt(
                tenant_id,
                &json!({
                    "one": "x",
                    "two": "ab",
                    "three": "abc",
                    "four": "abcd",
                    "overlap": "bc",
                    "unicode": "秘密🗝",
                    "empty": ""
                }),
            )
            .unwrap();
        let secrets = vault
            .decrypt(tenant_id, &encrypted.ciphertext, &encrypted.nonce)
            .unwrap();

        let mut text = "x|ab|abc|abcd|bc|秘密🗝|authentication failed: abc".to_owned();
        secrets.redact_string(&mut text);
        assert_eq!(
            text,
            "[REDACTED]|[REDACTED]|[REDACTED]|[REDACTED]|[REDACTED]|[REDACTED]|authentication failed: [REDACTED]"
        );

        let mut streams = json!({
            "stdout": "connected x with ab",
            "stderr": "authentication failure: 秘密🗝",
            "empty": "nothing to redact"
        });
        secrets.redact(&mut streams);
        assert_eq!(streams["stdout"], "connected [REDACTED] with [REDACTED]");
        assert_eq!(streams["stderr"], "authentication failure: [REDACTED]");
        assert_eq!(streams["empty"], "nothing to redact");
    }
}
