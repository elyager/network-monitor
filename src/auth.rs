use crate::db::Database;
use anyhow::{Context, Result};
use argon2::password_hash::SaltString;
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use chrono::Utc;
use hmac::{Hmac, Mac};
use rand::RngCore;
use rand::rngs::OsRng;
use sha2::Sha256;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

pub const SESSION_COOKIE_NAME: &str = "netmon_session";
const SETTING_PASSWORD_HASH: &str = "admin_password_hash";
const SETTING_SESSION_SECRET: &str = "session_secret";

#[derive(Clone)]
pub struct AuthManager {
    db: Database,
    admin_username: String,
    session_days: i64,
    secret: Vec<u8>,
    rate_limit: Arc<Mutex<HashMap<String, Vec<Instant>>>>,
}

impl AuthManager {
    pub fn new(db: Database, admin_username: String, session_days: i64) -> Result<Self> {
        let secret = match db.get_setting(SETTING_SESSION_SECRET)? {
            Some(hex_str) => hex::decode(&hex_str).context("invalid session_secret hex in db")?,
            None => {
                let mut bytes = vec![0u8; 32];
                OsRng.fill_bytes(&mut bytes);
                db.set_setting(SETTING_SESSION_SECRET, &hex::encode(&bytes))?;
                bytes
            }
        };

        Ok(Self {
            db,
            admin_username,
            session_days,
            secret,
            rate_limit: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn admin_username(&self) -> &str {
        &self.admin_username
    }

    pub fn has_password(&self) -> Result<bool> {
        Ok(self.db.get_setting(SETTING_PASSWORD_HASH)?.is_some())
    }

    pub fn set_password(&self, password: &str) -> Result<()> {
        let salt = SaltString::generate(&mut OsRng);
        let hash = Argon2::default()
            .hash_password(password.as_bytes(), &salt)
            .map_err(|e| anyhow::anyhow!("argon2 hash failed: {e}"))?
            .to_string();
        self.db.set_setting(SETTING_PASSWORD_HASH, &hash)?;
        Ok(())
    }

    pub fn verify_credentials(&self, username: &str, password: &str) -> Result<bool> {
        let user_ok: bool = username
            .as_bytes()
            .ct_eq(self.admin_username.as_bytes())
            .into();
        if !user_ok {
            return Ok(false);
        }
        let Some(stored_hash) = self.db.get_setting(SETTING_PASSWORD_HASH)? else {
            return Ok(false);
        };
        let parsed = PasswordHash::new(&stored_hash)
            .map_err(|e| anyhow::anyhow!("corrupt password hash in db: {e}"))?;
        Ok(Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok())
    }

    pub fn is_rate_limited(&self, client_ip: &str) -> bool {
        let mut map = self.rate_limit.lock().expect("rate limit lock poisoned");
        let now = Instant::now();
        let window = Duration::from_secs(300);
        let entry = map.entry(client_ip.to_string()).or_default();
        entry.retain(|t| now.duration_since(*t) < window);
        entry.len() >= 10
    }

    pub fn record_failed_attempt(&self, client_ip: &str) {
        let mut map = self.rate_limit.lock().expect("rate limit lock poisoned");
        map.entry(client_ip.to_string())
            .or_default()
            .push(Instant::now());
    }

    pub fn clear_failed_attempts(&self, client_ip: &str) {
        let mut map = self.rate_limit.lock().expect("rate limit lock poisoned");
        map.remove(client_ip);
    }

    pub fn create_session_token(&self) -> String {
        let exp = Utc::now().timestamp() + self.session_days * 86_400;
        let payload = format!("{}.{}", self.admin_username, exp);
        let sig = self.sign(&payload);
        format!("{payload}.{sig}")
    }

    pub fn validate_session_token(&self, token: &str) -> bool {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return false;
        }
        let (user, exp_str, sig_hex) = (parts[0], parts[1], parts[2]);
        if user != self.admin_username {
            return false;
        }
        let Ok(exp) = exp_str.parse::<i64>() else {
            return false;
        };
        if exp < Utc::now().timestamp() {
            return false;
        }
        let payload = format!("{user}.{exp_str}");
        let expected = self.sign(&payload);
        let Ok(got_bytes) = hex::decode(sig_hex) else {
            return false;
        };
        let Ok(exp_bytes) = hex::decode(&expected) else {
            return false;
        };
        got_bytes.as_slice().ct_eq(exp_bytes.as_slice()).into()
    }

    pub fn session_max_age_secs(&self) -> i64 {
        self.session_days * 86_400
    }

    fn sign(&self, payload: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(&self.secret).expect("HMAC key valid");
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }
}

pub fn extract_cookie(cookie_header: &str, name: &str) -> Option<String> {
    for part in cookie_header.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim() == name
        {
            return Some(v.trim().to_string());
        }
    }
    None
}
