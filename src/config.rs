use std::{env, fs, net::SocketAddr};

pub struct Config {
    pub listen_addr: SocketAddr,
    pub database_url: String,
    pub log_level: String,
    pub bootstrap_username: Option<String>,
    pub bootstrap_password: Option<String>,
}

impl Config {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let listen_addr = env::var("MARRON_LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
        let database_url = env::var("MARRON_DATABASE_URL")?;
        let log_level = env::var("MARRON_LOG_LEVEL").unwrap_or_else(|_| "info".into());
        let bootstrap_username = optional_secret(
            "MARRON_BOOTSTRAP_USERNAME_FILE",
            "MARRON_BOOTSTRAP_USERNAME",
        )?;
        let bootstrap_password = optional_secret(
            "MARRON_BOOTSTRAP_PASSWORD_FILE",
            "MARRON_BOOTSTRAP_PASSWORD",
        )?;

        Ok(Self {
            listen_addr: listen_addr.parse()?,
            database_url,
            log_level,
            bootstrap_username,
            bootstrap_password,
        })
    }
}

fn optional_secret(
    file_variable: &str,
    value_variable: &str,
) -> Result<Option<String>, std::io::Error> {
    if let Ok(path) = env::var(file_variable) {
        read_secret_file(&path)
    } else {
        Ok(non_empty_secret(
            env::var(value_variable).unwrap_or_default(),
        ))
    }
}

fn read_secret_file(path: &str) -> Result<Option<String>, std::io::Error> {
    Ok(non_empty_secret(fs::read_to_string(path)?))
}

fn non_empty_secret(value: String) -> Option<String> {
    let value = value.trim_end_matches(['\r', '\n']).to_owned();
    (!value.is_empty()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::read_secret_file;
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn bootstrap_secret_file_uses_only_trailing_line_endings_as_delimiters() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("marron-secret-{unique}"));
        fs::write(&path, "  pass phrase  \r\n").unwrap();
        assert_eq!(
            read_secret_file(path.to_str().unwrap()).unwrap(),
            Some("  pass phrase  ".into())
        );
        fs::write(&path, "\n").unwrap();
        assert_eq!(read_secret_file(path.to_str().unwrap()).unwrap(), None);
        fs::remove_file(path).unwrap();
    }
}
