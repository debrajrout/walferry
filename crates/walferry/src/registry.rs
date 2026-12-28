//! A client for Confluent's schema registry, and the others that speak its language.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, anyhow, bail};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::json;
use ureq::Agent;
use ureq::tls::{Certificate, RootCerts, TlsConfig};

use crate::config::SchemaRegistry;

/// How long to try before the run ends, reports the problem, and starts over.
const TRY_FOR: Duration = Duration::from_secs(12);

pub struct Registry {
    agent: Agent,
    url: String,
    login: Option<String>,
    register: bool,
    /// The newest schema of each subject and its number.
    known: HashMap<String, (String, u32)>,
}

#[derive(Deserialize)]
struct Answer {
    id: u32,
}

#[derive(Deserialize)]
struct Refusal {
    message: String,
}

impl Registry {
    pub fn new(cfg: &SchemaRegistry) -> Result<Self> {
        let roots = match &cfg.ca_file {
            None => RootCerts::WebPki,
            Some(path) => {
                let pem = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
                let all: Vec<_> = ureq::tls::parse_pem(&pem)
                    .filter_map(|item| match item {
                        Ok(ureq::tls::PemItem::Certificate(c)) => Some(Ok(c)),
                        Ok(_) => None,
                        Err(e) => Some(Err(e)),
                    })
                    .collect::<Result<Vec<Certificate<'static>>, _>>()
                    .with_context(|| format!("reading {}", path.display()))?;
                if all.is_empty() {
                    bail!("{} holds no certificate", path.display());
                }
                RootCerts::new_with_certs(&all)
            }
        };
        let agent = Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(8)))
            .http_status_as_error(false)
            .tls_config(TlsConfig::builder().root_certs(roots).build())
            .build()
            .into();
        let login = match &cfg.user {
            None => None,
            Some(user) => {
                let both = format!("{user}:{}", cfg.password()?);
                Some(format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(both)))
            }
        };
        Ok(Self {
            agent,
            url: cfg.url.trim_end_matches('/').to_owned(),
            login,
            register: cfg.register,
            known: HashMap::new(),
        })
    }

    /// The number of a schema. Registers it if it is new.
    pub async fn id(&mut self, subject: &str, schema: &str) -> Result<u32> {
        if let Some((known, id)) = self.known.get(subject)
            && known == schema
        {
            return Ok(*id);
        }
        let url = format!("{}/subjects/{subject}{}", self.url, if self.register { "/versions" } else { "" });
        let body = json!({ "schema": schema }).to_string();
        let started = Instant::now();
        let mut wait = Duration::from_millis(100);
        let id = loop {
            let (agent, login, url, body) =
                (self.agent.clone(), self.login.clone(), url.clone(), body.clone());
            let answer = tokio::task::spawn_blocking(move || {
                let mut request =
                    agent.post(url).header("Content-Type", "application/vnd.schemaregistry.v1+json");
                if let Some(login) = login {
                    request = request.header("Authorization", login);
                }
                let mut response = request.send(body)?;
                Ok::<_, ureq::Error>((response.status().as_u16(), response.body_mut().read_to_string()?))
            })
            .await
            .context("a call to the schema registry was interrupted")?;
            let problem = match answer {
                Ok((200..=299, text)) => {
                    break serde_json::from_str::<Answer>(&text)
                        .with_context(|| format!("the schema registry's answer for {subject}"))?
                        .id;
                }
                Ok((status, text)) => {
                    let why = serde_json::from_str::<Refusal>(&text).map_or(text, |r| r.message);
                    let why: String = why.chars().take(600).collect();
                    match status {
                        409 => bail!(
                            "the schema registry says that the new columns of {subject} do not fit the old ones; allow it there by changing the compatibility of this subject, and walferry goes on by itself: {why}"
                        ),
                        404 if !self.register => bail!(
                            "the schema registry does not have this schema for {subject}, and `register = false`: {schema}"
                        ),
                        429 | 500.. => anyhow!("status {status}: {why}"),
                        _ => bail!("the schema registry refused {subject} with status {status}: {why}"),
                    }
                }
                Err(e) => e.into(),
            };
            if started.elapsed() + wait > TRY_FOR {
                return Err(problem).with_context(|| format!("asking the schema registry for {subject}"));
            }
            tokio::time::sleep(wait).await;
            wait *= 2;
        };
        self.known.insert(subject.to_owned(), (schema.to_owned(), id));
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};

    /// Answers one request after the other, and returns what was asked.
    fn server(answers: Vec<(u16, &'static str)>) -> (String, std::thread::JoinHandle<Vec<String>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let asked = std::thread::spawn(move || {
            let mut asked = Vec::new();
            for (status, body) in answers {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let (mut head, mut size) = (String::new(), 0);
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                        size = n.trim().parse().unwrap();
                    }
                    if line.trim().is_empty() {
                        break;
                    }
                    head += &line;
                }
                let mut text = vec![0; size];
                reader.read_exact(&mut text).unwrap();
                asked.push(format!("{head}\n{}", String::from_utf8(text).unwrap()));
                write!(
                    stream,
                    "HTTP/1.1 {status} x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
            asked
        });
        (url, asked)
    }

    fn registry(url: &str, more: &str) -> Registry {
        let text = format!(
            "[kafka]\nbrokers = \"b\"\n[schema_registry]\nurl = {url:?}\nuser = \"u\"\npassword = \"p\"\n{more}\n\
             [[pipeline]]\nname = \"a\"\nslot = \"a\"\npublication = \"a\"\ntopic_prefix = \"a\"\n\
             postgres = {{ host = \"h\", database = \"d\", user = \"u\", password = \"p\" }}"
        );
        Registry::new(&Config::parse(&text).unwrap().schema_registry.unwrap()).unwrap()
    }

    #[tokio::test]
    async fn asks_once_tries_again_and_logs_in() {
        let (url, asked) = server(vec![(503, "busy"), (200, "{\"id\": 7}"), (200, "{\"id\": 8}")]);
        let mut r = registry(&url, "");
        assert_eq!(r.id("t-value", "\"int\"").await.unwrap(), 7);
        assert_eq!(r.id("t-value", "\"int\"").await.unwrap(), 7, "from memory");
        assert_eq!(r.id("t-value", "\"long\"").await.unwrap(), 8);
        let asked = asked.join().unwrap();
        assert!(asked[1].starts_with("POST /subjects/t-value/versions "), "{}", asked[1]);
        assert!(asked[1].contains("Basic dTpw"), "{}", asked[1]);
        assert!(asked[1].ends_with(r#"{"schema":"\"int\""}"#), "{}", asked[1]);
    }

    #[tokio::test]
    async fn refusals_say_what_to_do() {
        let (url, asked) = server(vec![
            (409, "{\"error_code\": 409, \"message\": \"READER_FIELD\"}"),
            (404, "{\"message\": \"no\"}"),
            (401, "who?"),
        ]);
        let mut r = registry(&url, "register = false");
        let mut error = async || format!("{:#}", r.id("t-value", "\"int\"").await.unwrap_err());
        let first = error().await;
        assert!(first.contains("compatibility") && first.contains("READER_FIELD"), "{first}");
        assert!(error().await.contains("register = false"));
        assert!(error().await.contains("status 401"));
        assert!(asked.join().unwrap()[0].starts_with("POST /subjects/t-value "));
    }
}
