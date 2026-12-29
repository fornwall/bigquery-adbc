//! Credentials described by a Google Cloud JSON document: the one `bigquery.auth.credentials`
//! supplies, or the machine's Application Default Credentials.
//!
//! No error quotes a document or a path to one. A path is no safer than a document, since a misplaced
//! key or token looks like one.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::Duration;

use adbc_core::error::{Error, Result, Status};
use serde_json::Value;

use super::DatabaseConfig;
use super::credentials::quota_project;
use super::endpoints::{IAM_CREDENTIALS, OAUTH, STS, plain_authority};
use super::external_account::impersonation_principal;
use super::token::exchange::{Exchange, REQUEST_LIMIT};
use super::token::external_account::on_own_thread;
use super::token::grant::{Grant, Kind, Supplier, text};
use crate::diag::diag;
use crate::error::{ADC_REMEDY, TokenSource, error, invalid_argument, unreadable_file};
use crate::identifiers::ProjectIdentifier;
use crate::lock;
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O, CredentialsType, StringEnum as _, enum_names};

/// The largest credential document, and the largest subject-token file a URI may name. Both are a
/// few KiB; the limit keeps a path such as `/dev/zero` from filling memory.
const FILE_LIMIT: u64 = 1024 * 1024;

/// Bounds the reading of a credential document while a connection opens. [`Exchange::read_file`] has the
/// same limit for what is read later.
const READ_LIMIT: Duration = if cfg!(test) {
    Duration::from_secs(2)
} else {
    REQUEST_LIMIT
};

/// The credentials `bigquery.auth.credentials` describes, and the service account they act as, if
/// the document names one.
pub(super) fn json_credentials(settings: &DatabaseConfig) -> Result<(Supplier, Option<Arc<str>>)> {
    let configured = settings.required(O::AuthenticationCredentials)?;
    let parsed = if settings.authentication_type == AuthenticationType::JsonCredentialFile {
        let text = read_file_in_time(Path::new(&*configured), settings.credentials_from_uri).map_err(|source| {
            let message = format!(
                "BigQuery option bigquery.auth.credentials names a JSON credential file that could not be read (value \
                 not echoed): {source}; set it to the path of a readable file, or set bigquery.auth_type to \
                 \"json_credential_string\" to pass the document itself"
            );
            unreadable_file(message, &source)
        })?;
        parse(&text)
    } else {
        parse(&configured).map_err(|reason| {
            format!("{reason}; if the option names a file, set bigquery.auth_type to \"json_credential_file\"")
        })
    };
    let document = parsed.map_err(|reason| unusable_document(&reason))?;
    check_type(settings, &document)?;
    check_document(settings, &document, "")?;

    let supplier = described(settings, TokenSource::JsonDocument, &document);
    Ok((
        supplier.map_err(|reason| unusable_document(&reason))?,
        principal(&document),
    ))
}

fn unusable_document(reason: &str) -> Error {
    invalid_argument(format!(
        "the JSON credential document in BigQuery option bigquery.auth.credentials cannot be used: {reason}"
    ))
}

/// The machine's Application Default Credentials, and the service account they act as, if a
/// document names one: from the file `GOOGLE_APPLICATION_CREDENTIALS` names, or else the one `gcloud`
/// writes, or else the metadata server (<https://google.aip.dev/auth/4110>).
///
/// Credentials that are refused are read again only from the source they came from: after
/// `gcloud auth application-default revoke`, the metadata server would be another identity.
pub(super) fn application_default_credentials(settings: &DatabaseConfig) -> Result<(Supplier, Option<Arc<str>>)> {
    let mut settings = settings.clone();
    if settings.quota_project.is_none() {
        let project = std::env::var("GOOGLE_CLOUD_QUOTA_PROJECT").unwrap_or_default();
        settings.quota_project = ProjectIdentifier::try_new(project);
    }
    let variable = std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").filter(|path| !path.is_empty());
    if let Some(path) = variable {
        let name = "the file the GOOGLE_APPLICATION_CREDENTIALS environment variable names";
        return ambient_file_credentials(&settings, path.into(), name);
    }
    if let Some(path) = gcloud_file() {
        let name = "the file `gcloud auth application-default login` writes";
        return ambient_file_credentials(&settings, path, name);
    }
    let host = std::env::var("GCE_METADATA_HOST").ok().filter(|host| !host.is_empty());
    let supplier = Supplier::Grant(Grant {
        kind: Kind::MetadataServer {
            host: host.unwrap_or_else(|| "metadata.google.internal".to_owned()),
            universe: OnceLock::new(),
        },
        source: TokenSource::MetadataServer,
        scopes: settings.configured_scopes().to_vec(),
        quota_project: quota_project(&settings)?,
        universe: None,
    });
    Ok((supplier, None))
}

/// The credentials in the file at `path`, which an error calls `name`.
///
/// The document is the machine owner's own configuration, so none of the checks apply that one from
/// `bigquery.auth.credentials` has to pass.
pub(super) fn ambient_file_credentials(
    settings: &DatabaseConfig,
    path: PathBuf,
    name: &'static str,
) -> Result<(Supplier, Option<Arc<str>>)> {
    let read = || {
        let text = read_file_in_time(&path, false).map_err(|error| error.to_string())?;
        let document = parse(&text)?;
        let supplier = described(settings, TokenSource::AmbientFile(name), &document)?;
        Ok((text, supplier, principal(&document)))
    };
    let (text, supplier, principal) = read().map_err(|reason: String| unusable_adc(name, &reason))?;
    let file = AmbientFile {
        settings: settings.clone(),
        path,
        name,
        current: Mutex::new((text, Arc::new(supplier))),
    };
    Ok((Supplier::File(Box::new(file)), principal))
}

/// Application Default Credentials in a file, which a new `gcloud auth application-default login`
/// can replace while the database is open.
pub(super) struct AmbientFile {
    settings: DatabaseConfig,
    path: PathBuf,
    /// What an error calls the file.
    name: &'static str,
    /// The text of the document in use, and what it describes.
    current: Mutex<(String, Arc<Supplier>)>,
}

impl AmbientFile {
    pub(super) fn supplier(&self) -> Arc<Supplier> {
        lock(&self.current).1.clone()
    }

    /// Reads the file again, and tells whether it describes other credentials now.
    pub(super) async fn reread(&self, exchange: &Exchange) -> bool {
        // A pipe has nothing more to read, and would block.
        let read = exchange.read_file(&self.path, true).await;
        let read = read.map_err(|error| error.to_string());
        if read.as_ref().is_ok_and(|text| *text == lock(&self.current).0) {
            return false;
        }
        let described = read.and_then(|text| {
            let supplier = described(&self.settings, TokenSource::AmbientFile(self.name), &parse(&text)?)?;
            Ok((text, Arc::new(supplier)))
        });
        match described {
            Ok(described) => *lock(&self.current) = described,
            Err(reason) => {
                diag!(
                    Warn,
                    "could not read refused credentials again from {}: {reason}",
                    self.name
                );
                return false;
            }
        }
        true
    }
}

/// The file `gcloud auth application-default login` writes, unless it does not exist.
///
/// One that cannot be looked up is not skipped: it could be an identity the user means to use.
fn gcloud_file() -> Option<PathBuf> {
    let directory = if cfg!(windows) {
        PathBuf::from(std::env::var_os("APPDATA")?).join("gcloud")
    } else {
        PathBuf::from(std::env::var_os("HOME")?).join(".config/gcloud")
    };
    let path = directory.join("application_default_credentials.json");
    (!matches!(path.try_exists(), Ok(false))).then_some(path)
}

fn unusable_adc(name: &str, reason: &str) -> Error {
    let message = format!("Application Default Credentials could not be read from {name}: {reason}; {ADC_REMEDY}");
    error(message, Status::Unauthenticated)
}

/// [`read_file`] for a connection that opens, within [`READ_LIMIT`].
///
/// A pipe, such as that of a shell's `<(command)`, may never be written, and a network mount may not
/// answer. The read then keeps its thread, for which nothing waits. That is not a thread of the runtime,
/// which has a limited number of them.
fn read_file_in_time(path: &Path, regular_only: bool) -> io::Result<String> {
    let path = path.to_owned();
    let (sender, answer) = mpsc::channel();
    on_own_thread(Box::new(move || {
        let _ = sender.send(read_file(&path, regular_only));
    }))?;
    answer.recv_timeout(READ_LIMIT).unwrap_or_else(|_| {
        let reason = format!(
            "it was not read within {} s, perhaps because nothing writes to a pipe or a network mount does not answer",
            READ_LIMIT.as_secs()
        );
        Err(io::Error::new(ErrorKind::TimedOut, reason))
    })
}

/// Reads a credential document of at most [`FILE_LIMIT`].
///
/// With `regular_only` the file must be a regular one, so that the read cannot wait: a URI's author
/// may not make the driver open a device or hang on a pipe.
pub(super) fn read_file(path: &Path, regular_only: bool) -> io::Result<String> {
    let file = if regular_only {
        // Also before the open, so that a device is not even opened.
        check_regular(&fs::metadata(path)?)?;
        open_regular_file(path)?
    } else {
        File::open(path)?
    };
    let mut text = String::new();
    file.take(FILE_LIMIT + 1).read_to_string(&mut text)?;
    if text.len() as u64 > FILE_LIMIT {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "it is larger than 1 MiB, too large for a credential document",
        ));
    }
    Ok(text)
}

/// Opens `path` without waiting for it, and refuses anything but a regular file, whatever the path
/// named a moment ago.
pub(crate) fn open_regular_file(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, libc::O_NONBLOCK | libc::O_NOCTTY);
    let file = options.open(path)?;
    check_regular(&file.metadata()?)?;
    Ok(file)
}

fn check_regular(metadata: &fs::Metadata) -> io::Result<()> {
    if metadata.is_file() {
        return Ok(());
    }
    Err(io::Error::new(ErrorKind::InvalidInput, "it is not a regular file"))
}

/// Reports only where the syntax error is: the parser's message quotes what it found there.
fn parse(text: &str) -> std::result::Result<Value, String> {
    serde_json::from_str(text).map_err(|source| {
        let (line, column) = (source.line(), source.column());
        format!("it has a JSON syntax error at line {line} column {column}")
    })
}

/// Checks that the document is of a supported type, and of the asserted one if
/// `bigquery.auth.credentials_type` is set. Google matches the field exactly, unlike an option
/// value.
fn check_type(settings: &DatabaseConfig, document: &Value) -> Result<()> {
    let detected = text(document, "type").unwrap_or_default();
    if !CredentialsType::ALL
        .iter()
        .any(|supported| supported.as_str() == detected)
    {
        let types = enum_names::<CredentialsType>();
        return Err(unusable_document(&format!("its type field must be exactly {types}")));
    }
    match settings.credentials_type {
        Some(asserted) if asserted.as_str() != detected => Err(invalid_argument(format!(
            "BigQuery option bigquery.auth.credentials_type is {:?} but the JSON credential document is of type \
             {detected:?}",
            asserted.as_str(),
        ))),
        _ => Ok(()),
    }
}

/// Holds every field of a document that says where a credential is sent to the rule for credential
/// destinations, and restricts what a document from a URI has the driver run or read. Then does the
/// same for the `source_credentials` in it, whose fields an error names with the `prefix`.
///
/// A field that is not a string is left to [`Grant::from_document`], which refuses it. A
/// `credential_source` may name any host, written plainly: it is the caller's identity provider, which
/// hands out a token rather than receiving one.
fn check_document(settings: &DatabaseConfig, document: &Value, prefix: &str) -> Result<()> {
    let name = |field: &str| {
        format!(
            "the {prefix}{field} field of the JSON credential document in BigQuery option bigquery.auth.credentials"
        )
    };
    for (field, hosts) in [
        ("token_uri", OAUTH),
        ("token_url", STS),
        ("service_account_impersonation_url", IAM_CREDENTIALS),
    ] {
        if let Some(url) = text(document, field) {
            settings.check_destination(&name(field), url, hosts)?;
        }
    }
    // Hosts are derived from this field: `sts` for a workforce user's refresh token if the document has
    // no `token_url`, and `iamcredentials` for the source token of
    // `bigquery.impersonate.target_principal`. An outer document's field also applies to its source.
    if let Some(universe) = text(document, "universe_domain").filter(|universe| !universe.is_empty()) {
        let url = format!("https://iamcredentials.{universe}");
        settings.check_destination(&name("universe_domain"), &url, IAM_CREDENTIALS)?;
    }
    if let Some(source) = document.get("credential_source") {
        let refusal = |field: &str, reason: &str, remedy: &str| {
            let field = name(&format!("credential_source.{field}"));
            Err(invalid_argument(format!(
                "{field} {reason} (value not echoed); {remedy}"
            )))
        };
        for field in [
            "url",
            "region_url",
            "regional_cred_verification_url",
            "imdsv2_session_token_url",
        ] {
            if text(source, field).is_some_and(|url| plain_authority(url).is_none()) {
                let reason = "has a host that is not ASCII or is percent-encoded";
                return refusal(field, reason, "write an internationalized host in Punycode (xn--)");
            }
        }
        // An application often builds a URI from input it does not control.
        // `bigquery.allow_untrusted_endpoint` is about hosts and does not lift this.
        if settings.credentials_from_uri {
            const REMEDY: &str = "set the document as a database option instead";
            if source.get("executable").is_some_and(|executable| !executable.is_null()) {
                let reason = "names a command, which a connection URI cannot make the driver run";
                return refusal("executable", reason, REMEDY);
            }
            // The file is read for every token.
            let small = |path: &str| fs::metadata(path).is_ok_and(|file| file.is_file() && file.len() <= FILE_LIMIT);
            if text(source, "file").is_some_and(|path| !small(path)) {
                let reason = "does not name a regular file of at most 1 MiB, the only kind a connection URI can make \
                              the driver read";
                return refusal("file", reason, REMEDY);
            }
        }
    }
    match document.get("source_credentials") {
        Some(source) => check_document(settings, source, &format!("{prefix}source_credentials.")),
        None => Ok(()),
    }
}

/// The service account a document's credentials act as. An impersonation endpoint other than
/// Google's works, but does not say who its tokens are for.
fn principal(document: &Value) -> Option<Arc<str>> {
    match text(document, "type")? {
        "service_account" => Some(text(document, "client_email")?.into()).filter(|email: &Arc<str>| !email.is_empty()),
        "impersonated_service_account" | "external_account" => {
            let url = text(document, "service_account_impersonation_url")?;
            Some(impersonation_principal(url)?.into())
        }
        _ => None,
    }
}

/// What supplies tokens for the credentials that `document` describes, or why it cannot.
fn described(
    settings: &DatabaseConfig,
    source: TokenSource,
    document: &Value,
) -> std::result::Result<Supplier, String> {
    let name = text(document, "type").unwrap_or_default();
    // dbt sets `bigquery.impersonate.scopes` on every connection, by default to more than an ordinary
    // `gcloud auth application-default login` grants. Google refuses a refresh that names a scope
    // outside the grant, and one that names none returns all of it.
    let scopes = if name == "authorized_user" {
        &settings.scopes
    } else {
        settings.configured_scopes()
    };
    let quota_project = quota_project(settings).map_err(|error| error.message)?;
    match Grant::from_document(document, source, scopes, quota_project, None) {
        Ok(Some(grant)) => Ok(Supplier::Grant(grant)),
        Ok(None) => Err("its type field is missing or names no supported credential".to_owned()),
        Err(reason) => Err(format!("it cannot be used as {name:?} credentials: {reason}")),
    }
}
