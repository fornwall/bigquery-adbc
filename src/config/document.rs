//! Credentials described by a Google Cloud JSON document: the one `bigquery.auth.credentials`
//! supplies, or the machine's Application Default Credentials.
//!
//! No error quotes a document, a path to one or an error of the auth library, which can quote
//! either. A path is no safer than a document, since a misplaced key or token looks like one.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use adbc_core::error::{Error, Result, Status};
use google_cloud_auth::credentials::{
    Credentials, external_account, external_account_authorized_user, impersonated, mds, service_account, user_account,
};
use serde_json::Value;

use super::DatabaseConfig;
use super::credentials::{scope_list, with};
use super::endpoints::{GOOGLE_APIS, OAUTH, plain_authority};
use super::exchange::token_exchange;
use super::external_account::impersonation_principal;
use crate::error::{ADC_REMEDY, TokenSource, chain, error, invalid_argument, unreadable_file};
use crate::identifiers::ProjectIdentifier;
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O, CredentialsType, StringEnum as _, enum_names};

/// The largest credential document, and the largest subject-token file a URI may name. Both are a
/// few KiB; the limit keeps a path such as `/dev/zero` from filling memory.
const FILE_LIMIT: u64 = 1024 * 1024;

/// The credentials `bigquery.auth.credentials` describes, and the service account they act as, if
/// the document names one.
pub(super) fn json_credentials(settings: &DatabaseConfig) -> Result<(Credentials, Option<Arc<str>>)> {
    let configured = settings.required(O::AuthenticationCredentials)?;
    let parsed = if settings.authentication_type == AuthenticationType::JsonCredentialFile {
        let text = read_file(Path::new(&*configured), settings.credentials_from_uri).map_err(|source| {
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

    let principal = principal(&document);
    let credentials = token_exchange(settings, TokenSource::JsonDocument, move |settings| {
        build(settings, &document).map_err(|reason| unusable_document(&reason))
    })?;
    Ok((credentials, principal))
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
/// The auth library could find them too, but it puts `GOOGLE_CLOUD_QUOTA_PROJECT` before a
/// configured quota project, requests scopes a user's sign-in may lack, and does not say which
/// source it used. A refused credential must be rebuilt from the source it came from: after
/// `gcloud auth application-default revoke`, the metadata server would be another identity.
pub(super) fn application_default_credentials(settings: &DatabaseConfig) -> Result<(Credentials, Option<Arc<str>>)> {
    let mut settings = settings.clone();
    if settings.quota_project.is_none() {
        let project = std::env::var("GOOGLE_CLOUD_QUOTA_PROJECT").unwrap_or_default();
        settings.quota_project = ProjectIdentifier::try_new(project);
    }
    let variable = std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").filter(|path| !path.is_empty());
    if let Some(path) = variable {
        let source = "the file the GOOGLE_APPLICATION_CREDENTIALS environment variable names";
        return ambient_file_credentials(&settings, path.into(), source);
    }
    if let Some(path) = gcloud_file() {
        let source = "the file `gcloud auth application-default login` writes";
        return ambient_file_credentials(&settings, path, source);
    }
    let credentials = token_exchange(&settings, TokenSource::MetadataServer, |settings| {
        use mds::Builder;
        let quota_project = settings.quota_project.as_deref();
        let builder = with(Builder::default(), quota_project, Builder::with_quota_project_id);
        with(builder, scope_list(settings.configured_scopes()), Builder::with_scopes)
            .build()
            .map_err(|_| unusable_adc("the Google Cloud metadata server", "its client could not be built"))
    })?;
    Ok((credentials, None))
}

/// The credentials in the file at `path`, which an error calls `source`.
///
/// The document is the machine owner's own configuration, so none of the checks apply that one from
/// `bigquery.auth.credentials` has to pass.
pub(super) fn ambient_file_credentials(
    settings: &DatabaseConfig,
    path: PathBuf,
    source: &'static str,
) -> Result<(Credentials, Option<Arc<str>>)> {
    let read = move |regular_only| {
        read_file(&path, regular_only)
            .map_err(|error| error.to_string())
            .and_then(|text| parse(&text))
            .map_err(|reason| unusable_adc(source, &reason))
    };
    let document = read(false)?;
    let principal = principal(&document);
    let mut first = Some(document);
    let credentials = token_exchange(settings, TokenSource::AmbientFile(source), move |settings| {
        // Read again, so that a new `gcloud auth application-default login` takes effect. A pipe has
        // nothing more to read, and would block.
        let document = first.take().map_or_else(|| read(true), Ok)?;
        build(settings, &document).map_err(|reason| unusable_adc(source, &reason))
    })?;
    Ok((credentials, principal))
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

fn unusable_adc(source: &str, reason: &str) -> Error {
    let message = format!("Application Default Credentials could not be read from {source}: {reason}; {ADC_REMEDY}");
    error(message, Status::Unauthenticated)
}

/// Reads a credential document of at most [`FILE_LIMIT`].
///
/// With `regular_only` the file must be a regular one, so that the read cannot wait: a URI's author
/// may not make the driver open a device or hang on a pipe.
fn read_file(path: &Path, regular_only: bool) -> io::Result<String> {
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

fn text<'a>(document: &'a Value, field: &str) -> Option<&'a str> {
    document.get(field)?.as_str()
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
/// destinations, and restricts what a document from a URI has the auth library run or read. Then does
/// the same for the `source_credentials` in it, whose fields an error names with the `prefix`.
///
/// A field that is not a string is left to the auth library, which refuses it. A `credential_source`
/// may name any host, written plainly: it is the caller's identity provider, which hands out a token
/// rather than receiving one.
fn check_document(settings: &DatabaseConfig, document: &Value, prefix: &str) -> Result<()> {
    let name = |field: &str| {
        format!(
            "the {prefix}{field} field of the JSON credential document in BigQuery option bigquery.auth.credentials"
        )
    };
    for (field, hosts) in [
        ("token_uri", OAUTH),
        ("token_url", GOOGLE_APIS),
        ("service_account_impersonation_url", GOOGLE_APIS),
    ] {
        if let Some(url) = text(document, field) {
            settings.check_destination(&name(field), url, hosts)?;
        }
    }
    // The auth library sends the source token of `bigquery.impersonate.target_principal` to the IAM
    // Credentials service of the document's universe. Nothing else is sent where this field says: the
    // service clients only use their configured endpoints.
    if settings.impersonation.is_configured()
        && let Some(universe) = text(document, "universe_domain")
    {
        let url = format!("https://iamcredentials.{universe}");
        settings.check_destination(&name("universe_domain"), &url, GOOGLE_APIS)?;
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
            // The library reads the file whole at every token request.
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

/// Builds the credentials `document` describes, or says why they cannot be.
pub(super) fn build(settings: &DatabaseConfig, document: &Value) -> std::result::Result<Credentials, String> {
    let quota = settings.quota_project.as_deref();
    let scopes = scope_list(settings.configured_scopes());
    let name = text(document, "type").unwrap_or_default();
    let document = document.clone();
    let credentials = match name {
        "service_account" => {
            use service_account::{AccessSpecifier, Builder};
            let builder = with(Builder::new(document), quota, Builder::with_quota_project_id);
            let specifier = scopes.map(AccessSpecifier::from_scopes);
            with(builder, specifier, Builder::with_access_specifier).build()
        }
        "authorized_user" => {
            use user_account::Builder;
            // dbt sets `bigquery.impersonate.scopes` on every connection, by default to more than
            // an ordinary `gcloud auth application-default login` grants. Google refuses a refresh
            // that names a scope outside the grant, and one that names none returns all of it.
            let scopes = if settings.authentication_type == AuthenticationType::UserAuthentication {
                scopes
            } else {
                scope_list(&settings.scopes)
            };
            let builder = with(Builder::new(document), quota, Builder::with_quota_project_id);
            with(builder, scopes, Builder::with_scopes).build()
        }
        "impersonated_service_account" => {
            use impersonated::Builder;
            // The library answers with the universe of the source, and ignores this document's.
            let universe = text(&document, "universe_domain").filter(|universe| *universe != "googleapis.com");
            let universe = universe.map(str::to_owned);
            let builder = with(Builder::new(document), quota, Builder::with_quota_project_id);
            let builder = with(builder, universe, Builder::with_universe_domain);
            with(builder, scopes, Builder::with_scopes).build()
        }
        "external_account" => {
            use external_account::Builder;
            let builder = with(Builder::new(document), quota, Builder::with_quota_project_id);
            with(builder, scopes, Builder::with_scopes).build()
        }
        // A workforce user's sign-in, whose token has the scopes granted then.
        "external_account_authorized_user" => {
            use external_account_authorized_user::Builder;
            with(Builder::new(document), quota, Builder::with_quota_project_id).build()
        }
        _ => return Err("its type field is missing or names no supported credential".to_owned()),
    };
    credentials.map_err(|error| {
        // The library's other reasons can quote a value.
        let mut reasons = chain(&error).map(ToString::to_string);
        let reason = reasons.find(|reason| reason.starts_with("missing field"));
        let reason = reason.unwrap_or_else(|| "check that it is as Google issued it".to_owned());
        format!("the Google auth library refused it as {name:?} credentials: {reason}")
    })
}
