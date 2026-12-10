//! Credentials described by a Google Cloud JSON document: the one `bigquery.auth.credentials`
//! supplies, or the machine's Application Default Credentials.
//!
//! No error quotes a document, a path to one or an error of the auth library, which can quote
//! either. A path is no safer than a document, since a misplaced key or token looks like one.

use std::fs::File;
use std::io::{self, ErrorKind, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use adbc_core::error::{Error, Result, Status};
use google_cloud_auth::credentials::{
    Credentials, external_account, external_account_authorized_user, impersonated, mds, service_account, user_account,
};
use serde_json::Value;

use super::DatabaseConfig;
use super::credentials::{base_exchange, scope_list, with};
use super::endpoints::{Receiver, has_plain_authority};
use super::external_account::impersonation_principal;
use crate::error::{CREDENTIAL_TYPES, error, invalid_argument, unreadable_file};
use crate::identifiers::ProjectIdentifier;
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O, CredentialsType, StringEnum as _};

/// The largest credential document, and the largest subject-token file a URI may name. Both are a
/// few KiB; the limit keeps a path such as `/dev/zero` from filling memory.
const FILE_LIMIT: u64 = 1024 * 1024;

/// The credentials `bigquery.auth.credentials` describes, and the service account they act as, if
/// the document names one.
pub(super) fn json_credentials(settings: &DatabaseConfig) -> Result<(Credentials, Option<Arc<str>>)> {
    let configured = settings.required(settings.credentials.as_deref(), O::AuthenticationCredentials)?;
    let parsed = if settings.authentication_type == AuthenticationType::JsonCredentialFile {
        let text = read_file(Path::new(configured), settings.credentials_from_uri).map_err(|source| {
            unreadable_file(
                format!(
                    "BigQuery option bigquery.auth.credentials names a JSON credential file that could not be read \
                     (value not echoed): {source}; set it to the path of a readable file, or set bigquery.auth_type \
                     to \"json_credential_string\" to pass the document itself"
                ),
                &source,
            )
        })?;
        parse(&text)
    } else {
        parse(configured).map_err(|reason| {
            format!("{reason}; if the option names a file, set bigquery.auth_type to \"json_credential_file\"")
        })
    };
    let document = parsed.map_err(|reason| unusable_document(&reason))?;
    check_type(settings, &document)?;
    check_credential_sources(settings, &document)?;
    check_destinations(settings, &document)?;

    let principal = principal(&document);
    let rebuilt = settings.clone();
    let build = move || build(&rebuilt, &document).map_err(|reason| unusable_document(&reason));
    Ok((base_exchange(settings, build()?, build), principal))
}

fn unusable_document(reason: &str) -> Error {
    invalid_argument(format!(
        "the JSON credential document in BigQuery option bigquery.auth.credentials cannot be used: {reason}"
    ))
}

/// Where Application Default Credentials come from, in the order they are looked for
/// (<https://google.aip.dev/auth/4110>).
pub(crate) const ADC_SOURCES: &str = if cfg!(windows) {
    "the GOOGLE_APPLICATION_CREDENTIALS environment variable, then \
     %APPDATA%\\gcloud\\application_default_credentials.json, then the Google Cloud metadata server"
} else {
    "the GOOGLE_APPLICATION_CREDENTIALS environment variable, then \
     $HOME/.config/gcloud/application_default_credentials.json, then the Google Cloud metadata server"
};

/// The machine's Application Default Credentials, and the service account they act as, if a
/// document names one.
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
        let source = "the file the GOOGLE_APPLICATION_CREDENTIALS environment variable names (value not echoed)";
        return ambient_file_credentials(&settings, path.into(), source);
    }
    if let Some(path) = gcloud_file() {
        let source = "the file `gcloud auth application-default login` writes";
        return ambient_file_credentials(&settings, path, source);
    }
    let rebuilt = settings.clone();
    let build = move || {
        use mds::Builder;
        let quota_project = rebuilt.quota_project.as_deref();
        let builder = with(Builder::default(), quota_project, Builder::with_quota_project_id);
        with(builder, scope_list(rebuilt.configured_scopes()), Builder::with_scopes)
            .build()
            .map_err(|_| unusable_adc("the Google Cloud metadata server", "its client could not be built"))
    };
    Ok((base_exchange(&settings, build()?, build), None))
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
    let rebuilt = settings.clone();
    let build = move |document: &Value| build(&rebuilt, document).map_err(|reason| unusable_adc(source, &reason));
    let document = read(false)?;
    let credentials = build(&document)?;
    // Read again, so that a new `gcloud auth application-default login` takes effect. A pipe has
    // nothing more to read, and would block.
    let credentials = base_exchange(settings, credentials, move || build(&read(true)?));
    Ok((credentials, principal(&document)))
}

/// The file `gcloud auth application-default login` writes, unless it does not exist.
///
/// One that cannot be looked up is not skipped: it could be an identity the user means to use.
fn gcloud_file() -> Option<PathBuf> {
    let path = if cfg!(windows) {
        PathBuf::from(std::env::var_os("APPDATA")?).join("gcloud")
    } else {
        PathBuf::from(std::env::var_os("HOME")?).join(".config/gcloud")
    };
    let path = path.join("application_default_credentials.json");
    (!matches!(path.try_exists(), Ok(false))).then_some(path)
}

fn unusable_adc(source: &str, reason: &str) -> Error {
    error(
        format!(
            "Application Default Credentials could not be read from {source}: {reason}; point \
             GOOGLE_APPLICATION_CREDENTIALS at a Google Cloud JSON credential file, or unset it and run `gcloud auth \
             application-default login`, or set bigquery.auth_type to {CREDENTIAL_TYPES}"
        ),
        Status::Unauthenticated,
    )
}

/// Reads a credential document of at most [`FILE_LIMIT`].
///
/// With `regular_only` the file must be a regular one, so that the read cannot wait: a URI's author
/// may not make the driver open a device or hang on a pipe.
fn read_file(path: &Path, regular_only: bool) -> io::Result<String> {
    let file = if regular_only {
        // Also before the open, so that a device is not even opened.
        check_regular(&std::fs::metadata(path)?)?;
        open_regular_file(path)?
    } else {
        File::open(path)?
    };
    let mut bytes = Vec::new();
    file.take(FILE_LIMIT + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > FILE_LIMIT {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "it is larger than 1 MiB, too large for a credential document",
        ));
    }
    String::from_utf8(bytes).map_err(|_| io::Error::new(ErrorKind::InvalidData, "it is not UTF-8 text"))
}

/// Opens `path` without waiting for it, and refuses anything but a regular file, whatever the path
/// named a moment ago.
pub(super) fn open_regular_file(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, libc::O_NONBLOCK | libc::O_NOCTTY);
    let file = options.open(path)?;
    check_regular(&file.metadata()?)?;
    Ok(file)
}

fn check_regular(metadata: &std::fs::Metadata) -> io::Result<()> {
    if metadata.is_file() {
        return Ok(());
    }
    Err(io::Error::new(ErrorKind::InvalidInput, "it is not a regular file"))
}

/// Reports only where the syntax error is: the parser's message quotes what it found there.
fn parse(text: &str) -> std::result::Result<Value, String> {
    serde_json::from_str(text).map_err(|source| {
        format!(
            "it has a JSON syntax error at line {} column {}",
            source.line(),
            source.column()
        )
    })
}

fn text<'a>(document: &'a Value, field: &str) -> Option<&'a str> {
    document.get(field)?.as_str()
}

/// Checks that the document is of a supported type, and of the asserted one if
/// `bigquery.auth.credentials_type` is set. Google matches the field exactly, unlike an option
/// value.
fn check_type(settings: &DatabaseConfig, document: &Value) -> Result<()> {
    let detected = text(document, "type")
        .and_then(|name| CredentialsType::ALL.iter().find(|candidate| candidate.as_str() == name))
        .ok_or_else(|| {
            unusable_document(&format!(
                "its type field must be exactly one of {}",
                crate::options::valid_enum_values::<CredentialsType>()
            ))
        })?;
    match settings.credentials_type {
        Some(asserted) if asserted != *detected => Err(invalid_argument(format!(
            "BigQuery option bigquery.auth.credentials_type is {:?} but the JSON credential document is of type {:?}",
            asserted.as_str(),
            detected.as_str(),
        ))),
        _ => Ok(()),
    }
}

/// A credential document and each `source_credentials` nested in it, with the prefix of its field
/// names in an error.
fn document_chain(document: &Value) -> impl Iterator<Item = (String, &Value)> {
    std::iter::successors(Some((String::new(), document)), |(prefix, document)| {
        let source = document.get("source_credentials")?;
        Some((format!("{prefix}source_credentials."), source))
    })
}

/// How an error names a field of the document in `bigquery.auth.credentials`.
fn field_name(prefix: &str, field: &str) -> String {
    format!("the {prefix}{field} field of the JSON credential document in BigQuery option bigquery.auth.credentials")
}

/// Holds every field that says where a credential is sent to the rule for credential destinations.
///
/// A field that is not a string is left to the auth library, which refuses it. So is
/// `credential_source`: it names the caller's identity provider, which hands out a token rather
/// than receiving one.
fn check_destinations(settings: &DatabaseConfig, document: &Value) -> Result<()> {
    for (prefix, document) in document_chain(document) {
        for (field, receiver) in [
            ("token_uri", Receiver::OAuthTokenEndpoint),
            ("token_url", Receiver::GoogleApi),
            ("service_account_impersonation_url", Receiver::GoogleApi),
        ] {
            if let Some(url) = text(document, field) {
                settings.check_destination(&field_name(&prefix, field), url, receiver)?;
            }
        }
        // The auth library sends the source token of `bigquery.impersonate.target_principal` to the
        // IAM Credentials service of the document's universe. Nothing else is sent where this field
        // says: the service clients only use their configured endpoints.
        if settings.impersonation.is_configured()
            && let Some(universe) = text(document, "universe_domain")
        {
            settings.check_destination(
                &field_name(&prefix, "universe_domain"),
                &format!("https://iamcredentials.{universe}"),
                Receiver::GoogleApi,
            )?;
        }
    }
    Ok(())
}

/// Checks what each `credential_source` has the auth library fetch, read or run for a subject token.
///
/// A document that a URI supplies, inline or by path, may not name a command, and only a small
/// regular file, which the library reads whole at every token request. An application often builds
/// a URI from input it does not control. `bigquery.allow_untrusted_endpoint` is about hosts and does
/// not lift this.
fn check_credential_sources(settings: &DatabaseConfig, document: &Value) -> Result<()> {
    for (prefix, document) in document_chain(document) {
        let Some(source) = document.get("credential_source") else {
            continue;
        };
        let refusal = |field: &str, reason: &str| {
            let field = field_name(&prefix, &format!("credential_source.{field}"));
            invalid_argument(format!("{field} {reason} (value not echoed)"))
        };
        if settings.credentials_from_uri {
            if source.get("executable").is_some_and(|executable| !executable.is_null()) {
                return Err(refusal(
                    "executable",
                    "names a command, which a connection URI cannot make the driver run; set the document as a \
                     database option instead",
                ));
            }
            let small_regular_file = |path: &str| {
                std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() <= FILE_LIMIT)
            };
            if text(source, "file").is_some_and(|path| !small_regular_file(path)) {
                return Err(refusal(
                    "file",
                    "does not name a regular file of at most 1 MiB, the only kind a connection URI can make the \
                     driver read; set the document as a database option instead",
                ));
            }
        }
        for field in [
            "url",
            "region_url",
            "regional_cred_verification_url",
            "imdsv2_session_token_url",
        ] {
            if text(source, field).is_some_and(|url| !has_plain_authority(url)) {
                return Err(refusal(
                    field,
                    "has a host that is not ASCII or is percent-encoded; write an internationalized host in Punycode \
                     (xn--)",
                ));
            }
        }
    }
    Ok(())
}

/// The service account a document's credentials act as. An impersonation endpoint other than
/// Google's works, but does not say who its tokens are for.
fn principal(document: &Value) -> Option<Arc<str>> {
    match text(document, "type")? {
        "service_account" => text(document, "client_email")
            .filter(|email| !email.is_empty())
            .map(Arc::from),
        "impersonated_service_account" | "external_account" => {
            let (_, principal) = impersonation_principal(text(document, "service_account_impersonation_url")?)?;
            Some(principal.into())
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
    let (credentials, required) = match name {
        "service_account" => {
            use service_account::{AccessSpecifier, Builder};
            let builder = with(Builder::new(document), quota, Builder::with_quota_project_id);
            let specifier = scopes.map(AccessSpecifier::from_scopes);
            (
                with(builder, specifier, Builder::with_access_specifier).build(),
                "client_email, private_key_id, private_key and project_id",
            )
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
            (
                with(builder, scopes, Builder::with_scopes).build(),
                "client_id, client_secret and refresh_token",
            )
        }
        "impersonated_service_account" => {
            use impersonated::Builder;
            // The library answers with the universe of the source, and ignores this document's.
            let universe = text(&document, "universe_domain").filter(|universe| *universe != "googleapis.com");
            let universe = universe.map(str::to_owned);
            let builder = with(Builder::new(document), quota, Builder::with_quota_project_id);
            let builder = with(builder, universe, Builder::with_universe_domain);
            (
                with(builder, scopes, Builder::with_scopes).build(),
                "service_account_impersonation_url and source_credentials",
            )
        }
        "external_account" => {
            use external_account::Builder;
            let builder = with(Builder::new(document), quota, Builder::with_quota_project_id);
            (
                with(builder, scopes, Builder::with_scopes).build(),
                "audience, subject_token_type, token_url and credential_source",
            )
        }
        // A workforce user's sign-in, whose token has the scopes granted then.
        "external_account_authorized_user" => {
            use external_account_authorized_user::Builder;
            (
                with(Builder::new(document), quota, Builder::with_quota_project_id).build(),
                "client_id, client_secret and refresh_token",
            )
        }
        _ => return Err("its type field is missing or names no supported credential".to_owned()),
    };
    credentials.map_err(|_| {
        format!(
            "the Google auth library refused it as {name:?} credentials; check that it is as Google issued it and has \
             {required}"
        )
    })
}
