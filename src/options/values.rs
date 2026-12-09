//! The values of the options that take one of a fixed set.

use adbc_core::options::OptionValue;

use super::StringEnum;

string_enum! {
    /// How the driver authenticates: the values of `bigquery.auth_type`.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub enum AuthenticationType {
        /// Application Default Credentials. The default.
        #[default]
        Default => "auth_bigquery" | "adbc.bigquery.sql.auth_type.auth_bigquery",
        /// Application Default Credentials, under another name.
        ApplicationDefault => "app_default_credentials" | "adbc.bigquery.sql.auth_type.app_default_credentials",
        /// A JSON credential file, whose path is in `bigquery.auth.credentials`.
        JsonCredentialFile => "json_credential_file" | "adbc.bigquery.sql.auth_type.json_credential_file",
        /// A JSON credential document, which is itself in `bigquery.auth.credentials`.
        JsonCredentialString => "json_credential_string" | "adbc.bigquery.sql.auth_type.json_credential_string",
        /// An OAuth client and a user's refresh token, from `bigquery.auth.client_id`,
        /// `bigquery.auth.client_secret` and `bigquery.auth.refresh_token`.
        UserAuthentication => "user_authentication" | "adbc.bigquery.sql.auth_type.user_authentication",
        /// Workload Identity Federation: a token requested from an identity provider as the
        /// `bigquery.auth.external_account.*` options describe, and exchanged with Google.
        ExternalAccount => "external_account" | "adbc.bigquery.sql.auth_type.external_account",
        /// The OAuth access token in `bigquery.auth.access_token`, which the driver does not
        /// refresh.
        TemporaryAccessToken => "temporary_access_token" | "adbc.bigquery.sql.auth_type.temporary_access_token",
        /// No credentials, for an emulator.
        Anonymous => "anonymous" | "adbc.bigquery.sql.auth_type.anonymous",
    }
    into OptionValue::String;
}

impl AuthenticationType {
    /// Whether this resolves Application Default Credentials, under either name.
    pub(crate) const fn is_application_default(self) -> bool {
        matches!(self, Self::Default | Self::ApplicationDefault)
    }
}

string_enum! {
    /// The `type` of a Google Cloud JSON credential document: the values of
    /// `bigquery.auth.credentials_type`.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum CredentialsType {
        /// A service account key.
        ServiceAccount => "service_account",
        /// User credentials, as `gcloud auth application-default login` writes them.
        AuthorizedUser => "authorized_user",
        /// Credentials that impersonate a service account.
        ImpersonatedServiceAccount => "impersonated_service_account",
        /// A Workload or Workforce Identity Federation configuration.
        ExternalAccount => "external_account",
    }
    into OptionValue::String;
}

string_enum! {
    /// How bound parameters match the placeholders in the SQL: the values of
    /// `bigquery.query.parameter_mode`.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub enum ParameterMode {
        /// Parameters match `?` placeholders in order. The default.
        #[default]
        Positional => "positional" | "adbc.bigquery.sql.query.parameter_mode_positional",
        /// Each parameter matches the `@name` placeholder with the name of its Arrow field.
        Named => "named" | "adbc.bigquery.sql.query.parameter_mode_named",
    }
    into OptionValue::String;
}

string_enum! {
    /// When BigQuery runs a query: the values of `bigquery.query.priority`.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub enum QueryPriority {
        /// As soon as possible. The default.
        #[default]
        Interactive => "INTERACTIVE",
        /// Once BigQuery has idle resources. The query does not count towards the limit on
        /// concurrent interactive queries.
        Batch => "BATCH",
    }
    into OptionValue::String;
}

string_enum! {
    /// Whether a query creates its destination table: the values of
    /// `bigquery.query.create_disposition`.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub enum CreateDisposition {
        /// Create the table if it does not exist. The default.
        #[default]
        CreateIfNeeded => "CREATE_IF_NEEDED",
        /// Fail if the table does not exist.
        CreateNever => "CREATE_NEVER",
    }
    into OptionValue::String;
}

string_enum! {
    /// What a query does with its destination table's existing rows: the values of
    /// `bigquery.query.write_disposition`.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub enum WriteDisposition {
        /// Fail if the table has rows. The default.
        #[default]
        WriteEmpty => "WRITE_EMPTY",
        /// Keep them and add the new rows.
        WriteAppend => "WRITE_APPEND",
        /// Replace them with the new rows.
        WriteTruncate => "WRITE_TRUNCATE",
    }
    into OptionValue::String;
}
