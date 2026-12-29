//! Every option, with its type, aliases and documentation.
//!
//! The `adbc.bigquery.sql.` aliases are the older names the Go BigQuery driver and dbt send. The
//! documentation here is also that of the Python enums, so it is plain text without rustdoc links.

use adbc_core::constants::{
    ADBC_CONNECTION_OPTION_AUTOCOMMIT, ADBC_CONNECTION_OPTION_CURRENT_CATALOG,
    ADBC_CONNECTION_OPTION_CURRENT_DB_SCHEMA, ADBC_CONNECTION_OPTION_ISOLATION_LEVEL, ADBC_CONNECTION_OPTION_READ_ONLY,
    ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_TARGET_CATALOG, ADBC_INGEST_OPTION_TARGET_DB_SCHEMA,
    ADBC_INGEST_OPTION_TARGET_TABLE, ADBC_INGEST_OPTION_TEMPORARY, ADBC_OPTION_URI, ADBC_STATEMENT_OPTION_INCREMENTAL,
    ADBC_STATEMENT_OPTION_MAX_PROGRESS, ADBC_STATEMENT_OPTION_PROGRESS,
};
use adbc_core::options::{OptionConnection, OptionDatabase, OptionStatement};

use super::{Definition, OptionKind, StringEnum, position};

string_enum! {
    /// BigQuery-specific database options: the project, credentials and endpoints.
    ///
    /// Every value is a string. An empty one restores the default, except of a boolean option and
    /// `bigquery.auth_type`, which refuse it.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum BigQueryDatabaseOption {
        /// The project that runs and pays for jobs. Each connection starts with it as its current
        /// catalog, which the connection also reports under this key.
        ProjectId => "bigquery.project_id" | "adbc.bigquery.sql.project_id",
        /// The dataset unqualified table names resolve in. Each connection starts with it as its
        /// current schema, which the connection also reports under this key.
        DatasetId => "bigquery.dataset_id" | "adbc.bigquery.sql.dataset_id",
        /// The location queries and transactions run in, such as `US` or `europe-west1`. When
        /// unset, BigQuery infers a query's location from the datasets it reads.
        Location => "bigquery.location" | "adbc.bigquery.sql.location",
        /// How the driver authenticates: an `AuthenticationType` value. The default is Application
        /// Default Credentials.
        ///
        /// Opening a connection fails if a credential option is set that the chosen type does not
        /// use.
        AuthenticationType => "bigquery.auth_type" | "adbc.bigquery.sql.auth_type",
        /// The JSON credentials: a file path for `json_credential_file`, or the document itself for
        /// `json_credential_string`. Write-only.
        AuthenticationCredentials => "bigquery.auth.credentials" | "adbc.bigquery.sql.auth_credentials",
        /// The type the JSON credentials must have: a `CredentialsType` value. Credentials of
        /// another type are rejected. When unset, any supported type is accepted.
        AuthenticationCredentialsType => "bigquery.auth.credentials_type",
        /// The OAuth client ID, for `user_authentication`.
        AuthenticationClientId => "bigquery.auth.client_id" | "adbc.bigquery.sql.auth.client_id",
        /// The OAuth client secret, for `user_authentication`. Write-only.
        AuthenticationClientSecret => "bigquery.auth.client_secret" | "adbc.bigquery.sql.auth.client_secret",
        /// The OAuth refresh token, for `user_authentication`. Write-only.
        AuthenticationRefreshToken => "bigquery.auth.refresh_token" | "adbc.bigquery.sql.auth.refresh_token",
        /// The OAuth access token, for `temporary_access_token`. Write-only.
        ///
        /// The driver does not refresh it, so requests fail once it expires.
        AuthenticationAccessToken => "bigquery.auth.access_token" | "adbc.bigquery.sql.auth.access_token",
        /// The endpoint that exchanges the refresh token for access tokens, for
        /// `user_authentication`. The default is Google's.
        AuthenticationAccessTokenEndpoint =>
            "bigquery.auth.access_token_endpoint" | "adbc.bigquery.sql.auth.access_token_endpoint",
        /// The resource name of the workload identity pool provider, starting with
        /// `//iam.googleapis.com/`. Required by `external_account`.
        AuthenticationExternalAccountAudience =>
            "bigquery.auth.external_account.audience" | "adbc.bigquery.sql.auth.external_account.audience",
        /// The identity provider URL that issues the token to exchange. Required by
        /// `external_account`. Write-only, because the URL can contain secrets.
        AuthenticationExternalAccountRequestUrl =>
            "bigquery.auth.external_account.request_url" | "adbc.bigquery.sql.auth.external_account.request_url",
        /// The form-encoded body to POST to the identity provider, sent unchanged. Required by
        /// `external_account`. Write-only.
        AuthenticationExternalAccountRequestData =>
            "bigquery.auth.external_account.request_data" | "adbc.bigquery.sql.auth.external_account.request_data",
        /// The IAM Credentials `generateAccessToken` URL of a service account for
        /// `external_account` to impersonate.
        AuthenticationExternalAccountImpersonationUrl =>
            "bigquery.auth.external_account.impersonation_url"
            | "adbc.bigquery.sql.auth.external_account.impersonation_url",
        /// The type of token the identity provider issues, for `external_account`:
        /// `urn:ietf:params:oauth:token-type:jwt`, the default, or
        /// `urn:ietf:params:oauth:token-type:access_token` for an opaque token.
        AuthenticationExternalAccountSubjectTokenType => "bigquery.auth.external_account.subject_token_type",
        /// The Security Token Service endpoint that exchanges the identity provider's token, for
        /// `external_account`. The default is Google's.
        AuthenticationExternalAccountTokenUrl => "bigquery.auth.external_account.token_url",
        /// The project charged for API quota, if not the one the credentials name.
        AuthenticationQuotaProject => "bigquery.auth.quota_project" | "adbc.bigquery.sql.auth.quota_project",
        /// Comma-separated OAuth scopes to request for the credentials. The default is
        /// `https://www.googleapis.com/auth/cloud-platform`, or for user credentials the scopes the
        /// user granted.
        ///
        /// Querying an external table over Google Drive also needs
        /// `https://www.googleapis.com/auth/drive`. With impersonation, these are the scopes of the
        /// credentials that impersonate.
        AuthenticationScopes => "bigquery.auth.scopes",
        /// The email address of a service account to impersonate.
        ImpersonationTargetPrincipal =>
            "bigquery.impersonate.target_principal" | "adbc.bigquery.sql.impersonate.target_principal",
        /// Comma-separated email addresses of the service accounts to delegate through, in order,
        /// to reach the one to impersonate.
        ImpersonationDelegates => "bigquery.impersonate.delegates" | "adbc.bigquery.sql.impersonate.delegates",
        /// Comma-separated OAuth scopes of the impersonated token. They do not turn on
        /// impersonation by themselves.
        ///
        /// Without impersonation they stand in for an unset `bigquery.auth.scopes`, except with
        /// user credentials from a JSON document or Application Default Credentials.
        ImpersonationScopes => "bigquery.impersonate.scopes" | "adbc.bigquery.sql.impersonate.scopes",
        /// How long an impersonated token is valid, such as `30m` or `1h30m`. The default is one
        /// hour and the maximum 12.
        ///
        /// More than one hour needs the organization policy
        /// `constraints/iam.allowServiceAccountCredentialLifetimeExtension` to list the service
        /// account.
        ImpersonationLifetime => "bigquery.impersonate.lifetime" | "adbc.bigquery.sql.impersonate.lifetime",
        /// The BigQuery API endpoint, in place of `https://bigquery.googleapis.com`. A bare
        /// `host:port` uses HTTPS, so an emulator needs an explicit `http://`.
        ///
        /// The driver sends the credentials to whatever host this names.
        Endpoint =>
            "bigquery.endpoint" | "adbc.bigquery.sql.endpoint" | "adbc.bigquery.sql.api_endpoint",
        /// The BigQuery Storage API endpoint, for reading results and for bulk ingest.
        StorageEndpoint =>
            "bigquery.storage_endpoint"
            | "adbc.bigquery.sql.storage_endpoint"
            | "adbc.bigquery.sql.storage_read_api_endpoint",
        /// The Cloud Storage endpoint of the `adbc.bigquery.write_gcs.*` upload, in place of
        /// `https://storage.googleapis.com`.
        GcsEndpoint => "bigquery.gcs_endpoint",
        /// The Dataproc endpoint of the `adbc.bigquery.create_batch.*` and
        /// `adbc.bigquery.dataproc.*` operations, in place of
        /// `https://{region}-dataproc.googleapis.com`.
        DataprocEndpoint => "bigquery.dataproc_endpoint",
        /// The Vertex AI endpoint of the `adbc.bigquery.notebook_execute_job.*` operation, in place
        /// of `https://{region}-aiplatform.googleapis.com`.
        VertexEndpoint => "bigquery.vertex_endpoint",
        /// Whether a connection URI, credential document or endpoint option may send credentials to
        /// a host that is not a Google API, or over plain HTTP. Default `false`.
        ///
        /// `bigquery.endpoint` does not need it. A connection URI cannot set it.
        AllowUntrustedEndpoint => "bigquery.allow_untrusted_endpoint",
        /// Text such as `my-app/1.0` to append to the driver's user agent, which Cloud Audit Logs
        /// record.
        UserAgent => "bigquery.user_agent",
        /// Whether object and statistics listings leave out hidden datasets, whose names start with
        /// an underscore. Default `false`. BigQuery keeps cached query results in such datasets.
        ///
        /// Each connection starts with this value and can change its own.
        SkipHiddenDatasets => "bigquery.skip_hidden_datasets",
        /// Whether object and statistics listings leave out cached query results, and keep the
        /// other tables in hidden datasets. Default `false`.
        ///
        /// Each connection starts with this value and can change its own.
        SkipQueryResultTables => "bigquery.skip_query_result_tables",
    }
    into OptionDatabase::Other;
}

string_enum! {
    /// BigQuery-specific connection options.
    ///
    /// A new statement copies the `bigquery.query.*` options and can change its own.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum BigQueryConnectionOption {
        /// Whether results may be read over several streams at once, with batches in whatever order
        /// they arrive. Default `false`.
        ///
        /// Every row is returned once, but no order is kept, not even that of an `ORDER BY`.
        UnorderedRead => "bigquery.query.unordered_read",
        /// Whether to read results with the BigQuery REST API only. Default `false`, which reads
        /// larger results with the faster Storage Read API where the credentials allow it.
        ///
        /// Setting `false` on a connection also makes the driver try the Storage Read API again
        /// after the project refused it.
        UseStorageApiDisabledClient =>
            "bigquery.query.use_storage_api_disabled_client"
            | "adbc.bigquery.sql.query.use_storage_api_disabled_client",
        /// How many batches of a result read with the REST API to convert to Arrow at once, as a
        /// positive integer. The default is 10, and the number of CPUs limits it further.
        PrefetchConcurrency: Int =>
            "bigquery.query.prefetch_concurrency" | "adbc.bigquery.sql.query.prefetch_concurrency",
        /// How bulk ingest writes rows. Only `storage_write`, the Storage Write API, is supported.
        BulkIngestMethod => "bigquery.bulk_ingest.method",
        /// Whether an object listing that stops at tables leaves out their constraints, which take
        /// one request per table to fetch. Default `true`.
        GetObjectsSkipTableMetadata => "bigquery.get_objects.skip_table_metadata",
        /// Whether object listings match names exactly, instead of treating `%` and `_` in a filter
        /// as wildcards. Default `false`. Statistics always use wildcards.
        GetObjectsDisableWildcards => "bigquery.get_objects.disable_wildcards",
        /// Whether object and statistics listings leave out hidden datasets, whose names start with
        /// an underscore. The default is the database's value.
        SkipHiddenDatasets => "bigquery.skip_hidden_datasets",
        /// Whether object and statistics listings leave out cached query results, and keep the
        /// other tables in hidden datasets. The default is the database's value.
        SkipQueryResultTables => "bigquery.skip_query_result_tables",
    }
    into OptionConnection::Other;
}

string_enum! {
    /// BigQuery-specific statement options.
    ///
    /// The `bigquery.query.*` options configure the statement's query. The `adbc.bigquery.*`
    /// options, and `bigquery.dataset.get_location`, instead make the statement run an operation
    /// that takes no SQL, such as copying a table or submitting a Dataproc job. They exist for dbt,
    /// and [its guide](https://github.com/fornwall/bigquery-adbc/blob/main/docs/DBT.md#statement-operations)
    /// describes how they combine.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum BigQueryStatementOption {
        /// How bound parameters match the placeholders in the SQL: a `ParameterMode` value. The
        /// default is `positional`.
        ParameterMode => "bigquery.query.parameter_mode" | "adbc.bigquery.sql.query.parameter_mode",
        /// The dataset unqualified table names resolve in. The default is the connection's current
        /// schema.
        DefaultDatasetId =>
            "bigquery.query.default_dataset_id" | "adbc.bigquery.sql.query.default_dataset_id",
        /// The project of the default dataset. The default is the connection's current catalog.
        DefaultProjectId =>
            "bigquery.query.default_project_id" | "adbc.bigquery.sql.query.default_project_id",
        /// The table to write the query's result to, as `table`, `dataset.table` or
        /// `project.dataset.table`, or `project.catalog.namespace.table` for a BigLake Iceberg
        /// table. The statement then returns no rows.
        DestinationTable =>
            "bigquery.query.destination_table" | "adbc.bigquery.sql.query.destination_table",
        /// Whether to create a missing destination table: a `CreateDisposition` value.
        CreateDisposition =>
            "bigquery.query.create_disposition" | "adbc.bigquery.sql.query.create_disposition",
        /// What to do with a destination table's existing rows: a `WriteDisposition` value.
        WriteDisposition =>
            "bigquery.query.write_disposition" | "adbc.bigquery.sql.query.write_disposition",
        /// Whether to only check the query, and return its schema without rows. Default `false`.
        DryRun => "bigquery.query.dry_run" | "adbc.bigquery.sql.query.dry_run",
        /// When to run the query: a `QueryPriority` value.
        Priority => "bigquery.query.priority" | "adbc.bigquery.sql.query.priority",
        /// The time after which BigQuery stops the job, in milliseconds. Zero, the default, sets no
        /// limit.
        JobTimeout: Int => "bigquery.query.job_timeout" | "adbc.bigquery.sql.query.job_timeout",
        /// The most bytes the query may bill. BigQuery fails a query that would bill more, without
        /// charge. Zero, the default, sets no limit.
        MaximumBytesBilled: Int =>
            "bigquery.query.max_bytes_billed" | "adbc.bigquery.sql.query.max_bytes_billed",
        /// Labels for the query's job, as a JSON object of strings such as `{"team":"data"}`.
        Labels => "bigquery.query.labels" | "adbc.bigquery.sql.query.labels",
        /// The reservation to run the query in, as
        /// `projects/{project}/locations/{location}/reservations/{reservation}`, or `none` for
        /// on-demand billing. The default is the project's assignment.
        Reservation => "bigquery.query.reservation",
        /// Whether to run the query even if BigQuery has its result cached. Default `false`.
        DisableQueryCache =>
            "bigquery.query.disable_query_cache" | "adbc.bigquery.sql.query.disable_query_cache",
        /// Whether the query creates a BigQuery session. Default `false`. A transaction manages its
        /// own session, so this requires autocommit.
        CreateSession => "bigquery.query.create_session" | "adbc.bigquery.sql.query.create_session",
        /// Overrides the connection's `bigquery.query.unordered_read` for this statement.
        UnorderedRead => "bigquery.query.unordered_read",
        /// Overrides the connection's `bigquery.query.use_storage_api_disabled_client` for this
        /// statement.
        UseStorageApiDisabledClient =>
            "bigquery.query.use_storage_api_disabled_client"
            | "adbc.bigquery.sql.query.use_storage_api_disabled_client",
        /// Overrides the connection's `bigquery.query.prefetch_concurrency` for this statement.
        PrefetchConcurrency: Int =>
            "bigquery.query.prefetch_concurrency" | "adbc.bigquery.sql.query.prefetch_concurrency",
        /// How bulk ingest writes rows. Only `storage_write`, the Storage Write API, is supported.
        BulkIngestMethod => "bigquery.bulk_ingest.method",
        /// Accepted for compatibility and ignored. The error of a failed job always links to the
        /// job.
        LinkFailedJob => "bigquery.query.link_failed_job" | "adbc.bigquery.sql.query.link_failed_job",
        /// Accepted for compatibility and ignored, in milliseconds. The driver limits each request that
        /// submits a job itself, and repeats it without running the query twice.
        JobCreationTimeout: Int =>
            "bigquery.query.job_creation_timeout" | "adbc.bigquery.sql.query.job_creation_timeout",
        /// Not supported, because Google deprecated billing tiers. Use
        /// `bigquery.query.max_bytes_billed`.
        MaximumBillingTier: Int =>
            "bigquery.query.max_billing_tier" | "adbc.bigquery.sql.query.max_billing_tier",

        /// Look up a dataset's location: the dataset, as a JSON object
        /// `{"project": ..., "dataset": ...}`. The result is one `location` column, with no row if
        /// the dataset does not exist.
        GetDatasetLocation => "bigquery.dataset.get_location",
        /// Copy a table: the source, as `table`, `dataset.table` or `project.dataset.table`, or
        /// `project.catalog.namespace.table`. A partition decorator such as `table$20260131` copies
        /// one partition.
        CopyTableSource => "adbc.bigquery.copy_table.source",
        /// Copy a table: the destination, written like the source.
        CopyTableDestination => "adbc.bigquery.copy_table.destination",
        /// Copy a table: what to do with the destination's existing rows, a `WriteDisposition`
        /// value.
        CopyTableWriteDisposition => "adbc.bigquery.copy_table.write_disposition",
        /// Load a CSV file into `bigquery.query.destination_table`: the path of the file, which has
        /// one header row.
        CsvFilepath => "adbc.bigquery.ingest.csv_filepath",
        /// Load a CSV file: its field delimiter.
        CsvDelimiter => "adbc.bigquery.ingest.csv_delimiter",
        /// Load a CSV file: the table's schema, as the bytes of an Arrow IPC stream.
        CsvSchema: Bytes => "adbc.bigquery.ingest.csv_schema",
        /// Describe the table `bigquery.query.destination_table` names: its new description. An
        /// empty string clears this option, not the table's description.
        UpdateDescription => "adbc.bigquery.table.update_description",
        /// Describe the columns of `bigquery.query.destination_table`: a JSON object from dotted
        /// column path to description.
        UpdateColumnsDescription => "adbc.bigquery.table.update_columns_description",
        /// Tag the columns of `bigquery.query.destination_table`: a JSON object from dotted column
        /// path to policy tags.
        UpdateColumnsPolicyTags => "adbc.bigquery.table.update_columns_policy_tags",
        /// Authorize views to read datasets: a JSON object from view to datasets, such as
        /// `{"project.marts.my_view": [{"project": "project", "dataset": "raw"}]}`.
        AuthorizeViewToDatasets => "adbc.bigquery.dataset.authorize_view_to_datasets",
        /// Upload an object to Cloud Storage: the bucket.
        WriteGcsBucket => "adbc.bigquery.write_gcs.bucket",
        /// Upload an object to Cloud Storage: its name.
        WriteGcsObjectName => "adbc.bigquery.write_gcs.object_name",
        /// Upload an object to Cloud Storage: its content, stored as `text/plain; charset=utf-8`.
        WriteGcsContent => "adbc.bigquery.write_gcs.content",
        /// Run a PySpark file on a Dataproc cluster: the project.
        DataprocProject => "adbc.bigquery.dataproc.project",
        /// Run Dataproc work, on a cluster or serverless: the region.
        DataprocComputeRegion => "adbc.bigquery.dataproc.compute_region",
        /// Run Dataproc or Vertex AI work: how long to wait for it, in seconds. Zero waits without
        /// limit.
        DataprocPoolingTimeout: Int => "adbc.bigquery.dataproc.pooling_timeout",
        /// Run a PySpark file on a Dataproc cluster: the cluster.
        DataprocSubmitJobClusterName => "adbc.bigquery.dataproc.submit_job.cluster_name",
        /// Run a PySpark file on a Dataproc cluster: the file's `gs://` URI.
        DataprocSubmitJobGcsPath => "adbc.bigquery.dataproc.submit_job.gcs_path",
        /// Run a Dataproc Serverless batch: its parent, `projects/{project}/locations/{region}`.
        CreateBatchParent => "adbc.bigquery.create_batch.parent",
        /// Run a Dataproc Serverless batch: the batch, as a YAML document.
        CreateBatchBatchYml => "adbc.bigquery.create_batch.batch_yml",
        /// Run a Dataproc Serverless batch: its ID, which Dataproc chooses when unset. Running a
        /// notebook on Vertex AI requires it too, as the job's display name.
        CreateBatchBatchId => "adbc.bigquery.create_batch.batch_id",
        /// Run a notebook on Vertex AI: the project.
        NotebookExecuteJobProject => "adbc.bigquery.notebook_execute_job.project",
        /// Run a notebook on Vertex AI: the region.
        NotebookExecuteJobRegion => "adbc.bigquery.notebook_execute_job.region",
        /// Run a notebook on Vertex AI: the parent of its job,
        /// `projects/{project}/locations/{region}`.
        NotebookExecuteJobParent => "adbc.bigquery.notebook_execute_job.parent",
        /// Run a notebook on Vertex AI: its `gs://` URI. dbt spells this option `gsc`.
        NotebookExecuteJobGscPath => "adbc.bigquery.notebook_execute_job.gsc_path",
        /// Run a notebook on Vertex AI: the Cloud Storage bucket for its output.
        NotebookExecuteJobGscBucket => "adbc.bigquery.notebook_execute_job.gsc_bucket",
        /// Run a notebook on Vertex AI: the folder in the output bucket to write to.
        NotebookExecuteJobModelFileName => "adbc.bigquery.notebook_execute_job.model_file_name",
        /// Run a notebook on Vertex AI: the dbt model it builds. Accepted and not sent.
        NotebookExecuteJobModelName => "adbc.bigquery.notebook_execute_job.model_name",
        /// Run a notebook on Vertex AI: the runtime template. The default is an existing template of
        /// type `ONE_CLICK`.
        NotebookExecuteJobTemplateId => "adbc.bigquery.notebook_execute_job.template_id",
    }
    into OptionStatement::Other;
}

/// The boolean form of [`BigQueryStatementOption::ParameterMode`], which the Python driver manager
/// sets for every driver.
pub(crate) const OPTION_BIND_BY_NAME: &str = "adbc.statement.bind_by_name";

/// The options one kind of ADBC object takes.
pub(crate) struct Scope {
    /// The object, as errors name it.
    pub(crate) name: &'static str,
    /// The standard ADBC options, whose names match exactly, as `adbc_core` parses them.
    pub(crate) standard: &'static [Definition],
    /// BigQuery's own options.
    pub(crate) own: &'static [Definition],
}

impl Scope {
    /// The type of the option called `key`, if the object takes it.
    pub(crate) fn option_kind(&self, key: &str) -> Option<OptionKind> {
        let standard = self.standard.iter().find(|option| option.name() == key);
        standard
            .or_else(|| self.own.get(position(self.own, key)?))
            .map(|option| option.kind)
    }
}

pub(crate) static SCOPES: [&Scope; 3] = [&DATABASE, &CONNECTION, &STATEMENT];

pub(crate) static DATABASE: Scope = Scope {
    name: "database",
    own: BigQueryDatabaseOption::DEFINITIONS,
    standard: definitions! {
        /// The connection URI, such as `bigquery:///my-project?DatasetId=my_dataset`. Other options
        /// override its settings.
        URI => ADBC_OPTION_URI,
    },
};

pub(crate) static CONNECTION: Scope = Scope {
    name: "connection",
    own: BigQueryConnectionOption::DEFINITIONS,
    standard: definitions! {
        /// Whether each statement commits on its own, instead of joining a transaction that lasts
        /// until a commit or rollback. Default `true`.
        AUTOCOMMIT => ADBC_CONNECTION_OPTION_AUTOCOMMIT,
        /// The project unqualified names resolve in. The default is the database's
        /// `bigquery.project_id`.
        CURRENT_CATALOG => ADBC_CONNECTION_OPTION_CURRENT_CATALOG,
        /// The dataset unqualified names resolve in. The default is the database's
        /// `bigquery.dataset_id`.
        CURRENT_DB_SCHEMA => ADBC_CONNECTION_OPTION_CURRENT_DB_SCHEMA,
        /// Only `false` is supported. Use IAM permissions to restrict writes.
        READ_ONLY => ADBC_CONNECTION_OPTION_READ_ONLY,
        /// The isolation level of transactions. BigQuery has only
        /// `adbc.connection.transaction.isolation.snapshot`, which
        /// `adbc.connection.transaction.isolation.default` also selects.
        ISOLATION_LEVEL => ADBC_CONNECTION_OPTION_ISOLATION_LEVEL,
    },
};

pub(crate) static STATEMENT: Scope = Scope {
    name: "statement",
    own: BigQueryStatementOption::DEFINITIONS,
    standard: definitions! {
        /// Whether parameters match `@name` placeholders by field name, instead of `?` placeholders
        /// in order. The standard ADBC form of `bigquery.query.parameter_mode`. Default `false`.
        BIND_BY_NAME => OPTION_BIND_BY_NAME,
        /// Whether bulk ingest creates the table, appends to it, replaces it, or creates it if
        /// missing and appends.
        INGEST_MODE => ADBC_INGEST_OPTION_MODE,
        /// The table bulk ingest writes to.
        INGEST_TARGET_TABLE => ADBC_INGEST_OPTION_TARGET_TABLE,
        /// The project of the table bulk ingest writes to. The default is the connection's current
        /// catalog.
        INGEST_TARGET_CATALOG => ADBC_INGEST_OPTION_TARGET_CATALOG,
        /// The dataset of the table bulk ingest writes to. The default is the connection's current
        /// schema.
        INGEST_TARGET_DB_SCHEMA => ADBC_INGEST_OPTION_TARGET_DB_SCHEMA,
        /// Only `false` is supported: bulk ingest cannot write to a temporary table.
        INGEST_TEMPORARY => ADBC_INGEST_OPTION_TEMPORARY,
        /// Only `false` is supported: a partitioned execution returns all partitions together.
        INCREMENTAL => ADBC_STATEMENT_OPTION_INCREMENTAL,
        /// The bytes processed so far. Read it with `get_option_float`.
        PROGRESS: Double => ADBC_STATEMENT_OPTION_PROGRESS,
        /// The bytes processed once finished, or zero until then. Read it with `get_option_float`.
        MAX_PROGRESS: Double => ADBC_STATEMENT_OPTION_MAX_PROGRESS,
    },
};
