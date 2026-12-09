# Connecting and authenticating

A connection needs a Google Cloud project to run queries in and credentials that may use it. The
shortest path on a workstation is to log in once with the
[gcloud CLI](https://cloud.google.com/sdk/docs/install) and name the project in a URI.

```sh
gcloud auth application-default login
```

```python
from bigquery_adbc import dbapi

uri = "bigquery:///my-project?DatasetId=my_dataset"
with dbapi.connect(uri, autocommit=True) as connection, connection.cursor() as cursor:
    cursor.execute("SELECT COUNT(*) FROM my_table")
    print(cursor.fetchone())
```

The login creates Application Default Credentials (ADC), the credentials Google's own client
libraries look for. The driver uses them unless you choose another method.

The identity needs permission to run jobs in the project, such as the BigQuery Job User role, and to
read the data it queries. The BigQuery Read Session User role lets the driver read large results
through the faster [Storage Read API](QUERIES.md#how-results-are-read). Without it, results arrive
over REST.

Every setting in the URI also exists as an option, and some settings exist only as options. In
Python, pass them in `db_kwargs`:

```python
from bigquery_adbc import DatabaseOptions, dbapi

connection = dbapi.connect(
    db_kwargs={
        DatabaseOptions.PROJECT_ID: "my-project",
        DatabaseOptions.DATASET_ID: "my_dataset",
        DatabaseOptions.LOCATION: "EU",
    },
    autocommit=True,
)
```

## Project, dataset and location

- **Project** (`bigquery.project_id`) runs the jobs and pays for them. It can be a project ID, a
  project number or a domain-scoped ID such as `example.com:my-project`. Tables in other projects
  are still reachable by their full name.
- **Dataset** (`bigquery.dataset_id`) resolves table names that name no dataset.
- **Location** (`bigquery.location`) is where jobs run, such as `US` or `europe-north1`. BigQuery
  normally works it out from the tables a query reads. Set it when a query names no table, when a
  [transaction](TRANSACTIONS.md) uses data outside the default dataset's location, or to let the
  driver find a job directly after a [lost response](ERRORS.md#when-the-outcome-is-unknown).

After connecting, `adbc.connection.catalog` and `adbc.connection.db_schema` change the project and
dataset that unqualified names resolve in. The driver checks that the new project or dataset exists
before switching. Jobs still run in `bigquery.project_id`.

## Choosing credentials

Set `bigquery.auth_type` to one of these values. Each method accepts only the options it uses: a
credential option that belongs to another method fails with `INVALID_ARGUMENT` when the connection
opens, so a mistake cannot silently fall back to different credentials.

| `bigquery.auth_type` | Credentials | Options |
| --- | --- | --- |
| `auth_bigquery` (default), `app_default_credentials` | [Application Default Credentials](#application-default-credentials) | none |
| `json_credential_file` | [A JSON credential file](#json-credentials) | `bigquery.auth.credentials` is the path |
| `json_credential_string` | [A JSON credential document](#json-credentials) | `bigquery.auth.credentials` is the document |
| `user_authentication` | [A user's OAuth refresh token](#user-oauth) | `bigquery.auth.client_id`, `.client_secret`, `.refresh_token` |
| `external_account` | [Workload identity federation](#workload-identity-federation) | `bigquery.auth.external_account.*` |
| `temporary_access_token` | [An access token you obtained](#access-token) | `bigquery.auth.access_token` |
| `anonymous` | No credentials, for [emulators](#emulators-and-other-endpoints) | none |

### Application Default Credentials

The driver looks in this order:

1. The file named by the `GOOGLE_APPLICATION_CREDENTIALS` environment variable.
2. The file that `gcloud auth application-default login` writes, which is
   `~/.config/gcloud/application_default_credentials.json`, or
   `%APPDATA%\gcloud\application_default_credentials.json` on Windows.
3. The metadata server of the Google Cloud machine, container or function it runs on.

### JSON credentials

A service account key is the usual JSON credential.

```python
from bigquery_adbc import AuthenticationType, DatabaseOptions, dbapi

connection = dbapi.connect(
    "bigquery:///my-project",
    db_kwargs={
        DatabaseOptions.AUTHENTICATION_TYPE: AuthenticationType.JSON_CREDENTIAL_FILE,
        DatabaseOptions.AUTHENTICATION_CREDENTIALS: "/secrets/service-account.json",
    },
    autocommit=True,
)
```

The document's `type` must be `service_account`, `authorized_user`, `impersonated_service_account`
or `external_account`. Set `bigquery.auth.credentials_type` to refuse any type but the one you
expect. A file can be at most 1 MiB and its path at most 4,096 bytes.

### User OAuth

`user_authentication` exchanges a refresh token for access tokens, using the OAuth client the token
was issued to. All three options are required. `bigquery.auth.access_token_endpoint` overrides the
token service, which is `https://oauth2.googleapis.com/token`.

### Workload identity federation

`external_account` lets a workload outside Google Cloud exchange its own identity provider's token
for a Google one, without a service account key. The driver:

1. sends `request_data`, a form-encoded body, unchanged as a POST to `request_url`, and reads
   `access_token` from the JSON response,
2. exchanges that token at Google's Security Token Service (STS) for the workload identity pool
   provider named by `audience`, and
3. calls `impersonation_url`, if set, to act as a service account.

These options all start with `bigquery.auth.external_account.`, and the first three are required.

| Option | Value |
| --- | --- |
| `audience` | The provider's resource name, starting with `//iam.googleapis.com/`. |
| `request_url` | The identity provider's token URL. It may not redirect, and must use HTTPS unless [untrusted endpoints](#where-credentials-may-be-sent) are allowed. |
| `request_data` | The form-encoded request body. |
| `impersonation_url` | `https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/<email>:generateAccessToken` |
| `subject_token_type` | `urn:ietf:params:oauth:token-type:jwt` (default), or `urn:ietf:params:oauth:token-type:access_token` if the provider returns an opaque token. |
| `token_url` | The STS endpoint, if not Google's. |

These options cover providers that answer a single form POST. For any other source, and for
workforce pools, pass a complete `external_account` JSON document as
[JSON credentials](#json-credentials). External identity providers have been tested
[with mocks only](LIMITATIONS.md#validation-gaps).

### Access token

`temporary_access_token` sends the token you supply, unchanged. The driver cannot refresh it, so
requests fail once it expires, usually after an hour.

## Impersonating a service account

Any method except `anonymous` can act as a service account, if the identity holds the Service
Account Token Creator role on it.

```python
from bigquery_adbc import DatabaseOptions, dbapi

connection = dbapi.connect(
    "bigquery:///my-project",
    db_kwargs={
        DatabaseOptions.IMPERSONATION_TARGET_PRINCIPAL: "reporting@my-project.iam.gserviceaccount.com",
    },
    autocommit=True,
)
```

`bigquery.impersonate.delegates` lists intermediate service accounts, separated by commas.
`bigquery.impersonate.lifetime` sets the token's lifetime as a duration such as `30m` or `1h30m`.
The default is one hour. Up to 12 hours are possible if the organization policy
`constraints/iam.allowServiceAccountCredentialLifetimeExtension` permits it. Both options require a
target principal. The driver requests a new token when one expires, whatever its lifetime.

## Quota project

`bigquery.auth.quota_project` names the project that API quota is charged to. It is sent as the
`x-goog-user-project` header and overrides the one in ADC, including `GOOGLE_CLOUD_QUOTA_PROJECT`.
The identity that makes the request, which is the impersonated one if you impersonate, needs
permission to use services in that project.

## Authentication scopes

OAuth scopes limit what a token may be used for. The default,
`https://www.googleapis.com/auth/cloud-platform`, covers BigQuery. You need to set scopes to query
an external table stored in Google Drive or Sheets, which also requires
`https://www.googleapis.com/auth/drive`:

```python
from bigquery_adbc import DatabaseOptions, dbapi

scopes = "https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/drive"
connection = dbapi.connect(
    "bigquery:///my-project",
    db_kwargs={DatabaseOptions.AUTHENTICATION_SCOPES: scopes},
    autocommit=True,
)
```

User credentials are limited to the scopes the user consented to. A login for Drive access has to
ask for them: `gcloud auth application-default login --scopes=<the same list>`. Requesting a scope
outside the consent makes Google refuse the token.

`bigquery.auth.scopes` applies to the credentials themselves and `bigquery.impersonate.scopes` to
the impersonated token. When only `bigquery.impersonate.scopes` is set:

- Without a target principal, it also applies to the credentials themselves. Scopes alone do not
  turn impersonation on. User credentials from ADC or a JSON document are the exception. They ignore
  it and keep the scopes the user consented to.
- With a target principal, the credentials keep their default scopes. The exception is
  `external_account` configured through options, which uses the impersonation scopes for both.

`temporary_access_token` and `anonymous` request no token and reject `bigquery.auth.scopes`.

## Connection URIs

```text
bigquery://[host[:port]]/<project>[?<parameter>=<value>&...]
```

Leave the host out to use BigQuery itself, as in `bigquery:///my-project`. A host selects another
REST endpoint, always over HTTPS.

| Parameter | Equivalent option |
| --- | --- |
| `DatasetId` | `bigquery.dataset_id` |
| `Location` | `bigquery.location` |
| `OAuthType` | `bigquery.auth_type`, as a number: `0` for ADC (default), `1` for a JSON file, `2` for a JSON document, `3` for user OAuth |
| `AuthCredentials` | `bigquery.auth.credentials`, with `OAuthType` `1` or `2` |
| `AuthClientId`, `AuthClientSecret`, `AuthRefreshToken` | `bigquery.auth.client_id`, `.client_secret` and `.refresh_token`, with `OAuthType=3` |
| `QuotaProject` | `bigquery.auth.quota_project` |
| `ImpersonateTargetPrincipal`, `ImpersonateDelegates`, `ImpersonateScopes`, `ImpersonateLifetime` | `bigquery.impersonate.*` |

- Parameter names are case-sensitive. Percent-encode values: `&` is `%26`, and a literal `+` is
  `%2B` because `+` means a space.
- An unknown, repeated or conflicting parameter returns `INVALID_ARGUMENT`. So do user information
  (`user@host`), a fragment and extra path segments.
- Options set alongside a URI override it. Setting the `uri` option again discards the earlier
  configuration.
- Reading the `uri` option back returns it with its credentials redacted.

## Emulators and other endpoints

`bigquery.endpoint` sends REST requests to another server and `bigquery.storage_endpoint` sends
Storage Read and Write requests there. A bare host uses HTTPS, so a local emulator needs an explicit
`http://`.

```python
from bigquery_adbc import AuthenticationType, DatabaseOptions, dbapi

connection = dbapi.connect(
    "bigquery:///my-project",
    db_kwargs={
        DatabaseOptions.AUTHENTICATION_TYPE: AuthenticationType.ANONYMOUS,
        DatabaseOptions.ENDPOINT: "http://localhost:9050",
        DatabaseOptions.STORAGE_ENDPOINT: "http://localhost:9060",
    },
    autocommit=True,
)
```

`anonymous` sends no credentials. It cannot be combined with scopes, a quota project or
impersonation.

### Where credentials may be sent

An endpoint setting decides who receives your credentials, so the driver restricts it.

| Destination | Accepted by default |
| --- | --- |
| `bigquery.endpoint` set as an option | Any host, over HTTPS or HTTP. Setting the option is the statement of trust. |
| The host of a URI, and the Storage, Cloud Storage, Dataproc and Vertex AI endpoints | HTTPS on `googleapis.com` and its subdomains. With `anonymous`, any host. |
| OAuth token endpoints, including a credential document's `token_uri` | HTTPS on `googleapis.com`, its subdomains or `accounts.google.com`. |
| STS and impersonation URLs, including those in a credential document and its nested source credentials | HTTPS on `googleapis.com` and its subdomains. |

`bigquery.allow_untrusted_endpoint=true` lifts these host rules. It is a database option and not a
URI parameter, so a URI from an untrusted source cannot grant itself that trust. HTTP sends tokens
unencrypted.

- Do not let untrusted users choose `bigquery.endpoint`. Whoever sets it can receive the
  credentials.
- Endpoints take a host and optional port, without a path. Hosts must be ASCII, with
  internationalized names in Punycode, even when untrusted endpoints are allowed.
- With option-configured impersonation, a credential document's `universe_domain` must be
  `googleapis.com` unless untrusted endpoints are allowed.
- A credential document's `credential_source` names the identity provider and may use any host. If
  the document came from a URI, the source may not run an executable, and a file source must be a
  regular file of at most 1 MiB. The credential file itself must be a regular file too. These file
  rules stay in force when untrusted endpoints are allowed.
- ADC comes from the machine's own configuration and is trusted as it is.
- The driver refuses redirects on its own REST and identity provider requests. Google's
  authentication library follows them during OAuth and STS exchanges, so for those the rules above
  cover only the first URL. See
  [token exchanges follow redirects](UPSTREAM.md#token-exchanges-follow-redirects).

## Proxies

REST and OAuth requests honor `HTTPS_PROXY` and `NO_PROXY`, and the system proxy settings on macOS
and Windows. The driver reads them when it creates a connection pool. Because a closed database
hands its pool to the next one, a change made while the process runs may not take effect. Idle
connections can stay open for 90 seconds after a database is closed.

## Credentials in errors and options

Options that hold secrets are write-only: reading one returns `NOT_FOUND`. These are
`bigquery.auth.credentials`, `.client_secret`, `.refresh_token`, `.access_token`, and
`external_account`'s `request_url` and `request_data`. Error messages name the option at fault and
leave out its value and any credential file path.
