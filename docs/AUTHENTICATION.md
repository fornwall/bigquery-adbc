# Connecting and authenticating

A connection needs a Google Cloud project and credentials that may use it. On a workstation, log in
once with the [gcloud CLI](https://cloud.google.com/sdk/docs/install) and name the project.

```sh
gcloud auth application-default login
```

```python
from bigquery_adbc import dbapi

with dbapi.connect(project="my-project", dataset="my_dataset", autocommit=True) as connection:
    with connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM my_table")
        print(cursor.fetchone())
```

The login creates Application Default Credentials (ADC), which the driver uses unless you choose
another method.

The identity needs permission to run jobs in the project, such as the BigQuery Job User role, and to
read the data it queries. The BigQuery Read Session User role lets the driver read large results
through the faster [Storage Read API](QUERIES.md#how-results-are-read). Without it, results arrive
over REST.

Python's `connect` has the keywords `project`, `dataset`, `location` and `credentials_file`, and
takes all other [options](OPTIONS.md#database-options) in `db_kwargs`. A [URI](#connection-uris) can
replace the keywords. Setting the same thing twice raises `ValueError`.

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

Set `bigquery.auth_type` to one of these values. A credential option that belongs to another method
returns `INVALID_ARGUMENT` when the connection opens, so a mistake cannot silently select other
credentials.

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

1. The file named by the `GOOGLE_APPLICATION_CREDENTIALS` environment variable, unless it is empty.
2. The file that `gcloud auth application-default login` writes, which is
   `~/.config/gcloud/application_default_credentials.json`, or
   `%APPDATA%\gcloud\application_default_credentials.json` on Windows.
3. The metadata server of the Google Cloud machine, container or function it runs on.

Connecting fails if the variable names a missing file, or if the file found cannot be used or is
larger than 1 MiB. The driver does not go on to the next source, which could be another identity. If
Google refuses to issue a token, the driver reads the file again, so a new login takes effect
without opening the database again.

The variable can name a pipe, which is read once. Connecting fails if reading the file takes longer
than 30 seconds, for example because nothing writes to the pipe.

### JSON credentials

A service account key is the usual JSON credential.

```python
from bigquery_adbc import dbapi

connection = dbapi.connect(
    project="my-project",
    credentials_file="/secrets/service-account.json",
    autocommit=True,
)
```

`credentials_file` sets both `bigquery.auth_type` and `bigquery.auth.credentials`. The key signs tokens
with the time of the machine, whose clock may be off by at most five minutes.

The document's `type` must be `service_account`, `authorized_user`, `impersonated_service_account`
or `external_account`. Set `bigquery.auth.credentials_type` to refuse any type but the one you
expect.

A file can be at most 1 MiB. It can be a pipe, such as the `<(command)` of a shell. Connecting fails
with `IO` if reading it takes longer than 30 seconds.

### User OAuth

`user_authentication` exchanges a refresh token for access tokens, using the OAuth client the token
was issued to. All three options are required.

### Workload identity federation

`external_account` exchanges the token of another identity provider for a Google one, without a
service account key. The driver:

1. sends `request_data`, a form-encoded body, unchanged as a POST to `request_url`, and reads
   `access_token` from the JSON response,
2. exchanges that token at Google's Security Token Service (STS) for the workload identity pool
   provider named by `audience`, and
3. calls `impersonation_url`, if set, to act as a service account.

[These options](OPTIONS.md#authentication) start with `bigquery.auth.external_account.`, and
`audience`, `request_url` and `request_data` are required.

- `audience` is the provider's resource name, starting with `//iam.googleapis.com/`.
- `request_url` may not redirect, and must use HTTPS unless
  [untrusted endpoints](#where-credentials-may-be-sent) are allowed.
- `impersonation_url` must have the form
  `https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/<email>:generateAccessToken`.
- `subject_token_type` is for providers that return an opaque token instead of a JWT.

These options cover providers that answer a single form POST. For any other source, and for
workforce pools, pass a complete `external_account` JSON document as
[JSON credentials](#json-credentials). Its `credential_source` can be a file, a URL, an executable or
AWS, but not a certificate. An executable only runs if the environment variable
`GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES` is `1`, and for at most 110 seconds. External identity
providers have been tested [with mocks only](LIMITATIONS.md#validation-gaps).

### Access token

`temporary_access_token` sends the token you supply. The driver cannot refresh it, so requests fail
once it expires, usually after an hour.

## Impersonating a service account

Any method except `anonymous` can act as a service account, if the identity holds the Service
Account Token Creator role on it.

```python
from bigquery_adbc import DatabaseOptions, dbapi

connection = dbapi.connect(
    project="my-project",
    db_kwargs={
        DatabaseOptions.IMPERSONATION_TARGET_PRINCIPAL: "reporting@my-project.iam.gserviceaccount.com",
    },
    autocommit=True,
)
```

[Other options](OPTIONS.md#impersonation) name intermediate service accounts and set the token's
lifetime, and require a target principal. A lifetime of more than an hour needs the organization
policy `constraints/iam.allowServiceAccountCredentialLifetimeExtension`. The driver renews the token
when it expires.

## Quota project

`bigquery.auth.quota_project` names the project that API quota is charged to, which is sent as the
`x-goog-user-project` header. Without it, the project comes from the environment variable
`GOOGLE_CLOUD_QUOTA_PROJECT`, which applies to ADC only and is ignored if malformed, or else from
the credentials, if they name one. With a target principal, only the option counts. The identity
that makes the request, which is the impersonated one if you impersonate, needs permission to use
services in that project.

## Authentication scopes

OAuth scopes limit what a token may be used for. The default, `cloud-platform`, covers BigQuery. An
external table stored in Google Drive or Sheets also requires `drive`:

```python
from bigquery_adbc import DatabaseOptions, dbapi

scopes = "https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/drive"
connection = dbapi.connect(
    project="my-project",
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
- With a target principal, the credentials keep their default scopes.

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
- An unknown or repeated parameter returns `INVALID_ARGUMENT`. So do user information (`user@host`),
  a fragment and extra path segments. An empty parameter counts as unset.
- Options set alongside a URI override it, and can supply a secret that the URI leaves out. For that
  reason a missing credential parameter, or one that the `OAuthType` does not use, is reported when
  a connection opens and not when the URI is set. The error names the parameter and its option.
- Setting the `uri` option again discards the earlier configuration.
- Reading the `uri` option back returns it with its credentials redacted.

## Emulators and other endpoints

`bigquery.endpoint` sends REST requests to another server and `bigquery.storage_endpoint` sends
Storage Read and Write requests there. A bare host uses HTTPS, so a local emulator needs an explicit
`http://`.

```python
from bigquery_adbc import AuthenticationType, DatabaseOptions, dbapi

connection = dbapi.connect(
    project="my-project",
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

Credentials of a universe other than `googleapis.com`, such as a sovereign cloud, need both
endpoints and `bigquery.allow_untrusted_endpoint=true`. If only `bigquery.endpoint` is set, the
driver reads every result over REST and refuses bulk ingest, because the default Storage endpoint
must not receive their token. The credentials or the metadata server name the universe. The
`GOOGLE_CLOUD_UNIVERSE_DOMAIN` environment variable has no effect.

### Where credentials may be sent

An endpoint setting decides who receives your credentials, so the driver restricts it.

| Destination | Accepted by default |
| --- | --- |
| `bigquery.endpoint` set as an option | Any host, over HTTPS or HTTP. Setting the option is the statement of trust. |
| The host of a URI, and the Storage, Cloud Storage, Dataproc and Vertex AI endpoints | HTTPS on `googleapis.com` and its subdomains. With `anonymous`, any host. |
| OAuth token endpoints, including a credential document's `token_uri` | HTTPS on `googleapis.com`, its subdomains or `accounts.google.com`. |
| `bigquery.auth.external_account.token_url`, and the STS and impersonation URLs in a credential document and its nested source credentials | HTTPS on `sts.googleapis.com` or `iamcredentials.googleapis.com`, whichever the URL is for, or on another name of that service: for a region, for mutual TLS or for Private Service Connect. |
| `bigquery.auth.external_account.request_url`, which is your own identity provider | HTTPS on any host. |

`bigquery.allow_untrusted_endpoint=true` lifts these host rules. It is a database option and not a
URI parameter, so a URI from an untrusted source cannot grant itself that trust. HTTP sends tokens
unencrypted.

- Do not let untrusted users choose `bigquery.endpoint`. Whoever sets it can receive the
  credentials.
- Endpoints take a host and optional port, without a path. No destination in the table may contain
  user information (`user@host`) or a fragment, and hosts must be ASCII, with internationalized names
  in Punycode. This holds even when untrusted endpoints are allowed.
- A credential document's `universe_domain` must be `googleapis.com` unless untrusted endpoints are
  allowed.
- A credential document's `credential_source` names the identity provider and may use any host, in
  ASCII or Punycode and without percent-encoding. If the document came from a URI, the source may
  not run an executable, and a file source must be a regular file of at most 1 MiB. The credential
  file itself must be a regular file too. These rules stay in force when untrusted endpoints are
  allowed.
- ADC comes from the machine's own configuration and is trusted as it is.
- No request that carries credentials follows a redirect.

## Proxies

REST, Storage and OAuth requests honor `HTTPS_PROXY` and `NO_PROXY`, and the system proxy settings
on macOS and Windows. A Storage endpoint that uses plain HTTP or a private Google API host, such as
`restricted.googleapis.com`, is always reached directly. A change made while the process runs may
not take effect, because a closed database hands its connections to the next one. Idle connections
can stay open for 90 seconds after the database is closed.

A proxy gets its user name and password from the URL, as in `http://user:password@host:port`, with
special characters percent-encoded. If it refuses them, or asks for them and there are none,
requests fail with `UNAUTHENTICATED` and are not repeated.

## Credentials in errors and options

[Options](OPTIONS.md#authentication) marked as secret cannot be read back. Error messages name the
option at fault and leave out secrets and the paths of credential files. They can quote other
settings, such as the host of a destination that the driver refused or the scopes that Google
refused.
