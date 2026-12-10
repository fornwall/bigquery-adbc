use super::*;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::options::{assert_string_option, option_string, set_option, set_option_error};

/// Credentials that need no exchange, and would be sent to the endpoint.
const TOKEN: [(&str, &str); 2] = [
    ("bigquery.auth_type", "temporary_access_token"),
    ("bigquery.auth.access_token", "synthetic-token"),
];

/// The database that `uri` and `options` initialize, with the URI first and with it last.
fn initialized(uri: &str, options: &[(&str, &str)]) -> [BigQueryDatabase; 2] {
    let uri = [("uri", uri)];
    [[&uri, options].concat(), [options, &uri].concat()].map(|options| {
        let options = options
            .into_iter()
            .map(|(key, value)| (OptionDatabase::from(key), value.into()));
        BigQueryDriver::try_new()
            .unwrap()
            .new_database_with_opts(options)
            .unwrap()
    })
}

#[test]
fn a_uri_sets_the_option_of_each_parameter() {
    let database = database_with(&[(
        OptionDatabase::Uri,
        "BIGQUERY://example.com:8443/uri-project?OAuthType=3&AuthClientId=client%252Bid&AuthClientSecret=secret%2B1\
         &AuthRefreshToken=secret+2&DatasetId=uri_dataset&Location=EU&QuotaProject=quota-project\
         &ImpersonateTargetPrincipal=target%40example.com&ImpersonateDelegates=first%40example.com%2Csecond%40example.com\
         &ImpersonateScopes=scope-one%2Cscope-two&ImpersonateLifetime=30m",
    )]);
    for (option, expected) in [
        (Key::ProjectId, "uri-project"),
        (Key::DatasetId, "uri_dataset"),
        (Key::Location, "EU"),
        (Key::Endpoint, "https://example.com:8443"),
        (Key::AuthenticationQuotaProject, "quota-project"),
        (Key::AuthenticationType, "user_authentication"),
        (Key::AuthenticationClientId, "client%2Bid"),
        (Key::ImpersonationTargetPrincipal, "target@example.com"),
        (Key::ImpersonationDelegates, "first@example.com,second@example.com"),
        (Key::ImpersonationScopes, "scope-one,scope-two"),
        (Key::ImpersonationLifetime, "30m0s"),
    ] {
        assert_eq!(option_string(&database, option), expected, "{option:?}");
    }
    let user = &database.config.user_authentication;
    assert_eq!(user.client_secret.as_deref(), Some("secret+1"));
    assert_eq!(user.refresh_token.as_deref(), Some("secret 2"));
}

#[test]
fn the_oauth_type_selects_the_authentication_type() {
    for (query, expected, credentials) in [
        ("", "app_default_credentials", None),
        ("?OAuthType=", "app_default_credentials", None),
        ("?OAuthType=0&AuthCredentials=", "app_default_credentials", None),
        (
            "?OAuthType=1&AuthCredentials=/key.json",
            "json_credential_file",
            Some("/key.json"),
        ),
        (
            "?AuthCredentials=%7B%7D&OAuthType=2",
            "json_credential_string",
            Some("{}"),
        ),
        ("?OAuthType=3", "user_authentication", None),
    ] {
        let database = database_with(&[("uri", &format!("bigquery:///my-project{query}"))]);
        assert_eq!(option_string(&database, Key::AuthenticationType), expected, "{query}");
        assert_eq!(database.config.credentials.as_deref(), credentials, "{query}");
    }
}

/// A URI put together from parts can end in a slash or an empty parameter.
#[test]
fn empty_parts_of_a_uri_are_ignored() {
    for rest in ["", "/", "?", "?&", "?Location", "?Location=", "?Location=&Location="] {
        let database = database_with(&[("uri", &format!("bigquery:///my-project{rest}"))]);
        assert_eq!(option_string(&database, Key::ProjectId), "my-project", "{rest}");
        assert_string_option(&database, Key::Location, None);
    }
    for query in ["DatasetId=data&", "&DatasetId=data", "Location&&DatasetId=data"] {
        let database = database_with(&[("uri", &format!("bigquery:///my-project?{query}"))]);
        assert_eq!(option_string(&database, Key::DatasetId), "data", "{query}");
    }
}

/// The authority is the endpoint, never the project: `bigquery://my-project/my-dataset` would send
/// requests to the host `my-project`, were it trusted.
#[test]
fn the_authority_is_the_endpoint() {
    for (authority, expected) in [
        ("", "https://bigquery.googleapis.com"),
        (":", "https://bigquery.googleapis.com"),
        (":8443", "https://bigquery.googleapis.com:8443"),
        ("my-project", "https://my-project"),
        ("Example.com:", "https://example.com"),
        ("example.com:443", "https://example.com"),
        ("example.com:8443", "https://example.com:8443"),
        ("host_name", "https://host_name"),
        ("[::1]", "https://[::1]"),
        ("[::1]:8443", "https://[::1]:8443"),
    ] {
        let database = database_with(&[("uri", &format!("bigquery://{authority}/my-dataset"))]);
        assert_eq!(option_string(&database, Key::Endpoint), expected, "{authority}");
        assert_eq!(option_string(&database, Key::ProjectId), "my-dataset");
    }
}

/// BigQuery decides which projects exist, so any name that is one path segment is kept as it is.
#[test]
fn the_path_is_the_project() {
    for (path, expected) in [
        ("example.com:my-project", "example.com:my-project"),
        ("example.com%3Amy-project", "example.com:my-project"),
        ("123456789012", "123456789012"),
        ("NAME+", "NAME+"),
        ("abc%3Fdef%23", "abc?def#"),
        ("abc%252Fdef", "abc%2Fdef"),
        ("%C3%A5bcdef", "\u{e5}bcdef"),
    ] {
        let database = database_with(&[("uri", &format!("bigquery:///{path}"))]);
        assert_eq!(option_string(&database, Key::ProjectId), expected, "{path}");
    }
}

/// The options set beside a URI can complete it, so this is checked when a connection is opened.
#[test]
fn missing_and_unused_uri_credentials_are_named() {
    for (query, facts) in [
        ("OAuthType=1", &["AuthCredentials in a URI) is required"][..]),
        ("OAuthType=2", &["AuthCredentials in a URI) is required"]),
        ("OAuthType=3", &["AuthClientId in a URI) is required"]),
        (
            "OAuthType=3&AuthClientId=secret",
            &["AuthClientSecret in a URI) is required"],
        ),
        (
            "OAuthType=3&AuthClientId=secret&AuthClientSecret=secret",
            &["AuthRefreshToken in a URI) is required"],
        ),
        (
            "AuthCredentials=secret",
            &[
                "AuthCredentials in a URI) is set but has no effect",
                "OAuthType in a URI",
            ],
        ),
        (
            "OAuthType=1&AuthCredentials=secret&AuthRefreshToken=secret",
            &[
                "AuthRefreshToken in a URI) is set but has no effect",
                "OAuthType in a URI",
            ],
        ),
        (
            "ImpersonateDelegates=secret%40example.com",
            &["ImpersonateTargetPrincipal in a URI"],
        ),
    ] {
        let database = database_with(&[("uri", &format!("bigquery:///my-project?{query}"))]);
        let error = database.new_connection().unwrap_err();
        assert_failure(&error, Status::InvalidArguments, facts);
        assert_message_omits(&error, &["secret\"", "secret@", "=secret"]);
    }

    let uri = "bigquery:///my-project?OAuthType=3&AuthClientId=id&AuthClientSecret=secret";
    for database in initialized(
        uri,
        &[
            ("bigquery.auth.refresh_token", "token"),
            ("bigquery.allow_untrusted_endpoint", "true"),
            // A credential requests its first token as it is built.
            (
                "bigquery.auth.access_token_endpoint",
                crate::test_support::UNREACHABLE_ENDPOINT,
            ),
        ],
    ) {
        database.new_connection().unwrap();
    }
}

/// `secret` stands where a credential could be by mistake. A credential with an unencoded `&` goes on
/// in what looks like the next parameter.
#[test]
fn malformed_uris_are_refused_without_echoing_them() {
    let project = "exactly one project ID path segment, as in bigquery:///my-project";
    let endpoint = "endpoint must be host[:port]";
    let encoding = "must be percent-encoded UTF-8 text without NUL";
    let mut database = new_database();
    for (uri, fact) in [
        ("", "scheme must be bigquery://"),
        ("https:///secret", "scheme must be bigquery://"),
        ("bigquery://my-project", project),
        ("bigquery://host/", project),
        ("bigquery://host/one/secret", project),
        ("bigquery://http://bigquery.googleapis.com/secret", project),
        ("bigquery:///my-project#secret", "fragment"),
        ("bigquery:///secret%2Fdef", "bigquery.project_id"),
        ("bigquery:///secret%5Cdef", "bigquery.project_id"),
        ("bigquery:///secret%7Fdef", "bigquery.project_id"),
        ("bigquery:///%2E%2E", "bigquery.project_id"),
        ("bigquery:///secret%00", "project ID must be percent-encoded"),
        ("bigquery://user@secret/my-project", endpoint),
        ("bigquery://@secret/my-project", endpoint),
        ("bigquery://user:secret@host/my-project", endpoint),
        ("bigquery://:secret@bigquery.googleapis.com:443/my-project", endpoint),
        ("bigquery://user:secret/my-project", endpoint),
        ("bigquery://:secret/my-project", endpoint),
        ("bigquery://[user:secret]/my-project", endpoint),
        ("bigquery://[::1/my-project", endpoint),
        ("bigquery://::1/my-project", endpoint),
        ("bigquery://host secret/my-project", endpoint),
        ("bigquery://s\u{e9}cret/my-project", endpoint),
        ("bigquery://evil.example\\.googleapis.com/my-project", endpoint),
        ("bigquery://host:0/my-project", endpoint),
        ("bigquery://host:65536/my-project", endpoint),
        ("bigquery://host:443:/my-project", endpoint),
        (
            "bigquery:///my-project?=secret",
            "parameter 1 must be named OAuthType, AuthCredentials",
        ),
        (
            "bigquery:///my-project?secret=1",
            "parameter 1 must be named OAuthType, AuthCredentials",
        ),
        (
            "bigquery:///my-project?location=secret",
            "parameter 1 must be named Location",
        ),
        (
            "bigquery:///my-project?OAuthType=2&AuthCredentials={\"private_key\":\"a&secret\"}",
            "parameter 3 must be named OAuthType, AuthCredentials",
        ),
        (
            "bigquery:///my-project?OAuthType=2&AuthCredentials={\"private_key\":\"a&secret=\"}",
            "an & in the value before it must be written as %26",
        ),
        (
            "bigquery:///my-project?AllowUntrustedEndpoint=true",
            "parameter 1 must be named",
        ),
        (
            "bigquery:///my-project?bigquery.allow_untrusted_endpoint=true",
            "parameter 1 must be named",
        ),
        (
            "bigquery:///my-project?Location=EU&Location=secret",
            "Location must not be repeated",
        ),
        (
            "bigquery:///my-project?OAuthType=secret",
            "OAuthType must be 0, 1, 2, or 3",
        ),
        ("bigquery:///my-project?Location=secret%2", encoding),
        ("bigquery:///my-project?Location=secret%zz", encoding),
        ("bigquery:///my-project?Location=secret%FF", encoding),
        ("bigquery:///my-project?OAuthType=3&AuthClientId=secret%00", encoding),
        (
            "bigquery:///my-project?DatasetId=secret-",
            "the value came from the connection URI",
        ),
        (
            // Would reach another method of the IAM Credentials service.
            "bigquery:///my-project?ImpersonateTargetPrincipal=secret%40example.com%3AgenerateIdToken%3Fx%3D",
            "bigquery.impersonate.target_principal must be a service account email address",
        ),
        (
            "bigquery:///my-project?ImpersonateDelegates=secret%40example.com%2Csecret%2Fpath",
            "bigquery.impersonate.delegates entry 2 must be a service account email address",
        ),
    ] {
        let error = set_option_error(&mut database, OptionDatabase::Uri, uri);
        assert_failure(&error, Status::InvalidArguments, &[fact]);
        assert_message_omits(&error, &["secret", "s\u{e9}cret", "evil.example"]);
    }
}

/// What its own option does not give back, the URI does not either, however its name is encoded.
#[test]
fn a_uri_reads_back_without_its_secrets() {
    let mut database = new_database();
    assert_string_option(&database, OptionDatabase::Uri, None);
    for (uri, expected) in [
        ("bigquery:///my-project", "bigquery:///my-project"),
        (
            "bigquery://Example.com/my-project/?DatasetId=data&Location=&&",
            "bigquery://Example.com/my-project/?DatasetId=data&Location=&&",
        ),
        (
            "bigquery:///my-project?OAuthType=3&AuthClientId=id&AuthClientSecret=hunter2&AuthRefreshToken=hunter2",
            "bigquery:///my-project?OAuthType=3&AuthClientId=id&AuthClientSecret=<redacted>\
             &AuthRefreshToken=<redacted>",
        ),
        (
            "bigquery:///my-project?OAuthType=2&%41uthCredentials=%7B%22private_key%22%3A%22hunter2=%22%7D",
            "bigquery:///my-project?OAuthType=2&%41uthCredentials=<redacted>",
        ),
    ] {
        set_option(&mut database, OptionDatabase::Uri, uri);
        assert_eq!(option_string(&database, OptionDatabase::Uri), expected);
        assert!(!format!("{database:?}").contains("hunter2"));
    }
}

#[test]
fn a_uri_replaces_the_whole_configuration() {
    let mut database = database_with(&[
        ("bigquery.project_id", "old-project"),
        ("bigquery.dataset_id", "old_dataset"),
        ("bigquery.location", "EU"),
        ("bigquery.endpoint", "old.example.com"),
        ("bigquery.storage_endpoint", "old-storage.example.com"),
        ("bigquery.allow_untrusted_endpoint", "true"),
        ("bigquery.auth_type", "json_credential_string"),
        ("bigquery.auth.credentials", AUTHORIZED_USER_JSON),
        ("bigquery.auth.credentials_type", "authorized_user"),
        ("bigquery.auth.client_id", "old-client"),
        ("bigquery.auth.quota_project", "old-quota-project"),
        ("bigquery.impersonate.target_principal", "old-target@example.com"),
        ("bigquery.impersonate.scopes", "old-scope"),
        ("bigquery.impersonate.lifetime", "30m"),
    ]);
    let old_clients = database.clients().clone();
    set_option(&mut database, OptionDatabase::Uri, "bigquery:///new-project");
    let fresh = database_with(&[(OptionDatabase::Uri, "bigquery:///new-project")]);
    assert_eq!(format!("{:?}", database.config), format!("{:?}", fresh.config));
    assert!(!Arc::ptr_eq(database.clients(), &old_clients));
}

#[test]
fn a_refused_uri_changes_nothing() {
    let uri = "bigquery://initial.example/initial-project?DatasetId=initial_dataset&Location=EU";
    let mut database = database_with(&[(OptionDatabase::Uri, uri)]);
    let (clients, before) = (database.clients().clone(), format!("{:?}", database.config));
    let invalid = "bigquery://changed.example/changed-project?Location=US&DatasetId=not-valid";
    let error = set_option_error(&mut database, OptionDatabase::Uri, invalid);
    assert_failure(
        &error,
        Status::InvalidArguments,
        &["bigquery.dataset_id", "connection URI"],
    );
    assert_eq!(format!("{:?}", database.config), before);
    assert_eq!(option_string(&database, OptionDatabase::Uri), uri);
    assert!(Arc::ptr_eq(database.clients(), &clients));

    let error = set_option_error(&mut database, Key::DatasetId, "not-valid");
    assert_message_omits(&error, &["connection URI"]);
}

#[test]
fn explicit_options_override_the_uri_in_any_order() {
    let explicit = [
        ("bigquery.project_id", "explicit-project"),
        ("bigquery.dataset_id", "explicit_dataset"),
        ("bigquery.location", "US"),
        ("bigquery.endpoint", "http://127.0.0.1:9050"),
    ];
    let uri = "bigquery://uri.example/uri-project?DatasetId=uri_dataset&Location=EU";
    for database in initialized(uri, &explicit) {
        for (key, expected) in explicit {
            assert_eq!(option_string(&database, key), expected, "{key}");
        }
    }
    // Of several URIs the last one counts.
    for (database, project) in initialized(uri, &[("uri", "bigquery:///other-project")])
        .iter()
        .zip(["other-project", "uri-project"])
    {
        assert_eq!(option_string(database, Key::ProjectId), project);
    }
}

#[track_caller]
fn assert_host_refused(database: &BigQueryDatabase, host: &str) {
    let error = database.new_connection().unwrap_err();
    let host = format!("host {host:?} over https");
    let facts = ["the host of the BigQuery URI", &host, "set bigquery.endpoint"];
    assert_failure(&error, Status::InvalidArguments, &facts);
}

/// Before any credential is looked for, so this does not depend on the machine's own.
#[test]
fn a_uri_cannot_choose_who_receives_a_credential() {
    for (authority, host) in [
        ("private.example", "private.example"),
        ("private.example:8443", "private.example"),
        ("googleapis.com.private.example", "googleapis.com.private.example"),
        ("127.0.0.1:9050", "127.0.0.1"),
        ("[::1]:9050", "[::1]"),
    ] {
        let uri = format!("bigquery://{authority}/my-project");
        assert_host_refused(&database_with(&[("uri", &uri)]), host);
        for options in [
            &[("bigquery.auth_type", "anonymous")][..],
            &[TOKEN[0], TOKEN[1], ("bigquery.allow_untrusted_endpoint", "true")],
        ] {
            for database in initialized(&uri, options) {
                database.new_connection().unwrap();
            }
        }
    }
    for authority in [
        "",
        ":8443",
        "BigQuery.GoogleAPIs.com:443",
        "bigquery-private.p.googleapis.com",
    ] {
        let uri = format!("bigquery://{authority}/my-project");
        for database in initialized(&uri, &TOKEN) {
            database
                .new_connection()
                .unwrap_or_else(|error| panic!("{uri}: {error}"));
        }
    }
}

/// The endpoint is trusted or not by where its current value comes from.
#[test]
fn trust_follows_the_last_endpoint_set() {
    const URI: &str = "bigquery://uri.example/my-project";
    for endpoint in ["http://127.0.0.1:9050", "https://uri.example"] {
        let options = [TOKEN[0], TOKEN[1], ("bigquery.endpoint", endpoint)];
        for database in initialized(URI, &options) {
            database.new_connection().unwrap();
        }
    }

    let mut database = database_with(&TOKEN);
    let set_token = |database: &mut BigQueryDatabase| {
        for (key, value) in TOKEN {
            set_option(database, key, value);
        }
    };
    set_option(&mut database, Key::Endpoint, "http://127.0.0.1:9050");
    set_option_error(
        &mut database,
        OptionDatabase::Uri,
        "bigquery://uri.example/my-project?DatasetId=not-valid",
    );
    database.new_connection().unwrap();

    set_option(&mut database, Key::AllowUntrustedEndpoint, "true");
    set_option(&mut database, OptionDatabase::Uri, URI);
    set_token(&mut database);
    assert_host_refused(&database, "uri.example");
    set_option_error(&mut database, Key::Endpoint, "https://proxy.example/path");
    assert_host_refused(&database, "uri.example");
    set_option(&mut database, Key::AllowUntrustedEndpoint, "true");
    database.new_connection().unwrap();

    set_option(&mut database, OptionDatabase::Uri, URI);
    set_token(&mut database);
    let endpoint = option_string(&database, Key::Endpoint);
    assert_host_refused(&database, "uri.example");
    set_option(&mut database, Key::Endpoint, endpoint);
    database.new_connection().unwrap();

    set_option(&mut database, OptionDatabase::Uri, URI);
    set_token(&mut database);
    set_option(&mut database, Key::Endpoint, "");
    assert_string_option(&database, Key::Endpoint, None);
    database.new_connection().unwrap();
}
