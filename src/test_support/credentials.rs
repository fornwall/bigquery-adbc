//! Fake credentials, and synthetic material for real ones.

use std::fmt;
use std::sync::Arc;

use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider, EntityTag};
use google_cloud_gax::error::CredentialsError;
use http::HeaderMap;
use serde_json::{Value as JsonValue, json};
use tokio::sync::Notify;

use crate::config::{ClientConfiguration, Credentials, DatabaseConfig};
use crate::error::CredentialFailure;
use crate::options::AuthenticationType;

/// Credentials that ask `mint` for a token for every request, and add no header to it.
pub(crate) fn minted_by<F>(mint: impl Fn() -> F + Send + Sync + 'static) -> Credentials
where
    F: Future<Output = Result<(), CredentialFailure>> + Send + 'static,
{
    struct Minting<M>(M);

    impl<M> fmt::Debug for Minting<M> {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("Minting")
        }
    }

    impl<M, F> CredentialsProvider for Minting<M>
    where
        M: Fn() -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), CredentialFailure>> + Send + 'static,
    {
        async fn headers(&self, _: http::Extensions) -> Result<CacheableResource<HeaderMap>, CredentialsError> {
            (self.0)().await?;
            Ok(CacheableResource::New {
                entity_tag: EntityTag::new(),
                data: HeaderMap::new(),
            })
        }
    }

    Credentials::from_library(Minting(mint).into())
}

/// Credentials whose universe is asked for in vain, which `asked` tells.
pub(crate) fn of_unanswered_universe(asked: Arc<Notify>) -> Credentials {
    #[derive(Debug)]
    struct Unanswered(Arc<Notify>);

    impl CredentialsProvider for Unanswered {
        async fn headers(&self, _: http::Extensions) -> Result<CacheableResource<HeaderMap>, CredentialsError> {
            Err(CredentialsError::from_msg(false, "the universe comes first"))
        }

        async fn try_universe_domain(&self) -> Result<Option<String>, CredentialsError> {
            self.0.notify_one();
            std::future::pending().await
        }
    }

    Credentials::from_library(Unanswered(asked).into())
}

/// A user's credentials, whose refresh token is redeemed at `token_endpoint`.
pub(crate) fn of_user(token_endpoint: &str) -> Credentials {
    let mut settings = DatabaseConfig {
        authentication_type: AuthenticationType::UserAuthentication,
        allow_untrusted_endpoint: true,
        ..DatabaseConfig::default()
    };
    settings.user_authentication.client_id = Some("client-id".into());
    settings.user_authentication.client_secret = Some("client-secret".into());
    settings.user_authentication.refresh_token = Some("refresh-token".into());
    settings.user_authentication.access_token_endpoint = Some(token_endpoint.into());
    ClientConfiguration::build(&settings).unwrap().credentials
}

/// A service-account key document for `client_email` that can really sign a token.
pub(crate) fn service_account_json(client_email: &str) -> JsonValue {
    json!({
        "type": "service_account",
        "project_id": "data-project",
        "private_key_id": "0123456789abcdef",
        "private_key": TEST_PRIVATE_KEY,
        "client_email": client_email,
    })
}

/// An `authorized_user` document whose refresh token is exchanged at Google's default endpoint
/// unless the caller sets `token_uri`.
pub(crate) fn authorized_user_json() -> JsonValue {
    json!({
        "type": "authorized_user",
        "client_id": "client-id",
        "client_secret": "client-secret",
        "refresh_token": "refresh-token",
    })
}

/// Where [`impersonated_document`] mints its token.
pub(crate) const IMPERSONATION_URL: &str = "https://iamcredentials.googleapis.com/v1/projects/-/\
                                            serviceAccounts/target@data-project.iam.gserviceaccount.com:\
                                            generateAccessToken";

/// A workload identity federation document whose subject token file is never read.
pub(crate) fn external_account_document() -> JsonValue {
    json!({
        "type": "external_account",
        "audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": "https://sts.googleapis.com/v1/token",
        "credential_source": {"file": "/unused/subject-token"},
    })
}

/// An `impersonated_service_account` document whose source credential is `source`.
pub(crate) fn impersonated_document(source: JsonValue) -> JsonValue {
    let mut document = json!({
        "type": "impersonated_service_account",
        "service_account_impersonation_url": IMPERSONATION_URL,
    });
    document["source_credentials"] = source;
    document
}

/// An OAuth token endpoint's answer granting `token` for an hour.
pub(crate) fn token_grant(token: &str) -> (u16, JsonValue) {
    (
        200,
        json!({"access_token": token, "expires_in": 3600, "token_type": "Bearer"}),
    )
}

/// A throwaway 2048-bit RSA key, belonging to no account.
///
/// It has to be a real key: service-account credentials mint their bearer token by signing a
/// JWT locally, so an unparsable key would fail the request before it reached the mock.
pub(crate) const TEST_PRIVATE_KEY: &str = concat!(
    "-----BEGIN PRIVATE KEY-----\n",
    "MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQCYtPWhLUVCR0ox\n",
    "dt35g42+qK+Lf+CbCdrANlWnZA2nos/XAGximbwkbj1lTknAGuD6NEl2TrCgDY0w\n",
    "YopV0wT5DYzaDIv/lwTCXLkTB4K74zFW1O7EOdfRidhVoZxbfAHlU4uECvNGlhhD\n",
    "SkQBUbd4tR+AFZh1jiMRNWDZSU+Q4j0FfUTriO/C+/hpsYD6HJSU6JVLeOP5fQ0A\n",
    "qTH0o8JU8WVSpSlUaKSyO/upxMOMktBvAoHteK/Cg5ORLwxxfv1UV5+1uzZTZqzv\n",
    "3/NXYxkhB/Qrq7gOd0y84wd0F7p8GI5SqyD4pqZjFhIIX8jV6pS8oOxjkw/3VHXg\n",
    "MTkUCTyxAgMBAAECggEAKkFEiJ1kwULFwmswYAcpdTzrGlA/v9bZu38tc1yptJ3G\n",
    "IimhVCVTHMeOYJZprOkjIMjQHRcII7msPFvACKCUCzBXLczz/jz1Ga0bnyrgX4ot\n",
    "0GeqTAzvbbFVddh60gu94I2eGOMIzxrgStpld/H7MUD5HvGa1siGZpAdJPL2u9GY\n",
    "z8y3M1MrHE4lqv55zrvtlVPXWF/PFoXf6OS59P9BX7tRHCIubVZVtCA6+FXOIcch\n",
    "qaMGxywpe2jG1bjq5kyBEY+ZZw7m2aBkhkOEn7i9izz2o3M76WOTOIO3AmOuzP4L\n",
    "/8MfZDI6Q6otOWolwA+z+sYxIgnmI+/tdIMOFm8U8wKBgQDR6f/FOYez1bVmqlcp\n",
    "L0C55PtQmjKv/VRm5jJw3pkCq+Z9brSkTFGWidlYaqcKmR2hhvQAyInYgEUab6hF\n",
    "q92+Bqp8RcOA/lFbUkBVfvHQBReet6nM976V/SLstuwP1yREwc0kTAGGJ1Cy1ntq\n",
    "01ZGx2u01MzrOmahmSvvqWgtawKBgQC6O7CsB0PEZpr7Egon1buAUoZFKY+PrPNG\n",
    "PzcDIMvC+IueD3/qqGHGTdogoWg1vBhhcMu4KVTIXyT3w+L2zuYcUG09UXUAs4OG\n",
    "q9hzwMcY9Q3cVv4JxQ5vq4PVK5FcYr+3fRLhWNFyKyY8RM9v1FrOdK3636fIblN4\n",
    "o7Q2g61JUwKBgFmOM4i5GqQmsNW0JqtzdXHZtz6UCrv6oF+mJi7xSOZS4GrzKC5Q\n",
    "QR6wgQGvvsROvs2C/ea3p9euIc09hdTzlg7UWTfbq6UE20DSvo+7MP9GrOUSBmdj\n",
    "6vOio5vKDrxTVS3gYNzzcFMDwvIJf2376/sWaWUkxKg2qkKXTp9Y7xExAoGABVEU\n",
    "7yRZ8+51+DsAnTiF3Nj+SlUwawql+1hsqqMyDgPogH+yyDE8cVvhoVLaVcZj78w3\n",
    "lK9hY0MMHCK0hRVNDnvhUoHT1ExLsfmP+WYEiRrd5W96Wy8MBXYhEmHnCXssPAHP\n",
    "Gy3c9OR0d/4C6g9m9EPyf5oJATjdGzGZQIEr3k8CgYBixCLvBoIbDdWsNVa7VGr/\n",
    "AtQ7FfpqpfB6m2Wj9Ifl+ozg2AHGGv6e0BhYXLOAPpjSv5WOvhSdCJLKu4q4YVR/\n",
    "wWwxvJqcC6ncvr05sll3r3UeJqt7/sAjo9UdnrF1vfLSbDIX10ByBTEqwtrAMTpC\n",
    "Ds2mzQh6O8IqdHZt3REjQg==\n",
    "-----END PRIVATE KEY-----\n",
);

/// A certificate for 127.0.0.1 that [`TEST_PRIVATE_KEY`] signed itself, valid until 2126.
pub(crate) const TEST_CERTIFICATE: &str = concat!(
    "-----BEGIN CERTIFICATE-----\n",
    "MIIDAzCCAeugAwIBAgIUeYMBA3PtdDwjo9+EZksg9tkR4iswDQYJKoZIhvcNAQEL\n",
    "BQAwDzENMAsGA1UEAwwEdGVzdDAgFw0yNjEyMTAwMjM5MzhaGA8yMTI2MTExNjAy\n",
    "MzkzOFowDzENMAsGA1UEAwwEdGVzdDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCC\n",
    "AQoCggEBAJi09aEtRUJHSjF23fmDjb6or4t/4JsJ2sA2VadkDaeiz9cAbGKZvCRu\n",
    "PWVOScAa4Po0SXZOsKANjTBiilXTBPkNjNoMi/+XBMJcuRMHgrvjMVbU7sQ519GJ\n",
    "2FWhnFt8AeVTi4QK80aWGENKRAFRt3i1H4AVmHWOIxE1YNlJT5DiPQV9ROuI78L7\n",
    "+GmxgPoclJTolUt44/l9DQCpMfSjwlTxZVKlKVRopLI7+6nEw4yS0G8Cge14r8KD\n",
    "k5EvDHF+/VRXn7W7NlNmrO/f81djGSEH9CuruA53TLzjB3QXunwYjlKrIPimpmMW\n",
    "EghfyNXqlLyg7GOTD/dUdeAxORQJPLECAwEAAaNVMFMwHQYDVR0OBBYEFIWXV3e1\n",
    "tjsNpsuNwlR+gJ7lPl2AMA8GA1UdEQQIMAaHBH8AAAEwDAYDVR0TAQH/BAIwADAT\n",
    "BgNVHSUEDDAKBggrBgEFBQcDATANBgkqhkiG9w0BAQsFAAOCAQEAMgfuUuxhv1Ks\n",
    "w7T5Qw9Ie7NaTid2/n0p/coTRktCWYasSdoWZYXH+ocKyJ/zq3vZRxlAC/z9ssyd\n",
    "4CiYBSrX9ksp/gMWsqXZpVLf9NXCi3S+tdB4NkwLZLpDh2EVrvtySjjjY4xEhW6o\n",
    "Eusto4QxoEJkyxVOdcXl9H0jJbIBCGttyEr697epn3vtcN7EACsTtTN6I9v63TTB\n",
    "riQlOOahcweaaR2HIXuSOOwpSohuOinDcyEpfJneu744Md8etR1rpFOaefDYn49s\n",
    "msw0ma9S1UuQGSJPQDRTCwXKFJv4EZIPqsgWklluEjKzEQb8NYwSH1qRYdEKkAjH\n",
    "UvAilrqmEg==\n",
    "-----END CERTIFICATE-----\n",
);
