#!/usr/bin/env bash
# Test REST fallback when Storage Read returns PERMISSION_DENIED, as
# BIGQUERY_ADBC_STORAGE_READ_DENIED_SERVICE_ACCOUNT: an account that can create query jobs in the
# test project but lacks bigquery.readsessions.create. The driver uses ADC to impersonate it;
# this also checks the driver's IAM Credentials exchange against the live service.
set -euo pipefail

# shellcheck source-path=SCRIPTDIR source=lib/google-cloud-preflight.sh
. "$(dirname -- "$0")/lib/google-cloud-preflight.sh"
require_bigquery_project

export BIGQUERY_ADBC_STORAGE_READ_DENIED_SERVICE_ACCOUNT=${BIGQUERY_ADBC_STORAGE_READ_DENIED_SERVICE_ACCOUNT:-bigquery-adbc-no-readsession@${BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT}.iam.gserviceaccount.com}

exec "$(dirname -- "$0")/run-one-live-test.sh" storage_read_permission_denied_falls_back_to_rest "$@"
