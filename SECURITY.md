# Security policy

bigquery-adbc accepts private vulnerability reports for the latest release and `main`. The project
has one maintainer and cannot guarantee a response time.

## Reporting a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/fornwall/bigquery-adbc/security/advisories/new).
Include the driver revision, impact and steps to reproduce. Remove credentials and private data.

## Scope

- Credentials exposed through errors, logs, option getters or requests to a destination outside
  the [endpoint rules](docs/AUTHENTICATION.md#where-credentials-may-be-sent).
- Memory safety errors or panics crossing the C boundary during calls that meet the ADBC contract.
- Crashes, memory safety errors or unbounded resource use while decoding malformed server responses.

Check the [known limitations](docs/LIMITATIONS.md) and endpoint rules for documented exposures.
Report an impact beyond those descriptions here. Report dependency issues to the dependency
maintainer unless the driver's use of the dependency causes the vulnerability.
