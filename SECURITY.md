# Security policy

## Reporting a vulnerability

Please report vulnerabilities privately, through
[GitHub's form](https://github.com/fornwall/bigquery-adbc/security/advisories/new). Say which
version you use, what an attacker could do and how to reproduce it. Leave out credentials and
private data.

Reports are accepted for the latest release and for `main`. The project has one maintainer, who
cannot promise a response time.

## What counts

- Credentials that end up in an error, a log or an option's value, or that are sent to a host that
  the [rules for endpoints](docs/AUTHENTICATION.md#where-credentials-may-be-sent) do not allow.
- Memory errors, or a panic that reaches the calling program, when the caller follows the ADBC
  specification.
- Crashes, memory errors or unlimited use of memory or time when a server sends malformed data.

Some risks are known and documented, in those rules, in the [limitations](docs/LIMITATIONS.md) and
in the [upstream issues](docs/UPSTREAM.md). Please report them only if the impact is worse than
described.

A vulnerability in a dependency belongs with that project, unless the way this driver uses it is the
problem.
