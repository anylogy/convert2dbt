# Security policy

## Supported versions

Anylogy provides security fixes for the latest minor release on the `main` branch.

| Version | Supported |
| :--- | :--- |
| `0.1.x` | Yes |

## Report a vulnerability

Do not open a public GitHub issue for a security vulnerability.
Use GitHub private vulnerability reporting under the **Security** tab of `anylogy/convert2dbt`.
If you cannot use GitHub private reporting, contact Anylogy through [anylogy.com](https://anylogy.com).

Include the following details in your report:

- The affected skill (`inf2dbt` or `odi2dbt`) and version from `VERSION`.
- A minimal synthetic XML input or command sequence that reproduces the issue.
- The security boundary that failed and the observed output.

Anylogy acknowledges vulnerability reports within 5 business days and coordinates disclosure after a fix is ready.

## Security scope

The following failures are in scope for security reports:

- Egress guard bypasses that send traffic to hosts outside `LLM_ALLOWED_HOSTS` or over plain HTTP off loopback.
- Secret or literal redaction leaks into LLM gateway requests, logs, or SQLite state ledgers.
- XML entity expansion, external DTD fetches, or path traversal during `ingest`, `propose`, or `convert`.
- Code or Jinja injection from untrusted ETL export text into generated SQL, YAML, or Airflow Python DAG files.
- Wheelhouse checksum or approval signature verification bypasses.
