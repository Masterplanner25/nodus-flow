# Security Policy

## Supported versions

Fixes go into a new release of the latest minor version. They are not backported.

| Version | Supported |
|---|---|
| 0.3.x (`nodus-flow`) | Yes |
| 0.2.x (`nodus-flow`) | No: a rehydrated wait ignores its correlation ID (#7), a handler returning `None` is re-run (#9), and timeouts are not enforced (#6) |
| 0.1.x (`nodus-workflow`, the old name) | No: fixes go to `nodus-flow`; `pip install nodus-workflow` now installs it |

## Reporting a vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Report privately to: **shawnknight@the-master-plan.com**

Include a description, steps to reproduce, and potential impact.
You will receive a response within 72 hours.
