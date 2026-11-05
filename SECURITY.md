# Security policy

## Reporting a vulnerability

Please do not report exploitable security issues in a public issue. Contact the repository owner privately through GitHub with a description, impact, and steps to reproduce. Avoid including live credentials or personal data in the report.

## Credential exposure

If a credential, private key, or sensitive endpoint is found in this repository, assume it is compromised. Revoke or rotate it with its provider first. Removing a file in a later commit does not erase prior Git history, clones, forks, caches, or artifacts. History cleanup may require rewriting Git history and coordinating with collaborators; it is not a substitute for credential rotation.

Use least-privilege IAM roles and short-lived credentials. Keep secrets out of source control and restrict Kafka network access.
