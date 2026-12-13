# Security Policy

## Reporting a vulnerability

Report suspected vulnerabilities privately. Use the [Orchestrator private vulnerability reporting form](https://github.com/rejenttai/rejentt-orchestrator/security/advisories/new) if available. If it is unavailable, use RejenttAI's existing [Rejentt private reporting form](https://github.com/rejenttai/rejentt/security/advisories/new) and identify the affected repository as `rejentt-orchestrator`. The [official security page](https://krypper.com/security/) publishes the organization's reporting channel and availability. If neither private form is available, do not post vulnerability details in public issues, discussions or pull requests; wait for a confirmed private channel. Include the affected revision, impact and minimal reproduction in the private report. Never submit credentials.

## Supported versions

Design stage only; no production deployment recommended or supported release line.

## Security boundaries

Ingress, authentication, scheduler, workspace, runtime and publisher. Fail closed on unauthorized requests, isolate untrusted code, protect secrets and enforce least privilege. Expand the policy before experimental release.
