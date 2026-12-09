Stop retaining request headers as process-wide OIDC credentials. Lookups honor the current request header instead of using a previous request’s token; outside a request they use the configured token file, environment, or local CLI refresh as applicable.

Upgrade `vercel-queue` alongside this release if your background lease renewals depend on request-header OIDC credentials.
