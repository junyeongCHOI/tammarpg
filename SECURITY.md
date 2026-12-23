# Security

## Report a vulnerability

Use [Report a vulnerability](https://github.com/junyeongCHOI/tammarpg/security/advisories/new) to send a private report. Do not open a public issue. Include the version, the SDK, the steps to reproduce it and the impact.

## What tammarpg protects

- **Roles** — Only the schema owner and roles named in [`sql/grant.sql`](sql/grant.sql) or `grant_events` can use the schema. A granted role reaches every lane, so grant it only to services you trust. tammarpg does not separate tenants that share a role.
- **Payloads** — tammarpg stores payloads as you send them and does not encrypt them. Encrypt sensitive fields before you publish. Dead letters keep their payloads until you redrive or discard them.
- **Undecodable payloads** — A consumer-group claim fails only the event or the frame that it cannot decode. Handlers receive the other events.
- **Connections** — The database driver sets up TLS. See [TLS](README.md#tls).
