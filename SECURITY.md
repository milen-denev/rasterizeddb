# Security policy

## Reporting a vulnerability

Report it privately, through GitHub: **Security → Report a vulnerability** on this repository
(https://github.com/milen-denev/rasterizeddb/security/advisories/new). Please do not open a public issue for it.

Include the version, how the server was started (protocols, authentication), and the smallest input that shows the problem. A proof of concept helps; so does a proposed fix.

## What to expect

- An answer within five working days.
- A fix in the next release for anything confirmed, or sooner for a serious one, and an advisory published once a fixed release exists, with credit to the reporter unless they ask otherwise.
- Disclosure is coordinated: we ask for up to 90 days from the report, and publish earlier when the fix is out.

## Supported versions

Security fixes go into the newest release. Upgrade to it to receive them.

## Scope

The server and its listeners (PostgreSQL, MySQL, SQL Server, native, key/value, broker), the gateway, the client libraries and the embedded engine. For RasterizedDB Cloud, use the same channel.
