# Dependency and credential maintenance

Use Node 26 LTS (26.15.1 or later in the 26.x line) as pinned in `.nvmrc`.
Keep the NVM default, PM2 interpreter and systemd startup path in sync.
Install from the lockfile with `npm ci`. Run these checks on any dependency change.

- `npm ls --all`
- `npm audit --include=dev` and `npm audit --omit=dev`
- `npm audit signatures` for registry packages. SheetJS is downloaded from
  the publisher's CDN and checked against the integrity in the lockfile.
- `npm test` in a clean workspace without production environment variables.
  Run opt-in database tests only against a disposable local database.

## Database transport

The application pool and the maintenance scripts share
`api/connection/databaseTransport.js`. Connect to RDS by its full AWS
hostname. The driver checks the certificate chain and hostname using the
RDS roots from `aws-ssl-profiles`. For a different TLS host set
`DB_SSL_CA_FILE` to the trusted CA bundle. Use an absolute path readable
by the service account.

For a loopback-only MySQL development instance using `caching_sha2_password`
without TLS, full authentication can require `DB_SERVER_PUBLIC_KEY_FILE`.
Point it to a trusted copy of the server's **public** key, obtained from the
local installation or the database administrator. Keep key files out of
the repository. Never disable certificate checking to restore connectivity.

## Private configuration

Set secrets in a private environment or the ignored `.env` file readable
only by the service account. Never put the values into commands, logs,
sample configuration, tickets or commits.

- `REPORT_ZIP_PASSWORD` protects encrypted client reports. The deployment
  checks it before replacing the running application. Coordinate rotation
  with recipients over a separate channel. Keep access to older archives
  under the organization's retention policy.
- `IMPORT_CREDENTIALS_PASSWORD` is a different, per-import secret used by
  the historical Banning import tools. A new encrypted ZIP contains only
  the new accounts and their individual temporary credentials. Restrict
  access to these files and remove them after secure delivery under the
  organization's retention policy.
- `LEGACY_IMPORT_PASSWORD` is limited to historical account maintenance.
  Supply it only to an authorized one-off job. Keep it out of the server
  process. Deploying the API does not run those scripts or reset existing
  credentials. Plan assisted resets for any accounts still using historical
  shared passwords.

The report and import passwords cannot be made private by deleting a
literal from source history alone. Rotate any previously committed values
and review historical exports with their owners.
