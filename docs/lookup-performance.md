# Lookup and directory performance

The backend deployment runs `node scripts/ensureLookupIndexes.js --apply` before restarting PM2. Running without `--apply` only checks metadata. The script uses a five-second metadata lock timeout and requires MySQL online index creation with concurrent DML. A conflicting definition or unsupported online operation stops the migration. Retry after contention clears. A previous application build can continue using these additive indexes.

| Table | Lookup | Index |
| --- | --- | --- |
| user | Sign-in and enabled, non-deleted beneficiaries by phone | idx_user_phone_role_status |
| client_user | Organizations of one beneficiary during pickup | idx_client_user_by_user |
| calendar_event | Enabled dates, month ranges and upcoming distribution days | idx_calendar_active_date |

Use `EXPLAIN ANALYZE` on read-only queries with synthetic values to check the chosen keys. InnoDB supplies the primary key in each secondary index. No account uniqueness rule changes. Roll back application code independently. Only remove an index if the migration log shows it was added here and a review confirms a regression.

The public resource catalog accepts `view=map`. This view returns the localized card, coordinates, contact actions, filters, today's status and a single image URL. The ordinary view retains full descriptions, schedules and image variants. Both views use the same filters and stable ordering. Request pages of up to 1,000 records. Overnight hours are evaluated in America/Los_Angeles using today's opening or yesterday's closing.

For a smoke test, request the same page with and without `view=map`. Compare IDs, coordinates, language, open status and total. Test a page beyond the end, a month in the calendar, and the public filters with and without `withResourcesOnly=true`. Check gzip or Brotli on large public catalogs and identity encoding when requested. Avoid printing signed URLs or personal records.

Run `npm test` for isolated checks. The manual report delivery tool is excluded from test discovery and requires an explicit send command. It uses real mail and must never be part of a test or deploy step.

Global search evaluates a resource's matching filters, services, prices, city and attributes using independent membership queries. This avoids multiplying rows across unrelated associations. Search still includes partial matches in localized text and contact fields. It reads only the two weekdays needed for the current opening status. To compare revisions, use public sample terms in both languages. Compare all matching IDs, the first 20 events, 30 articles and 20 resources, and the empty response. Keep search text and returned addresses out of application logs.

## Retried interaction sessions

POST `/api/interaction/session/start` returns 201 for a new visit or 200 for a retry of the same visit. Both responses contain the original `sessionPublicId`. Reuse the same ID only for retries. Sending more than 36 characters returns 400. A different visitor, account, path, route group, page type or entity using an existing ID receives 409.

The unique index on `public_id` handles concurrent inserts. Only a duplicate requires an additional lookup. A retry cannot reopen a closed visit or change its duration, attribution or metadata. Run `node --test api/routes/interactionSession.test.js` to verify the handler without writing analytics or calling geolocation.
