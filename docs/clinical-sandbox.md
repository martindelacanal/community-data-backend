# Synthetic clinical pilot

This module accepts training records for newly generated `CPTEST-` fixtures only. It has no API to import beneficiaries, associate a real beneficiary, or enable real clinical data. It is not a declaration of HIPAA compliance. Public health-event registrations, analytics, communication workflows and existing patient tables are not used for clinical storage.

## Deployment

Run `node scripts/migrateClinicalSandbox.js --target=development` first. The production deploy runs the same migration with `--target=runtime` on the application host before restarting the API. The migration verifies nine private tables and adds the finalization context, patient deletion and audit columns to older installations. It can run repeatedly.

Configure these values through the deployment's secret/configuration mechanism; never commit their values:

| Variable | Purpose |
| --- | --- |
| `CLINICAL_SANDBOX_ENABLED=true` | Enables the private synthetic routes; absent/false disables them. |
| `CLINICAL_OPENEMR_BRIDGE_URL` | HTTPS URL ending in `/interface/modules/custom_modules/oe-module-clinical-platform/public/bridge.php`. |
| `CLINICAL_OPENEMR_BRIDGE_SECRET` | Same high-entropy secret as the OpenEMR module's `CP_BRIDGE_SECRET`. |
| `CLINICAL_OPENEMR_CA_FILE` | Optional path to the trusted private certificate authority PEM; TLS verification remains enabled. |

The current adapter uses the dedicated HMAC bridge with a native OpenEMR technical account. It does not use the earlier OAuth proposal. The exact request body, logical `/v1/...` route, nonce, timestamp and separate human actor context are signed. Connection failures return a fixed `503` response; they never mark a record synced. OpenEMR should be reachable only on the private network. Allow up to 90 seconds for an initial finalization containing patient, encounter and record calls; each individual call has a 30-second limit and redirects are disabled.

All API paths below start with `/api/clinical-sandbox` and use the existing Bearer session. The API reads the active user and role from the database on every request. Admins and operations managers can manage private events, add fictional patients and create or edit drafts across specialties. An event volunteer needs a current write grant for the selected event to add a fictional patient and for the corresponding specialty to write a draft. Amendments and attachments require an explicit specialty write grant for all roles. Finalization requires an explicit finalization grant. A manager can request an explicit self-grant when creating an event.

## API contract

| Method/path | Result or input |
| --- | --- |
| `GET /status` | `enabled`, synthetic mode, `real_data_enabled:false`, OpenEMR configured/available, scanner availability and attachment types. |
| `GET /events` | Returns accessible events with `can_write_all_specialties` and the actor's explicit specialty grant, when present. |
| `POST /events` | Accepts `{name,start_date,end_date,grant_self}` and returns the new empty private event in `{event}`. |
| `GET /staff?search=...` | Managers can find eligible active staff by name, full name, username or email (at least two characters). Returns `{staff}` with each account's username. |
| `GET /events/:eventId/grants` | Manager-only `{grants}`, including revocations. |
| `POST /events/:eventId/grants` | `{user_id,specialties,can_write,can_finalize}`; finalize requires write. |
| `DELETE /events/:eventId/grants/:userId` | Revokes access for the next request, even with an existing JWT. |
| `GET /patients` or `/events/:eventId/patients` | `{patients}` accessible fictitious fixtures. |
| `DELETE /events/:eventId/patients/:patientId` | Admins, operations managers and event volunteers with a current write grant for a stand in this event can remove the whole fictional profile across stands. The operator confirms the selected test ID and its last four characters. Returns 204 on success or an authorized matching retry, and 409 if a native finalization is pending. |
| `POST /events/:eventId/patients` | Creates a fictional patient in the selected event. Send `display_name`, `date_of_birth`, `idempotency_key` and `synthetic_confirmed:true`. Optional fields are `sex` (Male, Female or Unknown) and `manual_id`. Returns `{patient}` with the unique `synthetic_code`. |
| `GET /patients/:patientId/records` | `{records}` filtered by current event/specialty access; usable after event dates. |
| `GET /patients/:patientId/export` | Audited JSON attachment with schema version, unit map and accessible history. `/records/export` is an alias. |
| `GET /patients/:patientId/export/fhir` | FHIR R4 `Bundle` collection, `application/fhir+json`, including protected attachment bytes. Same event/specialty permissions. |
| `POST /events/:eventId/patients/:patientId/records` | `{specialty,data,idempotency_key,synthetic_confirmed:true}` creates a draft. |
| `GET /events/:eventId/records/:recordId` | `{record}` with attachment metadata and finalization state. |
| `PATCH /events/:eventId/records/:recordId` | `{revision,data,synthetic_confirmed:true}` replaces draft fields with optimistic concurrency. |
| `GET /events/:eventId/records/:recordId/revisions` | `{revisions}` append-only snapshots with actor/action/time. |
| `POST /events/:eventId/records/:recordId/finalize` | `{revision,idempotency_key,synthetic_confirmed:true}`; clinical answers optional, explicit review and native save required. |
| `POST /events/:eventId/records/:recordId/amendments` | `{reason,data,idempotency_key,synthetic_confirmed:true}` creates a new draft referencing an immutable final. |
| `POST /events/:eventId/records/:recordId/attachments` | Multipart `file` and `synthetic_confirmed=true`; final native record required. |
| `GET /events/:eventId/records/:recordId/attachments/:attachmentId/download` | Authorized, audited native-document download with integrity check. |
| `POST /events/:eventId/feedback` | `{category,message,rating?}`; categories usability, clinical_form, technical, other. |
| `GET /events/:eventId/feedback` | Manager-only `{feedback}`. |

Deleting a fictional patient removes the profile, visits and attachments from the clinical pilot UI, reports and export routes. The application records the time and operator in the patient row and adds a patient-specific audit event. The original test ID stays reserved. Native OpenEMR records and finalized forms remain intact. An authorized database operator can restore application visibility by clearing both deletion fields on the exact event and patient and recording the recovery in the audit trail in the same transaction.

History and export also have `/events/:eventId/patients/:patientId/...` forms. Record IDs are UUID strings; event/patient/user IDs are integers. No patient names or record contents belong in URLs, telemetry or logs. All clinical responses set `Cache-Control: no-store, private`.

Fictional names can repeat. Manual IDs start with a letter or digit and allow up to 40 ASCII letters, digits and hyphens after the optional `CPTEST-` prefix. The server returns the prefix and converts the suffix to uppercase. A duplicate manual ID returns `409 PATIENT_ID_IN_USE`. For an automatic ID, omit `manual_id` and reuse the submission's random idempotency key on retry. The server returns the same patient for an exact automatic retry. The event, actor and key together identify that submission.

Structured schema version 1 is implemented in `api/services/clinicalValidation.js`: common notes, dated follow-up, medications/allergies, explicit not-assessed fields, general/clearance vitals with named units, dental tooth notation and entries, optometry eyes, and clearance decision/restrictions. Missing values are preserved as absent/null; the module produces no clinical recommendation. Unknown fields, invalid measurement ranges and ambiguous tooth numbering are rejected.

## Event reports

`GET /events/:eventId/reports/:specialty` returns aggregate counts for General Medicine (`general`), Medical Clearance (`clearance`), Dental (`dental`) or Vision (`optometry`) at the selected private event. Administrators and operations managers can read all four reports. Each volunteer needs read access to the requested specialty at that event. The endpoint returns the labels, counts and coverage used on screen, in the CSV download and in the printable report.

The cohort contains distinct active fictional patients with a saved draft or finalized visit at the selected stand. An amendment replaces the record it supersedes. For repeated independent visits, the most recent explicitly recorded answer to each question wins. Enter procedure and glasses counts as cumulative amounts for the patient at that event. A missing answer and a recorded zero produce different coverage and export values.

For tooth extractions, fillings and dental X-rays, the report uses the latest visit that records a status or quantity for that procedure. Yes and No determine whether the patient received it. A quantity alone also establishes receipt when positive or absence when zero, including on older forms. The report lists explicit Unknown and unrecorded procedures separately. A status alone contributes no quantity. Only recorded quantities contribute to the procedure or image total, and its coverage shows the number of patients with an actual quantity.

Glaucoma and cataracts appear in the Vision condition totals. Older Dental answers remain available in patient history, revisions and FHIR exports. In the clinical template catalog, each section exposes its current questions in `fields` and historical definitions in `retired_fields`. Saving or amending a historical dental record preserves its retired answers.

Age is calculated on the event start date. Sex comes from the fictional profile. ZIP, ethnicity, services, conditions, referral reasons and screening results come from recorded fields. Where a stand has no screening answer, an explicit Medical Clearance flag can fill the gap if the viewer also has access to that specialty. The report never applies clinical thresholds to measurements or interprets free text as a diagnosis. Text entered in the dedicated other-condition field contributes to its aggregate category without exposing its contents.

General Medicine covers the basic visit and the OpenEMR v2 template. Medical Clearance covers the simple vital-signs form and SF 513 consultations. The form-usage section shows how many people used either form and how many used both. Measurement and documentation rows count each person with evidence in at least one current visit. A complete blood pressure requires both components in the same visit. These indicators disclose neither the measurements nor the contents of a clinical note.

General Medicine also counts affirmative structured review-of-systems responses, with family history labeled separately. Its abnormal-screening section requires access to Medical Clearance and uses the explicit flags there for the same patients and event. The Medical Clearance report uses its own explicit flags. Its decision rows use the basic form's recorded decision, and its SF 513 rows use the recorded urgency, consultation documentation and explicit responses about the encounter.

Vision staffing counts and declared service value in USD are event-level entries maintained by a manager. They may be left blank. Reports and exports omit patient identifiers and visit-level detail.

## Integrity and recovery

Draft changes require the current revision and return `409` when stale. Every successful draft/update/final/amendment writes a separate snapshot. Final records cannot be edited; an amendment preserves its parent and reuses the same native encounter. Amend the latest final revision when one already exists.

Beginning finalization persists the original recorder/finalizer context and freezes the draft before calling OpenEMR. `finalization_pending:true` and `finalization_actor_id` explain this state to the UI. If the bridge fails, the same authorized finalizer can retry with the same revision and a new client idempotency key; the stable native key and actor context prevent duplicates after an ambiguous native commit. A different actor cannot take over that pending finalization. A committed final accepts exact client-key replay and otherwise remains immutable. Avoid manually clearing a pending finalization without reconciling native state first.

Attachments are capped at 5 MiB with bounded upload concurrency and per-user rate limits. Bytes remain in memory quarantine, images are decoded/re-encoded to remove metadata, and active PDF constructs are rejected. The conservative static-PDF policy also rejects compressed object streams, interactive forms, external links and embedded files; use a flattened static PDF or PNG/JPEG when rejected. Every file also requires the native ClamAV scanner to report healthy and scan before native encrypted document storage. A healthy scanner is a prerequisite for all three types, including images. No local/public copy is written. Native attachment keys include the record UUID as well as the content hash.

## Verification

Run unit tests with `node --test api/services/clinicalValidation.test.js api/services/clinicalOpenEmr.test.js`.

After development migration, set `RUN_CLINICAL_SANDBOX_INTEGRATION=development` and run `node --test api/routes/clinicalSandbox.integration.test.js`. This test uses the actual development database and HTTP router with isolated synthetic staff/events and cleanup. The OpenEMR adapter is an explicit test double. It exercises role spoofing, event/patient isolation, revocation, real-data markers, parallel idempotency, optimistic editing, immutable finals, ambiguous native-commit recovery, actor preservation, amendment encounters, attachment protection, history export and feedback permissions. Passing it does not prove the deployed OpenEMR/TLS/scanner installation; verify those separately against the actual bridge.

Real-data readiness, legal agreements, licensed-clinician identity verification, MFA/session policy, durable distributed rate limiting, production retention/recovery and operational monitoring remain separate requirements before any real clinical release.
