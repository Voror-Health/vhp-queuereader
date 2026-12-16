# vhp-queuereader

The Endeavour **Queue Reader** (reads exchange IDs from a RabbitMQ queue and runs the configured pipeline on each one:
inbound transforms, protocol/DPA checks, subscriber transforms, posting on to the next queue), ported to
**Java 21 / MySQL 8.4 / Casdoor**.

Source: `D:\GithubBackup2\EDS\src\eds-queuereader` (branch `vor-sync`; identical to `endeavour\EDS\src\eds-queuereader`).
Packages stay `org.endeavourhealth.queuereader.*`. `Main`, `RabbitHandler`, `RabbitConsumer`, `InsertIntoQueue` and
all `routines/*` are the original code; the only edit to them is one call in `Main` (see below).

It is still a **stand-alone program**, not a webapp: one JVM per queue, no Tomcat, no servlet API and no Casdoor
valve. The Casdoor work is all outbound (the tokens it presents to other services).

## What changed

| Area | Original | Now |
|---|---|---|
| Java | 8 | 21 (`mvn package` with JDK 21) |
| DPA checks in the pipeline (`OpenEnvelope`, `DetermineRelevantProtocolIds` via `PublisherHelper.hasDpa`) | core `OrganisationCache` read the Data Sharing Manager tables | **vhp-datasteward** `GET /organisation/hasDPA`, through this app's copy of `OrganisationCache` (the same override as vhp-messaging-api) |
| Subscriber lookup in the protocol step (`RunDataDistributionProtocols` → `SubscriberHelper` → `ProjectCache.getValidDistributionProjectsForPublisher`) | DSM tables `organisation`, `master_mapping`, `project` (DB row `db_data_sharing_manager`) | **vhp-datasteward** `GET /organisation/distributionProjects?odsCode=`, through this app's copy of `ProjectCache`. Same rule: the publisher's PUBLISHER→PROJECT mappings, distribution type (4), active (0), in date, authorised; each project's `config_name` is a subscriber config |
| Tokens for secured calls made by the transforms (UPRN API in `UPRN`, DDS-UI re-queue in `EmisCsvHelper`, routines `SD131testDdsuiBackendCall` etc.) | common security `KeycloakClient`, password grant to Keycloak | **Casdoor** service token (`casdoor/CasdoorServiceAuth`), through this app's copy of `KeycloakClient` |
| Payload file paths (`ExchangeHelper.parseExchangeBody` / `parseExchangeBodyOldWay`, used by every inbound transform) | every path joined onto `shared_storage_path` (`common_config`) | relative paths: the same. **Absolute** paths (`s3://...`, `/mnt/...`, `C:\...`), which vhp-sftpreader sends for a configuration with its own `shared_storage_path`, are used as they are; if they're outside this queue reader's root the location is checked first and an unreadable one fails the exchange with a `PayloadStorageAccessException` that says where and what access is missing (2026-11-25), through this app's copy of `ExchangeHelper` |
| IM lookups by the transforms (`IMClient`, mostly through transforms' `IMHelper`; routines `CQC`, `SpecialRoutines`) | library `org.endeavourhealth.im:client` 1.25 (JDK 8): a new javax JAX-RS client per call, no timeouts, Keycloak token for the user in `information-model`/`api-internal` | **vhp-information-model's `client`** (`org.endeavourhealth.im:vhp-im-client` 1.0-SNAPSHOT; the 1.25 that transforms brings is excluded in this pom; same class and public API): `java.net.http`, 10 s connect / 60 s request timeouts, 401 retried once, and **this app's Casdoor service token** (set by `QueueReaderServices`, `casdoor/IMClientTokens`) (2026-11-26) |
| Start-up | `ConfigManager.initialize` then the command / queue | the same, plus `QueueReaderServices.initialise()` straight after `ConfigManager.initialize` (checks the overrides and that `IMClient` is the port, gives `IMClient` the Casdoor token, sets up the Casdoor token and DataSteward client) |
| JAX-RS client (library code: `PostToRest`, `Snomed`, `EmisCsvHelper`, `UPRN`, `QueueHelper`) | Jersey 2.25.1 + hk2 2.5 betas | Jersey **2.48** + hk2 2.6.1. Still the `javax.ws.rs` API: this is not a Tomcat 11 webapp, so it stays javax rather than moving to Jakarta, and no Jersey 3 is bundled, so the two can't mix |
| JAXB (pipeline config XML, library items) | bundled with JDK 8; jaxb-impl 2.3.0 from transforms | `javax.xml.bind:jaxb-api` 2.3.1 + `jaxb-impl` 2.3.9 (2.3.0 calls `Unsafe.defineClass`, gone in Java 11+) |
| Hibernate 5.2 proxies | javassist from the BOM | javassist 3.30.2-GA |
| Jackson, Dropwizard metrics | 2.9.8, 4.1.x | 2.18.1, 4.2.28 (as the other VHP apps running this pipeline code) |
| Databases | MySQL; PostgreSQL driver bundled | **MySQL only**. The PostgreSQL driver (42.7.4, `runtime`) is bundled again only because core's `ConnectionManager.isPostgreSQL()` does `instanceof org.postgresql.jdbc.PgConnection`: without it the subscriber filer fails with `NoClassDefFoundError` (2026-11-18). The SQL Server driver is kept, as in the original pom, because core's `ConnectionManager` supports SQL Server subscriber DBs |
| Jar | `target/eds-queuereader-1.0-SNAPSHOT-jar-with-dependencies.jar` | **same file name** and Main-Class, plus an identical fat jar under the module's own name, `target/vhp-queuereader-1.0-SNAPSHOT.jar`. Built with `src/assembly/jar-with-dependencies.xml`, which leaves the library copies of the overridden classes out and merges `META-INF/services` |

Unchanged: `app_id` = `queuereader`, app sub-id = the config_id argument, the queue reader config XML, RabbitMQ
handling (exclusive consumers, ack/reject, fail-over de-duplication), kill / restart files and exit codes
(0, 1024, 1025, 1026, plus the `<config_id>.exit` file), Slack alerts, application heartbeat, Graphite metrics,
logback from the config DB, every routine and its command-line arguments.

### Overridden library classes

All are copies with the **same fully-qualified name**, started from the library source of the version in use.
The jar is built without the library copies, and `QueueReaderServices` refuses to start (throws) if any loaded
class is not the override, because the fallback would silently use the old DSM tables, Keycloak, or the wrong payload paths. The public,
protected and package-private API of each is identical to the library class (`javap -package` diff, 2026-11-17).

| Class | Library | Changed |
|---|---|---|
| `org.endeavourhealth.core.database.dal.usermanager.caching.OrganisationCache` | common `core` 1.787 | `doesOrganisationHaveDPA` asks DataSteward (cached there); `flushCache`/`clearOrganisationCache` clear the DataSteward cache. Copied from vhp-messaging-api |
| `org.endeavourhealth.core.database.dal.usermanager.caching.ProjectCache` | common `core` 1.787 | `getValidDistributionProjectsForPublisher` asks DataSteward (cached there, `cache-seconds`) and returns the projects as `ProjectEntity` (uuid, name, config name, type, status, dates, authorised by/date); null for an ODS code DataSteward doesn't know, as before. `flushCache` also clears the DataSteward cache. The other methods are unchanged and still read the DSM tables; the queue reader pipelines don't call them |
| `org.endeavourhealth.transform.common.ExchangeHelper` | common `transforms` 1.2605-SNAPSHOT | `parseExchangeBody` / `parseExchangeBodyOldWay` leave absolute payload paths as they are instead of joining them onto `shared_storage_path`, and check a location outside that root before the transform starts (see "Payload files outside the shared root"). Public and protected API identical (`javap` diff, 2026-11-25); package-private test hooks added, nothing removed |
| `org.endeavourhealth.im.client.IMClient` (not an override: the whole `client` and `models` artifacts are excluded and replaced by vhp-information-model's `vhp-im-client` / `vhp-im-models`) | im `client` 1.25-SNAPSHOT | public API identical plus `setTokenProvider` / `setImUrl` / `setTimeout` (`javap` diff, 2026-11-26). Checked at start-up through its private `VHP_PORT` marker |
| `org.endeavourhealth.common.security.keycloak.client.KeycloakClient` | common `security` 1.81 | `getToken()` returns the Casdoor service token wrapped in Keycloak's `AccessTokenResponse` (only `token` and `tokenType` set). The URL/realm/user/password/client id passed in are ignored. `logoutSession()` does nothing; `getUserAccount()` throws |

### New external subscribers: vhp-subscriber (2026-12-14)

`org.endeavourhealth.core.database.rdbms.datagenerator.RdbmsSubscriberZipFileUUIDsDal` (common `core` 1.787-SNAPSHOT) is overridden too. The
pipeline stages every external subscriber's data through it.

- A subscriber whose `db_subscriber` row has `"delivery": "vhp-subscriber"` goes to the vhp-subscriber service (`subscriber/`
  package here; vhp-subscriber's README). Compass v2 only, with a `remote_subscriber_id` no other row uses.
- **Every other subscriber runs the library code unchanged**, into `data_generator`. Compared on 5,039 batches: identical.
- If it can't tell which applies, the exchange fails. It never falls back to the other path.
- Config row `vhp-subscriber`: `{"url": "https://<host>/vhp-subscriber/machine-api", "timeout-seconds": 60, "retry-minutes": 20}`. Only `url` is required,
  and the row only once such a subscriber exists. The service is called with the Casdoor service user (`vhp_service`).
- During an outage the call waits and retries for `retry-minutes`, because repeated failures halt the reader. Keep it below
  RabbitMQ's `consumer_timeout`.

**`QueueHelper` is overridden too (2026-12-15)**, a copy of vhp-dds-ui's: the library looked for the exchanges `EdsInbound`, `EdsProtocol`... so
`SubscriberFullLoad` and the other commands that queue exchanges failed where they are called `Vhp*` ("Failed to find PostMessageToExchange config
details for exchange PROTOCOL"). Tested on the copy of the demo box. `QueueHelperOverrideTest` is vhp-dds-ui's.

## Configuration (config DB, `app_id = queuereader`)

The config DB connection comes from `CONFIG_JDBC_URL`, `CONFIG_JDBC_USERNAME` and `CONFIG_JDBC_PASSWORD`, as before.
The config DB is MySQL, so **`CONFIG_JDBC_CLASS=com.mysql.cj.jdbc.Driver` must be set**. ConfigManager otherwise
defaults to `org.postgresql.Driver`. That class is in the jar again (see above), so a missing setting may not fail, but set it anyway.

| config_id | Used by | Notes |
|---|---|---|
| `<config_id>` (e.g. `EdsInbound-A`) | `Main` | the queue reader XML (`<QueueReaderConfiguration>`), unchanged |
| `datasteward` | **New**: where DataSteward is (DPA checks, subscriber lookup), and the Casdoor service user for every outbound call | same row and fields as vhp-messaging-api / vhp-sftpreader, see below |
| `auth` | **New**: Casdoor endpoint and client for the service token, unless given in `datasteward` | same format as the other VHP apps: `casdoor-endpoint`, `client-id`, `client-secret` (`org-name`, `app-name` are not needed here) |
| `api` | `IMClient` (transforms) | unchanged: the IM base URL, now `https://<host>/vhp-information-model` (the original was deployed as `/information-model`) |
| `api-internal` (app_id `information-model`) | nothing any more | `IMClient` used to read its Keycloak user here. The port takes this app's Casdoor token instead, so the row can be left as it is or removed once no other app runs the library `IMClient` |
| `uprn` | transforms `UPRN` | unchanged, but **`auth_server_url`, `realm`, `username`, `password`, `client_id` are no longer used** to authenticate. `UPRN` still reads them, so the fields must still be present (any value; blank the password) |
| `emis_config` → `missing_code_fix` | transforms `EmisCsvHelper` | unchanged, but the **`keycloak-*` fields are no longer used**. As above, they must still be present. `dds-ui-url` is still used |
| rabbit, core DB rows, `logback`, Slack, common queue reader config (kill file location, attempts per exchange) | as before | unchanged |
| `db_data_sharing_manager` | nothing in the queue/protocol/transform pipelines any more | the protocol step's subscriber lookup no longer reads it. Only some one-off routines still do |

The `datasteward` row:

```json
{
  "url": "https://<host>/vhp-datasteward/machine-api",
  "username": "svc-queuereader",
  "password": "...",
  "cache-seconds": 300,
  "timeout-seconds": 30,
  "casdoor-endpoint": "...", "client-id": "...", "client-secret": "..."
}
```

- Only `url` is required for DPA checks and subscriber lookups. Casdoor endpoint and client fields default to the `auth` row.
- With `username`/`password` the token comes from the **password grant** as that Casdoor user. Use a service
  user: Casdoor `client_credentials` tokens have no roles, so the VHP valves refuse them
  (`docs/casdoor-app-tokens-and-roles.md`).
- If this row or the `auth` row is missing or wrong, the Queue Reader still starts (a queue whose pipeline does no
  DPA check and calls no secured service keeps working) and logs an error naming the rows. Each DPA check or secured
  call then fails, the exchange is rejected and retried, and after the permitted attempts the reader halts with the
  usual Slack alert and exit code 1024. That is where DSM DB or Keycloak failures showed up before.

## Roles (Casdoor)

| Called service | Role on the service user |
|---|---|
| DataSteward `hasDPA`, `distributionProjects` | `vhp_service` |
| Information Model `/client/*` (`IMClient`) | `vhp_im_client` |
| UPRN API, DDS-UI `machine-api/exchangeAudit/postToExchange` | whatever those services require once they accept Casdoor tokens (see known gaps) |

## Build and run

```bash
mvn clean package          # JDK 21
```

It needs vhp-information-model's `org.endeavourhealth.im:vhp-im-client` / `vhp-im-models` 1.0-SNAPSHOT. In the `D:\VHP` reactor they are
built first; on their own, install them once with `mvn install -pl models,client -am -DskipTests` in
`vhp-information-model`. In CI they come from Voror-Health/InformationModel's GitHub Packages (its workflow publishes
them on every push), so that repository's workflow must have run once, and this repository needs read access to its
packages as for vhp-libraries (`ci/README.md`).

This produces two identical runnable fat jars (same descriptor, same contents), so either can be deployed:

- `target/vhp-queuereader-1.0-SNAPSHOT.jar`: the module's own artifact name. It replaces the thin jar the jar plugin
  writes earlier in the package phase, so `mvn install` also puts the fat jar in `.m2`.
- `target/eds-queuereader-1.0-SNAPSHOT-jar-with-dependencies.jar`: the original's file name, for existing run scripts.

```bash
java -jar vhp-queuereader-1.0-SNAPSHOT.jar <config_id>
java -jar vhp-queuereader-1.0-SNAPSHOT.jar <routine> <args...>   # the one-off routines in Main
```

Run it with Java 21 and the `CONFIG_JDBC_*` variables above.

### Payload files outside the shared root

vhp-sftpreader configurations can have their own `shared_storage_path` (SFTP Reader DB, `configuration` table;
vhp-sftpreader README "Per-configuration storage"). Their exchanges carry absolute file paths, and this queue
reader reads them from there, so it needs read access to that location as well as its own root:

- **S3** (`s3://bucket/...`): `s3:GetObject` and `s3:ListBucket` on the bucket for the AWS identity the queue reader
  runs as (the default AWS credentials chain). The library's S3 client is fixed to region **eu-west-2**, so the
  bucket must be in that region.
- **File system** (`/mnt/...`, `C:\...`): the share mounted at the **same path** on the queue reader host, readable by
  its OS user.

Before the transform runs, `ExchangeHelper` reads one file per directory outside its root (an S3 HEAD, or a
file-system check). If that fails, the exchange fails with a `PayloadStorageAccessException` (in the exchange's
transform errors) such as:
`Exchange payload file s3://other-bucket/... is stored outside this queue reader's shared_storage_path (s3://main/...), and access was refused or failed (AmazonS3Exception: Access Denied ...). ... To fix: give the queue reader's AWS identity ... s3:GetObject and s3:ListBucket on bucket 'other-bucket' ...; ... Once fixed, re-queue the exchange.`
Relative paths, and absolute paths under the queue reader's own root, are not checked: they behave as before.

## Tests (95, `mvn package`)

- `OrganisationCacheOverrideTest`, `ProjectCacheOverrideTest`, `KeycloakClientOverrideTest`, `QueueReaderServicesTest`:
  the overrides are the loaded classes; unchanged library code (`PublisherHelper.hasDpa`, `UPRN.getUPRNToken`) reaches
  DataSteward / the Casdoor token; distribution projects come back from DataSteward as `ProjectEntity`s with their
  config names; a library copy stops start-up; a missing config DB doesn't.
- `SubscriberStagingOverrideTest`, `DeliveryRoutingTest`, `SubscriberServiceClientTest`: the override is the loaded class and its public
  methods match the library's; each subscriber goes down its own path; outages are waited out and refusals aren't.
- `ExchangeHelperOverrideTest`: the override is the loaded class; relative paths resolve exactly as the library
  did; absolute S3 / file-system paths are kept as they are and checked once per directory; paths under the
  queue reader's own root and `parseExchangeBody(body, false)` are not checked; unreadable or refused locations
  give the descriptive error (with the cause); old-style newline bodies too. Real files on disk for the file-system case;
  S3 through a stand-in probe (no real S3).
- `IMClientWiringTest` (3): `IMClient` is vhp-information-model's port (its `VHP_PORT` marker, which
  `checkOverrides` requires), its calls to a stub IM carry this app's Casdoor token (a 401 drops it and the retry gets
  a new one), and without Casdoor every IM call fails naming the config rows and sends nothing.
- `QueueReaderConfigurationTest`: the queue reader XML deserialises with JAXB + XSD on Java 21, as `Main` does.
- `PostToRestJerseyClientTest`: the unchanged `PostToRest` component posts through Jersey 2.48 to a local server.
- `JaxbOnJava21Test`: library items read with JAXB (as `OpenEnvelope` does); jaxb-impl 2.3.0 is not on the classpath.
- `ServiceAuthConfigTest`, `DataStewardClientTest`, `DataStewardConfigTest`: copied from vhp-sftpreader.
  `DataStewardClientTest` also covers the distribution-project call (parsing, caching, 404 = unknown ODS code,
  errors not cached, 401 retry).

Surefire points `CONFIG_JDBC_URL` at an unreachable address, so no test touches a real config DB.

## Not verified

- Absolute payload paths were not tried against a real S3 bucket (allowed or denied) or a real mounted share; only the
  file-system check ran for real (local temp files).
- `IMClient` was not called against a deployed IM through real Casdoor (vhp-information-model tests the port against
  its webapp on embedded Tomcat with a test valve; here against a stub). The transforms' IM lookups were not run.
- No real RabbitMQ, config DB, Endeavour databases, DataSteward or Casdoor were used. The pipeline was exercised
  only as far as config parsing, `PostToRest`, the DPA call and the token call. The transforms themselves (EMIS,
  TPP, Barts... against real data) were not run on Java 21.
- The built jar was checked separately on Java 21: overrides active, config XML parsed, `PostToRest` through Jersey,
  RabbitMQ / Hibernate / javassist classes load. Run with an unreachable config DB, it logs the Casdoor/DataSteward
  error and then stops when it can't read its queue config, as the original does.
- mysql-connector-java is the BOM's 8.0.19, as in the other apps. It supports MySQL 8.4's default
  `caching_sha2_password`, but that has not been tried against a real 8.4 server here.

## Known gaps

- **UPRN API and DDS-UI** now receive a Casdoor token. That only works once those services accept Casdoor tokens
  (neither is ported yet) and the service user has the roles they check.
- **`TestUserCache` (SD518)** uses the Keycloak admin client and core's `UserCache`. Keycloak is gone, so it fails.
  It's a diagnostic routine and was left unchanged.
- Only the DPA check and the protocol step's distribution-project lookup moved to DataSteward. Other DSM reads
  (`ProjectCache`'s other methods, `SubscriberHelper.findPublisherServiceIdsForSubscriber`, data sharing agreements...)
  still read the DSM tables directly; nothing in the queue reader pipelines calls them, but some routines do.
- The subscriber lookup needs DataSteward from 2026-11-17 with
  `vhp-datasteward/deploy/migrations/2026-11-17_project_distribution.sql` applied (adds `project.config_name`,
  `authorised_by`, `authorised_date` and the legacy `project_type` rows, including 4 = Distribution) and
  `2026-11-17_project_authorised_by_username.sql` applied. Set the fields in DataSteward's Projects screen (an admin
  edits the project: type Distribution, status Active, start date, config name, "authorised?", and the publishers
  on the Publishers tab); SQL is no longer needed.
- The ODS code is matched exactly, as the DSM lookup did. A service whose ODS code is a parent_child code
  (`YDDH3_09A`) needs its own organisation row in DataSteward, although `hasDPA` would accept the parent's.
- Core's `UserCache` lookups are still keyed by Keycloak UUIDs (see AGENTS.md §6), if any pipeline path uses them.
