# Releases and TrueNAS deployment

## Releases and image tags

The `Publish Docker image` workflow builds the application image and pushes it
to GHCR. It first runs the full test workflow (unit and integration tests); if
any test fails, no image is published.

Each published image gets these tags:

| Tag | When |
| --- | --- |
| full commit SHA | every build |
| `latest` | builds from `main` only |
| `vX.Y.Z` | builds from a pushed `vX.Y.Z` git tag |
| `stable` | moves to a `vX.Y.Z` release when it is the highest one (since v1.2.3); never for a pre-release such as `v1.3.0-rc.1` or an older-line fix |

A release tag never moves `latest`, and `main` never moves `stable`.
`deploy/truenas-compose.yml` follows `stable`, so the app only ever runs a
release whose tests passed, never unreleased code from `main`.

To cut a release:

1. On a branch, rename the top `CHANGELOG.md` heading from `Unreleased` to
   the version and date, for example `## v1.0.1 — 2026-12-20`, and update the
   "currently vX.Y.Z" line in this file and the version line in the README.
2. Merge the branch into `main`. The `Release` workflow
   (`.github/workflows/release.yml`) sees the new version, runs the tests,
   tags the merge commit, creates the GitHub Release with that changelog
   section as its notes, and starts `Publish Docker image` for the tag.
   Nothing needs to be tagged or clicked by hand. A merge whose top heading is
   still `Unreleased`, or whose version is already tagged, releases nothing.
3. Wait for the `Publish Docker image` run for that tag to finish
   successfully, then confirm the image exists:

   ```bash
   docker pull ghcr.io/infish/steam-data-pipeline:v1.0.1
   ```

4. In TrueNAS, open **Apps**: once TrueNAS notices the newer `stable`
   image (it checks periodically), the app shows an update; click
   **Update** to pull it and recreate the containers. No YAML edit is
   needed unless the release notes add a setting you want to change.

If the `Release` run fails before it creates the tag, fix the cause and run
it again from the Actions tab (**Run workflow** on `main`). Pushing a
`vX.Y.Z` tag by hand still works as before and builds the image the same way.

To roll back, or to hold the app on one version, replace `stable` with a
`vX.Y.Z` tag in the app's YAML. Rolling back is safe only if the newer
release added no database migrations, because Flyway migrations are not
reversed.

## TrueNAS SCALE deployment

The project can be deployed on TrueNAS SCALE as a single Custom App using the
**Install via YAML** interface.

### Architecture

The TrueNAS deployment runs:

- MySQL 8 with persistent storage
- a one-shot database bootstrap service
- Flyway migrations
- a persistent Python scheduler
- the Streamlit dashboard
- an optional manual one-shot pipeline service

The application image follows the `stable` tag, which moves to each
published release (currently v1.5.1):

```text
ghcr.io/infish/steam-data-pipeline:stable
```

A new release then appears as an update in TrueNAS **Apps** (see
[Releases and image tags](#releases-and-image-tags)). `stable` only moves
when a release's tests pass, so updating never picks up unreleased changes
from `main`. To hold a version, use its `vX.Y.Z` tag instead.

Before installing `deploy/truenas-compose.yml`:

1. Replace all four `CHANGE_ME_*` password placeholders with distinct strong
   values, for example from `openssl rand -hex 24`. Passwords may contain only
   letters, digits, `_` and `-`.
2. Confirm `/mnt/Apps/steam-data-pipeline/mysql` is the intended persistent
   dataset path.
3. Keep the tracked app list small and leave startup collection disabled.

Paste the resulting YAML into the Custom App editor and deploy it. Flyway
applies additive migrations before the scheduler and dashboard start. Updating
the app recreates containers but preserves the MySQL host-path data.

TrueNAS shows every YAML app with a blank icon, and the YAML cannot set one.
`scripts/truenas_set_app_icon.py` writes the Steam logo's URL (linked from
Valve's Store, not copied) into the app's TrueNAS metadata; run it once on
TrueNAS with `sudo python3 truenas_set_app_icon.py`. The icon survives edits
and updates of the app.

### Upgrading an existing TrueNAS deployment

Deployments created before the writer account existed connect the scheduler as
the schema owner. To upgrade:

1. **Before** updating the app, copy the current YAML from the TrueNAS editor
   as a rollback copy, then prepare the new YAML outside the repository (it
   will hold passwords): start from the current `deploy/truenas-compose.yml`,
   fill in your existing root, schema owner and dashboard passwords, and
   replace `CHANGE_ME_WRITER` with a new value such as
   `openssl rand -hex 24`. The writer user and password appear in
   `db-bootstrap`, `scheduler` and `pipeline` and must match in all three.
   Keep your existing user and database names: if the old YAML's schema owner
   is not `pipeline` (older deployments used `steam_pipeline`), use the old
   name for `MYSQL_USER` under `mysql`, `PIPELINE_DB_USER` under
   `db-bootstrap` and `FLYWAY_USER` under `migrate`. MySQL reads the root and
   schema owner passwords only when it creates a new database, so they must
   stay exactly as they are; a mismatch shows as `Access denied` in the
   `migrate` log, before any migration runs.
2. Check that the dashboard password contains only letters, digits, `_` and
   `-`. If not, replace it in both `db-bootstrap` and `dashboard`; bootstrap
   applies the new value.
3. Make sure the image tag in the YAML has been published (see
   [Releases and image tags](#releases-and-image-tags)).
4. Save the YAML. TrueNAS recreates the containers. If the app fails to
   start, `sudo docker logs ix-steam-data-pipeline-db-bootstrap-1` and
   `sudo docker logs ix-steam-data-pipeline-migrate-1` in the TrueNAS shell
   name the problem.

The **Web UI** button on the app's Application Info card opens the dashboard
(the `x-portals` block at the end of the YAML). TrueNAS reads that block only
when the app is first installed; on an app installed earlier, open
`http://<nas-address>:8501` directly.

On start, `db-bootstrap`:

- refuses to run, with a message naming the variable, if a user name or
  password is missing or contains other characters, or if the writer user is
  the same as the schema owner or dashboard user;
- creates the writer account if it does not exist;
- sets the dashboard and writer passwords to the values in the YAML;
- grants the dashboard `SELECT, SHOW VIEW` and the writer
  `SELECT, INSERT, UPDATE, DELETE` on the database.

It does not change the root or schema owner accounts and does not touch data.
The `mysql` container restarts once because its environment no longer carries
dashboard credentials.

If bootstrap fails, the scheduler does not start and no collection happens; the
dashboard and stored data are unaffected. Fix the YAML and save again. To roll
back, restore the previous YAML; the unused writer account is harmless.

A local Docker Compose deployment upgrades the same way: add `WRITER_DB_USER`
and `WRITER_DB_PASSWORD` to `.env` (see `.env.example`), then run
`docker compose up -d`.
