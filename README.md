# BloodTrail

An in-memory graph engine underneath [BloodHound CE](https://github.com/SpecterOps/BloodHound),
packaged as a [DAWGS](https://github.com/SpecterOps/DAWGS) driver, so that attack-path
analysis and every other graph query stay fast on large Active Directory environments
and ordinary hardware.

Shortest paths, the structural queries BloodHound's own code issues, and a broad surface
of Cypher -- including the pre-built queries the UI ships (on a large graph, all but a few
shortest-path searches), and OpenGraph data -- are served from an in-memory replica that
is kept in sync with PostgreSQL write by write.
Anything the engine cannot answer exactly as PostgreSQL would is delegated to PostgreSQL,
so apart from a few narrow documented cases
([below](#what-is-accelerated-and-what-is-not);
[WHITEPAPER.md §19](WHITEPAPER.md#19-limitations) lists them) the only difference you
should see is latency. On a 1M-node forest under BloodHound v9.11.2, the shipped queries plus
a set of adversarial ones run in 6.2s instead of 170s ([BENCHMARK.md](BENCHMARK.md)).

How it works, from the background up, is in [WHITEPAPER.md](WHITEPAPER.md).

## Quick start

On the host that runs your BloodHound CE docker compose deployment (BloodHound
**v9.6.0 or newer** -- see [Upstream versions](#upstream-versions)), from the directory
that holds its compose file:

```sh
curl -fsSL https://github.com/MihhailSokolov/BloodTrail/releases/latest/download/install.sh | sh -s -- install
```

The installer shows what it found and asks before changing anything. It backs up the
application database, the compose file and `.env`, migrates the graph from Neo4j to
PostgreSQL if needed, switches the `bloodhound` service to the BloodTrail image, and
verifies the result. If your deployment still runs Neo4j, **pause ingestion first** (see
[Operating notes](#operating-notes)). Then set a memory target
([how](#set-a-memory-target)).

To undo everything, run the same one-liner with `rollback` from the same directory:

```sh
curl -fsSL https://github.com/MihhailSokolov/BloodTrail/releases/latest/download/install.sh | sh -s -- rollback
```

## Contents

- [Quick start](#quick-start)
- [Why](#why)
- [How it works](#how-it-works)
- [Installing](#installing) -- [upgrading](#upgrading-bloodtrail),
  [operating notes](#operating-notes), [memory target](#set-a-memory-target),
  [fast restarts](#fast-restarts-the-snapshot-directory)
- [Configuration](#configuration)
- [Log markers](#log-markers)
- [What is accelerated, and what is not](#what-is-accelerated-and-what-is-not) --
  [OpenGraph](#opengraph)
- [Upstream versions](#upstream-versions)
- [Developing and testing](#developing-and-testing) -- [repository layout](#repository-layout)
- [Licence](#licence)

## Why

BloodHound leaves multi-hop questions to its graph database. PostgreSQL expands a
frontier hop by hop in a PL/pgSQL breadth-first harness. Neo4j runs a separate search for
every pair of start and target: up to 140 million of them for "Shortest paths to Tier
Zero" on a 1M-node graph. On large forests the shipped "shortest paths" queries time out,
and the official sizing guidance above 50,000 users is 96 GB of RAM.

The part of the graph that path questions need -- node ids, node kinds and edge kinds --
fits in well under a gigabyte for 5 million nodes and 50 million edges as
compressed-sparse-row arrays, and a single CPU core sweeps every edge in under a second
([bench/csrbench](bench/csrbench)). On a 1M-node hybrid AD/Entra forest, the worst shipped
prebuilt that stock BloodHound v9.11.2 answers on PostgreSQL goes from 53 seconds to 38ms,
and two that it gives up on are answered in under half a second. 156 of 183 benchmark
queries are faster and 26 slower, the worst by 1.8x (131ms against 71ms). The cost is
memory and slower ingest.

BloodHound's Compose file uses Neo4j by default. Measured two days later, on the same
graph, all three side by side:

| BloodHound v9.11.2 on | Neo4j | PostgreSQL | BloodTrail |
|---|---:|---:|---:|
| The 179 benchmark queries all three answer | 87.3 s | 49.6 s | **5.4 s** |
| Shortest paths to Tier Zero / High Value targets | over 10 min | 50.5 s | **37 ms** |
| Shortest paths to Domain Admins | over 10 min | 6.4 s | **78 ms** |

The two path searches are not in the total, because Neo4j did not finish them. BloodHound
ships a second version of the Tier Zero one, and that took Neo4j 145 seconds. Neo4j is fast
when both ends of a path are named, and close to PostgreSQL on most other queries.
[BENCHMARK.md](BENCHMARK.md) has every query, the method, and what the numbers do not
show.

## How it works

- **A driver, not a fork.** BloodTrail is a DAWGS driver named `bloodtrail`, selected by
  BloodHound's `database_switch` table (or `bhe_graph_driver` when that table has no row);
  the installer sets both. BloodHound's ingest, analysis, API and UI are unchanged. The
  image is BloodHound's own Dockerfile plus a small patch
  ([`patches/bloodhound-driver.patch`](patches/bloodhound-driver.patch)).
- **An in-memory replica.** The driver keeps the graph in compact arrays (dense node ids,
  forward and reverse adjacency, one node set per node kind) plus every node's property
  bag and a few indexes PostgreSQL does not have. Edge properties stay in PostgreSQL and
  are fetched for the edges a result actually returns.
- **Serve or delegate.** Reads made through BloodHound's read transactions are offered to
  one of three serving paths -- a shortest-path engine, a recognizer for BloodHound's
  structural builder queries, and a Cypher interpreter. If the engine cannot guarantee
  PostgreSQL's exact answer, the read goes to PostgreSQL unchanged.
- **Write-through.** Writes go to PostgreSQL first. Before the call returns, the driver
  re-reads the rows the write touched and layers them onto the replica as an immutable
  delta, so the very next query already sees the write. The few writes that cannot be
  followed that way switch the engine to a fallback mode -- every query goes to
  PostgreSQL -- while the replica reloads in the background.
- **Fast restarts.** With `BLOODTRAIL_SNAPSHOT_DIR` set, the replica is saved to disk and
  reused at the next boot, but only when a write counter in PostgreSQL, and the lineage
  it counts in, prove the file is complete; otherwise the boot rebuilds from PostgreSQL.

[WHITEPAPER.md](WHITEPAPER.md) covers each of these in depth, with references to the code.

## Installing

BloodTrail ships as a patched BloodHound image plus an installer CLI. On the host that
runs the compose deployment, from the directory that holds its compose file:

```sh
curl -fsSL https://github.com/MihhailSokolov/BloodTrail/releases/latest/download/install.sh | sh -s -- install
```

The bootstrap script downloads the latest released CLI for your platform, verifies its
checksum (`sha256sum` where available, `shasum -a 256` on stock macOS), runs it with the
arguments you pass after `--`, and deletes it again. So every command -- `install`,
`status`, `verify`, `rollback` -- is run the same way, with its name in place of
`install`. The CLI looks for `docker-compose.yml` in the current directory; pass
`--compose-file` (and, if the project lives elsewhere, `--project-dir`) otherwise.

The script refuses to run a download unless `checksums.txt` holds exactly one well-formed
SHA-256 entry for the archive, and that entry matches. It runs the CLI from a temporary
directory under `TMPDIR` (default `/tmp`); on a host whose `/tmp` is mounted `noexec`, set
`TMPDIR` to a directory that allows running programs. Each download is time-limited:
15 seconds to connect, 10 minutes in all for the archive and 1 minute for `checksums.txt`.
A stalled connection then ends with a message saying what to try, not a hang.

- **Confirmation.** `install` and `rollback` show what they will change and ask first,
  reading the answer from the terminal; add `--yes` to run them unattended.
- **Pinning a release.** To run the exact release you audited instead of `latest`, set
  `BLOODTRAIL_VERSION`:

  ```sh
  curl -fsSL https://github.com/MihhailSokolov/BloodTrail/releases/latest/download/install.sh | BLOODTRAIL_VERSION=v0.1.2 sh -s -- install
  ```

  This pins the CLI the script downloads; the bootstrap script itself still comes from
  the latest release unless you fetch `releases/download/<tag>/install.sh`. Use v0.1.2 or
  newer: v0.1.1 can install but predates the installer behaviour described here, and a
  v0.1.0 binary cannot complete an install at all (its image package is no longer
  published).
- **The image.** The installer derives the BloodTrail image from the BloodHound version
  tag your compose configuration names (`<upstream>-bt<version>`). A deployment whose
  image is tagged `latest` -- the upstream example compose file's default -- or with part
  of a version (`9`, `9.11`), which moves from release to release as well, must set
  `BLOODHOUND_TAG` in `.env` first. Give the full version as Docker Hub tags it, **without
  the `v`**, and take the release that is running now, which BloodHound shows in its
  navigation menu: `BLOODHOUND_TAG=9.11.2`, for example. (`--image` names a BloodTrail
  image instead, but a rollback still returns to the image your compose files name.) An
  older release than the running one would start on a database it does not know, so
  install stops when the database's own record shows that. A released CLI never substitutes
  the moving `<upstream>` alias for its own image: if `<upstream>-bt<version>` is not
  published it stops before changing anything and names the alias, which `--image` then
  selects explicitly, or says that the release has no BloodTrail image when there is no
  alias either. It also stops when the BloodHound image your compose files name is neither
  on the host nor in a registry it can reach, since a rollback has to start that one. The
  BloodTrail image is pulled before the backup, so that a full disk or a registry's rate
  limit does not show only once a migration has run. When the container runs another image
  than the compose files name, install shows both.
- **Building from source.** `go build ./cmd/bloodtrail` also works, with one behavioral
  difference: a source-built binary reports version `dev`, so it targets the moving
  `<upstream>` alias rather than a version-pinned image.
- **What it needs.** BloodHound must have started at least once on the deployment, and
  its databases must be the project's own `app-db` and, for a deployment on Neo4j,
  `graph-db` services: those are what the installer backs up, migrates and switches. If
  BloodHound's connection settings certainly name another host or database, or the
  database has none of BloodHound's tables, install stops before changing anything.
- **What install does.** It inventories the deployment, backs up the application
  database, the compose file and `.env` into `.bloodtrail/backups/`, migrates the graph
  from Neo4j to PostgreSQL if needed (using BloodHound's own migrator), switches the
  `bloodhound` service to the BloodTrail image through a compose override file
  (`docker-compose.bloodtrail.yml`), and verifies the result.
- **Which graph driver it finds.** The installer goes by what BloodHound itself reads: the
  `database_switch` row, else `bhe_graph_driver` in the `bloodhound` service's environment
  (in any case), else `graph_driver` in the `bloodhound.config.json` you put at
  `/bloodhound.config.json` (mounted from the host, or through compose `configs` or
  `secrets`), else `neo4j`. If that file cannot be read, two spellings of the variable
  disagree, or the service has a `command` or `entrypoint` of its own, which can name
  another file, it stops and asks for one `bhe_graph_driver`. It also stops,
  with or without `--replace-postgres-graph`, when Neo4j holds no nodes at all while
  PostgreSQL holds a graph: BloodHound has then never run on that Neo4j. Set
  `bhe_graph_driver=pg` if the deployment runs on PostgreSQL.
- **Verification** (after `install`, or on its own with `verify`) checks that the driver
  setting BloodHound reads (the `database_switch` row, else `bhe_graph_driver`) names
  `bloodtrail`, that the container's *current* run logged `BloodTrail driver active`, and
  that the API answers. It reads the setting from the `app-db` service, so that service
  must be reachable. If `bhe_log_level` is `WARN` or `ERROR` (and `BLOODTRAIL_LOG_LEVEL`
  does not show Info lines), that line is never logged; the check then goes by the driver
  setting and the image the container runs, and says so. When the current run's log says
  the engine is off (the driver line reports `engine` false, or an `engine disabled`
  error), it warns, quoting the line, without failing: every query then goes to
  PostgreSQL.
- **Where the API is looked for.** `install`, `verify` and `rollback` take the address from
  the port your compose files publish for the `bloodhound` service's port 8080
  (`BLOODHOUND_HOST` and `BLOODHOUND_PORT` in upstream's example), or
  `http://127.0.0.1:8080` when they publish none. Pass `--api-url` when BloodHound answers
  somewhere else, behind a reverse proxy say, and whenever it serves TLS itself
  (`--api-url https://127.0.0.1:8080`). Checking that the API answers accepts a
  certificate this host does not trust; the smoke test, which sends the admin password,
  does not. The shell's proxy settings (`HTTP_PROXY` and the like) apply only to an address
  you give with `--api-url`.
- **The smoke test.** Passing `--admin-password` (or setting `BLOODTRAIL_ADMIN_PASSWORD`)
  adds an ingest-and-search smoke test to that verification. **It is for test and staging
  deployments only**: it permanently ingests a fictional `TESTLAB.LOCAL` domain into the
  graph and triggers a full analysis, which on a production-sized graph can run longer
  than `--verify-timeout` and leaves the fixture objects behind afterwards. On a
  deployment that already holds that domain (a repeat run), the search cannot show that
  this run's upload reached the graph, so the smoke test is reported as **INCONCLUSIVE**:
  a warning, not a pass, and not a failure (exit status 0). Delete the `TESTLAB.LOCAL`
  domain first to get a result.

### Upgrading BloodTrail

`install` refuses to run over an existing installation, and the override file pins the
installed release's image, so moving to a newer BloodTrail release -- or to a BloodHound
release the installed one publishes no image for, such as v9.10.x under v0.2.x -- is a
rollback followed by an install. Roll back with `--keep-postgres`, so that BloodHound
comes back on the PostgreSQL graph BloodTrail has kept, with everything ingested while
it ran:

1. Roll back, keeping the PostgreSQL graph:

   ```sh
   curl -fsSL https://github.com/MihhailSokolov/BloodTrail/releases/latest/download/install.sh | sh -s -- rollback --keep-postgres
   ```

   This restores the original image and compose files like a plain rollback, but writes
   the `database_switch` row as `pg`, so the original image starts on the PostgreSQL
   graph instead of the graph the deployment had before the install. `--keep-postgres`
   needs a CLI newer than v0.2.2, which the one-liner is: it runs the latest release.
2. To upgrade BloodHound as well, do it the usual way now: set `BLOODHOUND_TAG` in
   `.env` (or the image in your compose file) to the new release, without the `v`
   (`BLOODHOUND_TAG=9.11.2`, for example), run
   `docker compose pull` and `docker compose up -d`, and wait for BloodHound to answer.
   It stays on PostgreSQL. Ingestion can go on meanwhile; it lands in PostgreSQL.
3. Install the new release:

   ```sh
   curl -fsSL https://github.com/MihhailSokolov/BloodTrail/releases/latest/download/install.sh | sh -s -- install
   ```

   It finds the deployment on PostgreSQL and needs no migration.

- **After the upgrade, rollback returns to PostgreSQL.** The new install started from
  PostgreSQL, so its own plain rollback brings the original image back on the
  PostgreSQL graph, not on the Neo4j graph from before the first install, which stays
  as it was then.
- **`--keep-postgres` refuses, before changing anything,** when the PostgreSQL graph
  may not be one BloodTrail kept: an install that never switched the deployment to
  BloodTrail (one that stopped during or after its migration) may have left part of a
  migration there. An install that migrates records in PostgreSQL that its migration
  has started, and clears that record only together with its switch to BloodTrail, so
  the record survives a rollback and keeps refusing. Roll back without
  `--keep-postgres` then. If you know the record is stale because the PostgreSQL graph
  is complete -- you restored it from a dump of a complete graph, say -- clear it, with
  your own user and database if they differ:

  ```sh
  docker compose exec app-db psql -U bloodhound -d bloodhound -c 'delete from bloodtrail_migration'
  ```

  That is safe only for a graph you know to be whole: the record is all that stops
  `--keep-postgres`, and a reinstall's refusal, from treating a half-filled graph as
  the one BloodTrail kept.
- **If the rollback stops partway**, fix what it names and run the command it prints, with
  `--keep-postgres` again. A plain `rollback` at that point returns the deployment to the
  graph from before the install; it says so first.
- **If you already rolled back the plain way**, the deployment is back on its Neo4j
  graph from before the install, and the reinstall refuses the PostgreSQL graph. When
  BloodTrail's watermark table is in the database and no migration into it is recorded
  as unfinished, the refusal points to `rollback --keep-postgres`, which undoes the
  refused install (it has changed nothing but take a backup) and brings BloodHound back
  on the PostgreSQL graph; then install again. Anything ingested since the plain
  rollback went into Neo4j and stays there. `--replace-postgres-graph` would discard the
  PostgreSQL graph instead. That check proves less than it may seem: the watermark table
  only shows that a BloodTrail server ran against the database at some point, and the
  record of an unfinished migration is kept only by installers from this release on.
  It cannot rule out a graph that a failed migration by an older release left, or one
  changed since without BloodTrail; if you know of either, replace the graph instead.
- A deployment that was on PostgreSQL before its first install comes back on it with a
  plain rollback too, so either kind of rollback works for it.

### Operating notes

- **Pause ingestion for the install window** on a deployment migrating from Neo4j.
  BloodHound keeps ingesting into Neo4j while the migration runs, and its migrator
  does not carry mid-migration arrivals over; the installer counts Neo4j again after
  the migration and aborts (with the rollback hint) when PostgreSQL came up short, so
  active ingestion makes the install fail rather than silently lose data. The
  installer also aborts if the bloodhound container restarts mid-migration, or if the
  post-migration Neo4j recount cannot be read at all. It takes the first count before
  changing anything, which needs `cypher-shell` and `NEO4J_AUTH` (as
  `<user>/<password>`, with or without the `/true` that asks for a new password) in the
  `graph-db` service; without them it stops right there.
- **The migration runs through BloodHound's tool API**, which is not published on the
  host: the installer reaches it from a throwaway `curl` container on one of the
  `bloodhound` service's Compose networks (the default one when the service is on it),
  at the port of its `bhe_metrics_port` setting (2112 by default), and asks it for the
  migrator's state before it changes anything. A `bloodhound` service with a
  `network_mode` (`host`, `none`, `service:...`), or a `bhe_metrics_port` on loopback,
  cannot be reached that way, and the installer says so up front. While the migration
  runs, up to five failed status requests in a row are asked again. A migration is
  cancelled on the server when it is still running past `--migration-timeout`, when the
  installer can no longer tell how it is doing, and when you interrupt the installer.
- **Interrupting the installer.** Ctrl-C, `kill` and a dropped SSH session (SIGINT, SIGTERM,
  SIGHUP) all end it in order: it cancels a migration under way, removes a partial backup
  and says how to go on. A second Ctrl-C or `kill` ends it at once, and may leave the
  migration running. Under `nohup` it keeps running when the session drops; start it in
  `tmux` or with `nohup` and `--yes` when a migration may take hours.
- **Run one BloodHound API server per database.** BloodTrail only sees writes made
  through its own driver. A write made directly against PostgreSQL (`psql`, a second,
  unpatched server) is invisible to the replica. A second BloodTrail server is detected:
  each one then logs `snapshot file not written` (Warn) and saves no snapshot file until a
  rebuild loads the other's writes.
- **Connections.** BloodTrail uses BloodHound's own connection pool, plus two small pools
  of its own: two connections for its write path, opened on the first write, and four for
  the reads that complete a served answer (edge properties, pathfinding's nodes and
  edges), opened on the first such read. One more connection holds the snapshot those
  reads use while writes run, idle in a read-only transaction for at most five minutes at
  a time. Allow for up to seven connections beyond BloodHound's pool when sizing
  PostgreSQL's `max_connections`, and give that connection no
  `idle_in_transaction_session_timeout` shorter than five minutes. A shorter one is safe,
  but each time it ends that connection, answers holding edges or paths go to PostgreSQL
  for the rest of the upload task under way, and, when the write at the end of that task
  is the first to find the connection dead, for the next task too, until that task's
  first `Apply` connects afresh and exports a new snapshot
  ([WHITEPAPER.md §8.4](WHITEPAPER.md#84-completing-the-answer)).
- **Put your own settings in your own compose files.** Set `BLOODTRAIL_*` variables and
  `GOMEMLIMIT` on the `bloodhound` service in your compose file or its override file,
  not in `docker-compose.bloodtrail.yml`: install rewrites that file and rollback
  deletes it. Do not copy `bhe_graph_driver=bloodtrail` into your own files -- after a
  rollback the stock image would fail to start with it.
- The installer adds its override file to `COMPOSE_FILE` in `.env`, so a plain
  `docker compose up -d` keeps it: by its absolute path when every file in the entry is
  named by an absolute path, and as `docker-compose.bloodtrail.yml` otherwise (docker
  compose resolves a relative name against the directory you run it from). Automation
  that names files explicitly (`docker compose -f docker-compose.yml up -d`) makes docker
  compose ignore `COMPOSE_FILE`, which boots the upstream image against a `bloodtrail`
  driver setting and fails; add `-f docker-compose.bloodtrail.yml` to those commands, or
  drop the explicit `-f` and let `.env` decide.
- Writing that entry replaces docker compose's own file discovery, so the installer writes
  out everything discovery would have found: the compose file it was given and, when one
  sits beside it, the override file compose loads on its own (the first of
  `compose.override.yml`, `compose.override.yaml`, `docker-compose.override.yml` and
  `docker-compose.override.yaml` that exists, whatever the compose file is called). The
  entry it writes names its files relatively, and docker compose resolves a relative name
  against the directory it is run from, even under `--project-directory`. A project you
  used to run with `docker compose --project-directory <dir>` from another directory
  therefore has to be run from its own directory afterwards: from anywhere else docker
  compose looks for those names there, so it stops with an error if they are missing and
  loads files of the same names if it finds some. To keep running it that way, write
  the entry's names as absolute paths yourself; rollback recognises its override under
  either spelling. **Do not run plain `docker compose` from a subdirectory of the
  project**, whichever way the names are written: docker compose then finds the compose
  file in the directory above but does not read the `COMPOSE_FILE` entry beside it, and
  starts the stock image without a word, which stops on the `bloodtrail` driver setting.
  `docker compose up -d` in the project directory puts that right. Rollback removes the
  whole entry again when the install created it -- unless the entry has been changed since
  (a file added to it, say), in which case it takes out only its own override. With no
  entry, and a compose file under one of discovery's names in the directory, the compose
  file given has to be the one discovery picks (`compose.yaml` wins over
  `docker-compose.yml` in the same directory); otherwise the installer stops and asks for
  `--compose-file` or an entry.
- **The installer stops before changing anything when it cannot be sure which files
  docker compose loads for you**: a `COMPOSE_FILE` entry that is empty, set twice, quoted
  in a way it cannot follow (a quote left open on its line, text after the closing quote,
  quotes inside an unquoted value, or the entry sharing a line with another value), uses
  interpolation or escapes, has an empty or space-padded name, does not list the compose
  file it was given, or lists a file that does not exist; with no entry, a compose file
  whose name an entry could not hold (one with a `$`, a `:`, a quote or a ` #` in it); an
  entry whose first file is not in the directory of `.env`, or, with no entry, a compose
  file given from another directory (docker compose takes the first file's directory as the
  project directory and resolves relative paths such as a `./pgdata` bind mount against it,
  while the installer addresses the directory of `.env`); a `COMPOSE_PATH_SEPARATOR` line in
  `.env`; in the shell's environment, `COMPOSE_FILE` (which docker compose takes over the
  entry in `.env`), a non-empty `COMPOSE_PATH_SEPARATOR` other than `:` (which splits that
  entry into names that do not exist), a non-empty `COMPOSE_ENV_FILES` or a true
  `COMPOSE_DISABLE_ENV_FILE` (which leave `.env` unread), or a `COMPOSE_DISABLE_ENV_FILE`
  that is not a boolean (on which docker compose stops with an error); or a `.env` the
  install has to change that this user cannot write. The message names what it found, and
  usually what to change. `.env` is replaced atomically, keeping its mode and owner (and a
  symbolic link), but not extended attributes or ACLs. A hard link to it is lost: the new
  file takes the name and the other name keeps the old contents. A `.env` that is itself a
  mount point cannot be replaced. A `.env` that did not exist gets the compose file's owner,
  group and read permissions, whatever the umask, and is never readable by anyone the
  compose file is closed to. When you are not allowed to hand it to the compose file's owner
  or group, it may be closed to somebody who runs docker compose there; install then names
  the file and the `chown` and `chmod` that open it. `status`, `verify` and `rollback` read
  the project more forgivingly (with several `COMPOSE_FILE` lines, the last wins, as in
  docker compose), so they keep working on whatever an earlier install left behind; where an
  earlier version wrote its override into an empty `COMPOSE_FILE=` entry, rollback puts the
  empty entry back as it was.
- **Rollback stops before changing anything** when the shell sets `COMPOSE_ENV_FILES`, or a
  `COMPOSE_DISABLE_ENV_FILE` that is true or not a boolean (docker compose would restart the
  deployment without the settings in `.env`); when the compose file the install recorded is
  gone and `COMPOSE_FILE` does not list others in its place; and when it is run in a copy of
  the project while the directory the install recorded still exists (pass that one with
  `--project-dir`). In a project directory that was moved, it works on the files where they
  are now; docker compose names a project after its directory unless `COMPOSE_PROJECT_NAME`
  or the compose file does, so set the old name before you move one. It also stops when the
  shell's `COMPOSE_PROJECT_NAME` is not the name of the project BloodTrail was installed
  into, which would send its commands to another project's containers.
- **Rollback also looks at the project it restores first**, and names the image it will
  start, which is the one your compose files name now, not necessarily the one from before
  the install. It stops before changing anything when that image is not on the host and
  cannot be pulled (set `BLOODHOUND_TAG` to the release that has been running, without the
  `v`), and when a plain rollback would return to Neo4j while the project has no `graph-db`
  service any more. Roll back with `--keep-postgres` then, or put the service back with its
  data volume first (`COMPOSE_PROFILES` in `.env` brings in one that sits behind a profile);
  a Neo4j outside the project counts when `bhe_neo4j_connection` names it.
- **`bloodhound-cli` starts BloodHound without BloodTrail.** That tool, with which
  SpecterOps recommends installing BloodHound CE, runs docker compose with `-f` and its own
  compose file, so `COMPOSE_FILE` does not count. After an install, `bloodhound-cli up`
  (also after an `update`) and `bloodhound-cli resetpwd` therefore start the stock image,
  which stops with `unknown graphdb driver name`. No data is lost: in the directory that
  holds its `docker-compose.yml`, run `docker compose up -d`, and use that command from then
  on. `bloodhound-cli uninstall` deletes the volumes, and BloodTrail's graph with them. To
  upgrade BloodHound, follow [Upgrading BloodTrail](#upgrading-bloodtrail) instead of
  `bloodhound-cli update`.
- **Keep `.bloodtrail/`** while BloodTrail is installed: rollback needs the manifest in it.
  If it is gone, run `install` again. The new manifest cannot say what the deployment ran on
  before BloodTrail, so its rollback brings the stock image back on the PostgreSQL graph.
- **Rollback of installs made by v0.1.0 to v0.1.2** decides what to do with the
  `COMPOSE_FILE` entry from the copy of `.env` in the backup directory, since those
  versions did not record what they wrote: an entry that was there before the install
  loses only the override, and files you added to an entry the install created stay. A
  second `COMPOSE_FILE` line that v0.1.0 or v0.1.1 appended beside an
  `export COMPOSE_FILE=` entry is removed and yours is kept; when rollback cannot tell
  which line is the install's, it stops before changing anything and says which line to
  delete by hand. If the restored entry still lists a file that does not exist, rollback
  says so, since docker compose cannot load the project until it is put back or taken
  out.
- **When rollback leaves the restart to you.** If the restored project's first
  `COMPOSE_FILE` file (or, with no entry, the compose file the install was given) is not
  in the directory of `.env`, a restart from rollback could recreate a service with its
  data on a different host path. Rollback then does everything else, ending the watermark
  lineage among it, and tells you that the deployment is still running as it was: restart
  it with your own `docker compose up -d` and then `docker compose restart bloodhound`,
  from the directory you usually run it in (`up -d` leaves a container whose
  configuration has not changed running, as it is after an install that stopped once the
  migration had run; see below). Because the lineage ended while BloodTrail still ran, a
  snapshot file it saves after reloading in that window names the new lineage and would
  stay adoptable after the stock image writes the graph. So once the original image is
  running, end the lineage again (rollback prints the `psql` command; see the
  [snapshot directory](#fast-restarts-the-snapshot-directory)), or delete the snapshot
  file before starting BloodTrail any way other than `bloodtrail install`, which ends it
  itself.
- **Rollback returns the deployment to the graph it had before the install.** On a
  deployment that was running Neo4j, that is the Neo4j graph as it was: anything
  ingested while BloodTrail was active went into PostgreSQL and stays there, invisible
  to the restored deployment. Re-ingest it, or reinstall with
  `--replace-postgres-graph` to migrate the current Neo4j graph again. To stay on the
  PostgreSQL graph instead, roll back with `--keep-postgres`
  ([Upgrading BloodTrail](#upgrading-bloodtrail)).
- **Rollback restarts the `bloodhound` service when `docker compose up -d` leaves its
  container running.** BloodHound reads the driver setting only when it starts, and its
  migrator's last step switches the running server to PostgreSQL in memory as well as
  writing the setting. An install that stops after the migration but before it switches
  the image (a count that came up short, say) therefore leaves a container that the
  restored configuration does not change, still serving the half-migrated PostgreSQL
  graph; the restart is what puts it back on Neo4j.
- A second install after a rollback is refused while the earlier migration's graph is
  still in PostgreSQL, because BloodHound's migrator would layer the new graph on top of
  the old one instead of replacing it. `--replace-postgres-graph` clears it first; the
  backup taken at the start of that install holds the state it replaced. When
  BloodTrail's watermark table shows that BloodTrail ran against that graph and no
  migration into it is recorded as unfinished, the refusal also points to
  `--keep-postgres` ([Upgrading BloodTrail](#upgrading-bloodtrail)), which keeps it.
- `status` prints both the image the compose files name and the image the container is
  actually running, which differ while an install or rollback is half done.
- **Expect ingest to take longer.** Keeping the replica current adds time to every
  write: 19-34% in [`bench/applybench`](bench/applybench). A whole BloodHound ingest
  has cost far more than that: on the 1M-node graph from [`bench/shgen`](bench/shgen)
  under BloodHound v9.10.1, ingest took 837 s against stock's 160-166 s, about five
  times as long. Most of the extra time was one statement, the read-back of each batch
  of written edges, which PostgreSQL looked up through the index on each edge's end
  node, so a batch of edges into a group as large as Domain Users read all of the
  group's existing members once per edge. That lookup now probes each edge on its own
  through the edge table's unique key, whatever PostgreSQL's statistics say, for every
  unique-key layout DAWGS has shipped (on any other, BloodTrail logs a warning and
  keeps the old lookup; [WHITEPAPER §12.3](WHITEPAPER.md#123-reading-back)). Measured
  again on the same graph, ingest takes 297 s under BloodHound v9.10.1, about 1.8 times
  stock's, and 286 s under v9.9.0, where BloodTrail v0.2.2 took 593-1,018 s.

### Set a memory target

BloodTrail holds the graph in memory. Go's collector, left alone, lets the heap grow to
roughly twice what is live before collecting, so give the Go runtime a target with
`GOMEMLIMIT` on the BloodHound service (in your own compose or override file):

```yaml
services:
  bloodhound:
    environment:
      - GOMEMLIMIT=2800MiB
```

On the 1M-node/2.4M-edge benchmark graph, the container used 2.5-2.7GiB with that setting
and 3.2GiB at its peak, against 0.9-1.0GiB and 2.3GiB for stock BloodHound
([BENCHMARK.md](BENCHMARK.md)); without it, an earlier release took 3.9GiB. Pick a value
with headroom over the snapshot size, which the engine logs as `bytes` on every `snapshot
rebuilt` line in the `bloodhound` container's logs (`status` does not report it); allow
roughly three times that, since the derived read indexes and each query's working set live
alongside it.

`GOMEMLIMIT` is a soft target, not a container limit: Go collects harder as it
approaches, and never fails an allocation to stay under. A hard limit is a separate
compose setting (`mem_limit`). `GOGC` is not a substitute -- raising it does the
opposite of what is wanted here, and on this graph `GOGC=400` had the container
OOM-killed.

### Fast restarts: the snapshot directory

A restart normally rebuilds the replica from PostgreSQL, which takes tens of seconds on
a large graph. Setting `BLOODTRAIL_SNAPSHOT_DIR` lets it reuse a saved copy instead:

- Point it at a directory on a **volume or bind mount that survives container
  recreation** (a config change followed by `docker compose up -d` recreates the
  container). The directory must already exist and be writable by the container;
  nothing creates it, and a bad path only shows up later as
  `snapshot file write failed`.
- The file is written on a graceful shutdown and after each background compaction, and
  reused at the next boot only if BloodTrail's write counter in PostgreSQL -- and the
  **lineage** it counts in, a random id kept beside it -- prove the file is complete.
  The first boot after `bloodtrail install` always rebuilds, and so, once, does the first
  boot after an upgrade that changes the file's format, as every upgrade from v0.1.2 or
  earlier does: the older file is refused and rebuilt.
- **The shutdown save needs time.** It takes about 30 s at 5 million nodes, and only
  starts once BloodHound has stopped its own services, which it gives up to a minute.
  Docker kills a stopping container after 10 s by default, so the installer's override
  gives the `bloodhound` service a `stop_grace_period` of 120 s, unless your own
  configuration gives it at least that when you install. A save cut short writes no file
  and costs the next boot a full load.
- **Rollback and reinstall keep this safe on their own.** Both end the lineage, so a
  file saved before a rollback is never adopted after the stock image has written the
  graph, wherever `BLOODTRAIL_SNAPSHOT_DIR` is configured. `--replace-postgres-graph`
  ends it too.
- **Anything else that writes the graph without BloodTrail** must end the lineage before
  BloodTrail starts again, or delete the snapshot file: `psql`, the stock image started
  by hand, BloodHound's tool API switching a running server to the plain `pg` driver
  (`/graph-db/switch/pg`), and restoring a database backup (even one that restores the
  lineage the file names). To end it:

  ```sql
  update bloodtrail_watermark set lineage = gen_random_uuid();
  ```

  As a backstop, each file also records where the `node` and `edge` id sequences stood,
  and a boot that finds the counter unchanged but either sequence moved refuses the
  file. That catches inserts made behind BloodTrail's back, not updates or deletes. A
  boot also refuses a file whose stamp is not the counter it finds: ahead of it, which is
  how a restored backup usually leaves it, or behind it, after a crash. A restore that
  leaves the counter exactly at the stamp is not caught, so end the lineage after every
  restore.

## Configuration

Environment variables on the `bloodhound` service, read once at driver startup. A
malformed value stops startup with an error naming the variable.

| Variable | Default | Meaning |
|---|---|---|
| `BLOODTRAIL_ENGINE` | `on` | `on`/`true`/`1` or `off`/`false`/`0`. `off` sends every read straight to PostgreSQL; the replica is never built or used. Writes still advance the write counter the snapshot file relies on |
| `BLOODTRAIL_SNAPSHOT_DIR` | unset | Directory for the snapshot file ([fast restarts](#fast-restarts-the-snapshot-directory)). Unset disables it: no file is read or written |
| `BLOODTRAIL_COMPACT_ENTRIES` | `65536` | How many changed entries the write-through delta may hold before a background compaction folds it into a new base. `0` means no bound on this dimension |
| `BLOODTRAIL_COMPACT_BYTES` | `512MiB` | The same bound in approximate bytes, including what earlier writes of the same nodes still hold in memory. `0` means no bound; `0` on both disables compaction |
| `BLOODTRAIL_MEMORY_LIMIT` | unset | Caps the replica's estimated size (e.g. `4GiB`); unset or `0` means unbounded. It does not cap the memory of the process: while a load runs, the rows it has read, the new replica and the one it replaces are in memory together, which came to about twice the estimate at startup and four times during a later reload where it was measured. A graph that would not fit is refused as soon as that is certain, and tried again every 10 minutes; the engine keeps whatever state it had meanwhile (at boot: every read goes to PostgreSQL). To fit, it must leave room for at least one write, about 8 bytes per node. An applied write that goes past the limit switches the engine to fallback and reloads the graph, at once the first time and then at most once every 10 minutes, with every read going to PostgreSQL while it waits. So leave more than the minimum above the `bytes` of the `snapshot rebuilt` line: the overlay's helper structures, about 8 bytes per node plus a few bits per node and per edge, and room for the write-through delta. Uploads that keep rewriting the same nodes can grow the delta to `BLOODTRAIL_COMPACT_BYTES`; lower that if the room is smaller |
| `BLOODTRAIL_LOG_LEVEL` | unset | `debug`, `info`, `warn` or `error`. Only ever *widens* which BloodTrail lines are visible, on top of BloodHound's own logging; unset or empty is a no-op |

## Log markers

BloodTrail's log lines carry a `bloodtrail:` prefix, except the startup line
`BloodTrail driver active`. Debug lines are visible when `BLOODTRAIL_LOG_LEVEL=debug` is
set or BloodHound's own log level is debug.

| Marker | Level | Meaning |
|---|---|---|
| `BloodTrail driver active` | Info | The driver started (the installer's verification waits for this line from the container's current run, unless the log level hides it) |
| `dawgs version not recognised, engine disabled` | Error | The image links a dawgs version the engine has no rules for (`dawgs`); the engine stays off and every query goes to PostgreSQL |
| `dawgs behaviour does not match the expected rules, engine disabled` | Error | The startup check found dawgs behaving unlike the rules picked for its version (`mismatches`); the engine stays off for the rest of the process and every query goes to PostgreSQL |
| `path engine served` | Info | A shortest-path request was answered from memory |
| `builder engine served` / `cypher engine served` | Debug | A builder or Cypher query was answered from memory; a Cypher query with a shortest-path pattern (at most one is served per query) also names the `strategy` of its search (`pairs`, `small_side` or `levels`), and any other query names none |
| `served reads that need PostgreSQL rows keep declining: ...` | Warn | At most once a minute: for five minutes no write has applied or resolved while answers holding edges or paths went to PostgreSQL. A `writes_in_flight` or `unsettled_bump_failures` stuck above zero with no write running means a write was never resolved; such answers keep going to PostgreSQL until a restart ([WHITEPAPER.md §8.4](WHITEPAPER.md#84-completing-the-answer)) |
| `could not export a PostgreSQL snapshot for served reads` | Warn | At most once every 30 seconds: PostgreSQL or a connection pooler refused, or closed, the connection holding the snapshot that lets answers holding edges or paths be served while writes run, so those answers go to PostgreSQL while a write is open until it is back ([WHITEPAPER.md §8.4](WHITEPAPER.md#84-completing-the-answer)) |
| `path engine declined` / `builder engine declined` | Debug | The engine was asked and sent the query to PostgreSQL; `reason` says why (a declined Cypher query logs the path-engine line). Queries the engine is never offered go to PostgreSQL without a line |
| `write-through applied` | Debug | A committed write was replayed into the replica |
| `segment stack merged` | Debug | An overgrown delta stack was collapsed; bookkeeping, not a fallback |
| `fallback entered` / `fallback exited` | Warn / Info | A write could not be followed incrementally, or lost its connection and PostgreSQL had not finished with it after five seconds, BloodHound renamed or deleted a kind the replica names (an asset group tag was renamed), a compaction failed, or engine work panicked (`reason`); every query goes to PostgreSQL until the rebuild lands |
| `the first load waits for a write PostgreSQL is still running` | Info | Another process, such as a BloodHound that was killed, left a statement that is still writing the graph. PostgreSQL answers every query until it has ended and the replica is loaded |
| `compaction failed` | Warn | The delta could not be folded into a new base (`error`); the engine entered fallback and reloads from PostgreSQL. If the reload then fails with the same error (`fallback rebuild failed`), the graph is past a limit of the replica, such as 65,536 distinct property names ([WHITEPAPER.md §19](WHITEPAPER.md#19-limitations)), and every query stays with PostgreSQL until it no longer is |
| `write-through apply panicked` / `snapshot rebuild panicked` / `snapshot file boot panicked` / `compaction panicked` | Error | An engine bug, logged with its stack; the engine entered fallback (reason `apply panicked: ...` and so on) and keeps retrying the rebuild. A snapshot file whose boot panicked is deleted. Please report it |
| `snapshot rebuilt` | Info | A full load from PostgreSQL was adopted (`trigger`: `startup` or `fallback`) |
| `snapshot rebuild not adopted: a write was applied while it loaded` | Debug | A load was discarded and will be retried |
| `snapshot rebuild not adopted: another adoption already did its job` / `rebuild loop ended: another adoption already did its job` | Debug | A rebuild loop's load, or the loop itself, was no longer needed: another rebuild had already been adopted |
| `snapshot rebuild refused: exceeds memory limit` | Warn | The graph does not fit `BLOODTRAIL_MEMORY_LIMIT`: raise it above `needed`, or remove it. `read_all=false` means the load was ended early and `needed` is only what it had come to by then. At most once every 10 minutes |
| `the memory limit leaves too little room for writes; ...` | Warn | Writes keep going past `BLOODTRAIL_MEMORY_LIMIT` (`needed`, `limit`): raise it well above `needed`, or remove it. Every query goes to PostgreSQL until the next load (`next_load_in`). At most once every 10 minutes |
| `boot load waiting for the default graph` | Debug | Expected on every startup |
| `boot load failed` / `fallback rebuild failed` | Warn | A rebuild attempt failed and will be retried. An error that names a node and a property (`databaseID ...`) means the replica cannot hold that value, such as a number past what a 64-bit float can represent; every query stays with PostgreSQL until it is changed, which is looked for every 10 minutes |
| `watermark bump failed` / `watermark table DDL failed` | Warn | The write counter could not be advanced / its table created |
| `the watermark row was missing and has been recreated ...` / `the watermark row is missing and could not be recreated; ...` | Warn | Something dropped or emptied the `bloodtrail_watermark` table while BloodTrail ran. The next rebuild made it again, and snapshot files saved before are not used / tried to and failed (`error`), so every write costs a rebuild until it works |
| `watermark lineage DDL failed; ...` | Warn | The lineage column could not be added; no snapshot file is written or adopted until a later start adds it |
| `could not read the watermark lineage; ...` | Warn | No snapshot file will be written from that rebuild |
| `could not read the watermark counter during the load; ...` | Warn | That rebuild did not account for the counter, so a later save may be refused as if another server were writing |
| `could not record where PostgreSQL stood at start; ...` | Warn | That boot adopts no snapshot file and rebuilds from PostgreSQL: the checks that compare a file against the start state cannot be made |
| `watermark failure settled by a write that produced no effect; ...` | Debug | A rebuild was requested to restore trust in the counter |
| `snapshot file loaded` / `snapshot file rejected` | Info | The boot reused the saved file (`replayed_writes`) / declined it (`reason`, or `error` for an unreadable or older-format file) and rebuilt instead |
| `snapshot file written` / `not written` / `skipped` / `write failed` | Info / Debug-Warn / Debug / Warn | Saving the replica on shutdown or after compaction. `not written` at Warn with reason `the watermark counter holds values this process never resolved: ...` means another BloodTrail server may be writing the same database |
| `snapshot file invalidated` | Info | A write reached PostgreSQL uncounted, or booting from the file panicked, so the saved file was deleted |
| `snapshot file not invalidated` / `snapshot file invalidation failed` | Warn | That delete could not happen; delete the file by hand before the next restart |
| `no snapshot file` | Debug | Boot found no file in the snapshot directory |
| `removed stale snapshot temp file` / `failed to remove stale snapshot temp file` | Info / Warn | A half-written file from an earlier process was (or could not be) cleaned up |
| `compaction triggered` / `started` / `finished` / `discarded` / `failed` / `snapshot save failed` | Debug / Info / Info / Info / Warn / Warn | Background compaction, and the snapshot file it writes |

## What is accelerated, and what is not

Served from memory whenever the engine is up to date, except that an answer which
contains edges -- a pathfinding answer that finds a path, and a Cypher answer that
returns an edge or a path -- is completed with rows read from PostgreSQL. While writes
run, those rows are read from a PostgreSQL snapshot taken when the last write was
applied with no other write open, so they agree with the rest of the answer; such an
answer goes to PostgreSQL altogether while a write is open and there is no such snapshot:
during the first write after an idle spell, while writes overlap, and once one write has
been open five minutes, as a long upload task can be. During a million-node ingest, none of
264 such answers went to PostgreSQL, against 61 of 221 without that snapshot, with no change
in ingest time ([WHITEPAPER.md §8.4](WHITEPAPER.md#84-completing-the-answer),
[§19](WHITEPAPER.md#19-limitations)):

- `GET /api/v2/graphs/shortest-path` (BloodHound's pathfinding).
- The structural builder queries behind entity panels, analysis and tagging: counts, id
  listings, kind listings and (id, start, end) listings of nodes (filtered by at least
  one kind) and relationships (filtered by kind and endpoint id or kind), plus the two
  row shapes DAWGS's own graph-loading and traversal helpers request.
- `POST /api/v2/graphs/cypher` for a broad subset of Cypher: pattern matching with
  property conditions, variable-length patterns, `shortestPath`/`allShortestPaths` (as the
  only pattern before any `WITH`), `OPTIONAL MATCH`, `WITH`, `COUNT`/`COLLECT`,
  `DISTINCT`, numeric `ORDER BY`, `LIMIT`.
  Every pre-built and selector query BloodHound v9.10.1 ships is in that subset, and the
  test suite's differential against PostgreSQL serves every one on its BloodHound-shaped
  graph. On a large graph, "Shortest paths to Tier Zero / High Value targets" (both
  variants) and "Shortest paths to systems trusted for unconstrained delegation" search from
  every node to more targets than one search per target can afford. For those the engine
  now has a search that goes level by level until their `LIMIT` is reached, where it used
  to hand them to PostgreSQL ([WHITEPAPER.md §9.3](WHITEPAPER.md#93-the-search-strategies)).
  On a million-node graph under BloodHound v9.10.1 it answers the unconstrained-delegation
  query with 1,000 rows in 415 ms, where PostgreSQL alone fails on its traversal limit after
  about 53 s, and each Tier Zero query in 18 to 19 ms, identical to PostgreSQL's own answer;
  under v9.9.0 it serves the Tier Zero queries too. A shortest-path search that outgrows the
  engine's work budget still goes to PostgreSQL
  ([WHITEPAPER.md §19](WHITEPAPER.md#19-limitations)).

Always answered by PostgreSQL (correct, just not faster):

- Cypher outside the interpreter's supported subset, Cypher with `$parameters`, and any
  Cypher that changes data.
- Anything whose answer depends on PostgreSQL behaviour the engine does not reproduce
  exactly, such as sorting text (collation) or returning a value PostgreSQL types as an
  exact decimal.
- `toLower()`/`toUpper()` over non-ASCII text unless the database's ctype is a vetted libc
  UTF-8 one (`en_US.utf8`, the `postgres` image's default, on glibc 2.35 to 2.41, read on
  PostgreSQL 15 or later), and every case mapping, `(?i)` included, on a Turkic locale or when
  the startup check of the database's ctype could not run.
- Builder queries that filter or project properties, that use `Offset` or `Limit`, or
  that sort by anything other than edge id.
- Every query -- Cypher, builder and shortest path -- on a database that holds more than
  one graph with data.
- Any Cypher query that reads a property holding a number stored in a spelling the
  replica cannot reproduce, such as `1.0`, or an integer its float64 cannot spell back
  (one beyond 2^53); BloodHound itself writes neither.

Documented differences ([WHITEPAPER.md §19](WHITEPAPER.md#19-limitations)): in a served
query's conditions, `datetime()`'s epoch accessors read the BloodHound server's clock
when the query starts, where PostgreSQL reads its own `now()`; for a `shortestPath`
without `s <> t`, whether PostgreSQL raises its shared-endpoint error can depend on its
query plan, so on some plans PostgreSQL fails a query BloodTrail answers (where both
answer, the answers agree); and an objectid-keyed edge upsert whose endpoint node the
replica has not applied yet, and whose objectid another writer re-keys before the upsert
is applied, needs that edge looked up by its other endpoint instead. Where that other
endpoint can be named and carries at most 5,000 edges of the kind, the edge is staged from
PostgreSQL's own rows with no reload and nothing missing. Where it cannot -- both endpoints
re-keyed, or the nameable one a hub above that bound -- the upsert costs a reload rather
than a missing row, except when its own batch later failed, where its edge stays out of the
replica until a later write names it or a reload, because read-back can see that a failed
batch committed something but never which of its keys did (an endpoint the replica already
holds is followed through the re-key either way). Of several equally short paths, a
`shortestPath` may return a different one than PostgreSQL. And under dawgs v1.0
(BloodHound v9.10 on), BloodTrail answers some queries PostgreSQL fails while running
them: one past dawgs' traversal budget, which BloodTrail does not apply, a node holding an
integer beyond 64 bits (returned as a float), and `n IN []` on a node.

Out of scope today: interpreting mutating Cypher and arbitrary update/delete criteria
(both trigger a fallback rebuild), cache coherence across more than one BloodTrail
server writing the same database, and write concurrency beyond one apply at a time.
[WHITEPAPER.md](WHITEPAPER.md) lists the exact rules and why each exists.

### OpenGraph

BloodHound's OpenGraph data (custom node and edge kinds uploaded as JSON, with an
optional extension schema) reaches the graph through the same driver calls collector
data does, so BloodTrail needs nothing OpenGraph-specific:

- **Uploads replay by write-through**: the kinds an upload registers, and its
  objectid-keyed node and edge upserts, including stub endpoints and an AD node gaining
  the source kind through a hybrid edge.
- **Reads are served from memory**: Cypher over custom kinds and every OpenGraph value
  type, variable-length paths, `shortestPath`, both `allShortestPaths` answers (under
  dawgs v0.x, PostgreSQL gives every pair's own shortest paths when both endpoints carry a
  property or id constraint, and only the overall shortest paths otherwise; under v1.0,
  BloodHound v9.10 on, always every pair's own; BloodTrail reads which one applies from
  DAWGS's own translation of the query), aggregates, and the pathfinding endpoint with an
  extension's traversable kinds.
- **Deletes replay incrementally**: "Clear database" by source kind, of sourceless data,
  and by edge kind.
- **Still answered by PostgreSQL**: a query naming a kind PostgreSQL has registered but the
  replica has not learned yet (such as a failed upload's source kind), and the shapes that
  delegate for any other data. An edge kind PostgreSQL does not know at all is no obstacle
  from BloodHound v9.10 on: it matches nothing, as it does there.

The evidence is `integration/opengraph_integration_test.go`, which replays upstream's
OpenGraph call shapes against the plain pg driver step by step;
`integration/shortest_path_level_integration_test.go`, which pins both `allShortestPaths`
answers against PostgreSQL; and the end-to-end test's OpenGraph phase
([build/README.md](build/README.md#end-to-end-test)). On a 190k-node organization, path
queries answer 30-70x faster than on the PostgreSQL driver and scans about 2x, for about
a quarter more ingest time ([BENCHMARK.md](BENCHMARK.md#opengraph), [bench/oggen](bench/oggen)).

## Upstream versions

Developed and continuously validated against `github.com/specterops/bloodhound`
**v9.6.0** and `github.com/specterops/dawgs` `v0.8.0` (`0ea9646`). CI also runs the unit
and integration suites against every other dawgs version a supported BloodHound release
resolves to in its image. [`versions.txt`](internal/engine/dialect/versions.txt) lists the
versions BloodTrail has been vetted against and the release each came with; no image is
built for a BloodHound release that ships one it does not list. A new BloodHound release
often does. A daily workflow then vets the version and proposes the listing, so support
for that release follows within days rather than at once
([build/README.md](build/README.md#a-new-dawgs-version)).

dawgs v1.0 changed what some Cypher returns, so the engine reproduces the rules of the
dawgs version it is linked against: the v0.x rules or the v1.0 rules. It picks them from
the linked version and checks them against PostgreSQL at startup; a dawgs version it
does not list, or a check that disagrees, turns the engine off with an Error log line
(see [Log markers](#log-markers)), and every query then goes to PostgreSQL.

**Supported upstream tags** are every stable BloodHound CE release from **v9.6.0** on
-- derived from upstream's own release list by `build/upstream-tags.sh`, not written
down. Releases and BloodTrail's images are named with the `v`; the tags of upstream's own
image on Docker Hub, and so `BLOODHOUND_TAG`, are without it (`9.6.0`). That one list drives
the CI patch-application guard, the images each BloodTrail release publishes
(`<upstream>-bt<version>`, one per supported tag), and a workflow that builds the moving
`<upstream>` alias for any supported tag that has none yet, weekly and when a dawgs version
is newly listed. A new upstream release enters the patch guard on the next CI run, but a
released CLI installs it only once a BloodTrail release has published its
`<upstream>-bt<version>` image; until then `--image <upstream>` selects the alias, which may
be an unreleased build. The validation levels differ, deliberately:

- **v9.6.0** and the **newest supported tag** whose dawgs is vetted are the tags CI validates
  most deeply: the full install-and-rollback e2e runs against both on every change,
  alongside the patch-application guard.
- **Tags in between** (v9.7.0 was verified end to end by hand on 2026-09-12) get the
  patch-application guard in CI and are gated at image-build time -- the patch must
  apply cleanly and the patched server must compile, or no image is published -- but
  no automated e2e runs against them per change. A behavioral break upstream could in
  principle ship in a buildable image; the installer's own post-install verification
  is the backstop.

## Developing and testing

Everything below assumes the Go toolchain version from [go.mod](go.mod).

    make test          # unit suite (CI also runs it with -race)
    make lint          # golangci-lint over all code, integration-tagged included, as CI runs it
    make integration   # integration suite -- needs the test database below
    make test-bench-scripts test-build-scripts  # the benchmark and build scripts' own tests
    make tidy          # go mod tidy

The integration suite (every `*_integration_test.go`, behind the `integration` build
tag) runs against a disposable PostgreSQL, pointed at by `BLOODTRAIL_TEST_PG` -- with the
`sslmode=disable` CI uses, since that server runs with TLS off:

```sh
docker compose -f docker-compose.test.yml up -d
BLOODTRAIL_TEST_PG='postgresql://bloodtrail:bloodtrail@127.0.0.1:55432/bloodtrail?sslmode=disable' \
    make integration
```

The suite wipes and reseeds that database freely -- never point it at data you care
about. The benchmarks (`make bench-path` / `bench-builder` / `bench-cypher` and
`bench/applybench`) have their own READMEs under [bench/](bench). See
[CONTRIBUTING.md](CONTRIBUTING.md) for the pull-request expectations.

### Repository layout

```
internal/engine/       The in-memory engine: write-through apply and the SERVING/FALLBACK
                       state (apply.go), the watermark trust protocol (watermark.go), the
                       snapshot file and background compaction (persist.go, compact.go),
                       boot-load and fallback recovery (boot.go), endpoint resolution and
                       traversal, builder-query serving, and the Cypher interpreter
                       (internal/engine/interpret)
cmd/bloodtrail/        CLI: installs/verifies/reports on/rolls back the driver in an
                       existing BloodHound CE compose deployment
bench/csrbench/        CSR traversal micro-benchmark (self-contained Go module)
bench/adgen/           Generates a synthetic AD-shaped graph and loads it into PostgreSQL
bench/shgen/           Generates a fictitious AD forest as SharpHound v6 JSON, for
                       benchmarking a whole deployment through BloodHound's own ingest
bench/oggen/           Generates a fictitious source-control organization as OpenGraph
                       JSON, and benchmarks a deployment on it (bench.py)
bench/pathbench/       Benchmarks the in-memory path engine against a loaded graph
bench/builderbench/    Benchmarks query-builder serving against a loaded graph
bench/cypherbench/     Benchmarks Cypher-interpreter serving against a loaded graph
bench/applybench/      Benchmarks the write-through apply path against a loaded graph
build/                 Builds a BloodHound CE image with the BloodTrail driver compiled
                       in (build-image.sh) and the e2e smoke-test script (e2e.sh, with
                       its OpenGraph phase in e2e-opengraph.sh)
patches/               The upstream BloodHound CE source patch this driver is built
                       against (see Upstream versions above)
scripts/               One-off tooling: extract-prebuilt-queries.go (regenerates
                       testdata/prebuilt/ from an upstream checkout) and install.sh
testdata/              Fixtures for the differential test suites: dawgs/ (ported from
                       specterops/dawgs) and prebuilt/ (BloodHound's own pre-built
                       Cypher query corpus, extracted by scripts/), and the e2e
                       test's OpenGraph uploads (opengraph/)
```

## Licence

Apache-2.0, the same licence as BloodHound and DAWGS. See [LICENSE](LICENSE).
