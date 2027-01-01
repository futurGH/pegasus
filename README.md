# pegasus

is an [atproto PDS](https://atproto.com/guides/glossary#pds-personal-data-server), along with an assortment of atproto-relevant libraries, written in OCaml.

## table of contents

- [Running It](#running-it)
    - [Updating](#updating)
- [Environment](#environment)
    - [SMTP](#smtp)
    - [S3](#s3)
    - [Spaces](#spaces)
- [Development](#development)
- [Libraries](#libraries)
    - [ipld](#ipld) - IPLD implementation (CIDs, CAR, DAG-CBOR)
    - [kleidos](#kleidos) - Cryptographic key management
    - [mist](#mist) - Merkle Search Tree implementation
    - [hermes](#hermes) - XRPC client
    - [frontend](#frontend) - Web interface
    - [pegasus](#pegasus-library) - PDS implementation

## running it

After cloning this repo, start by running

```
docker compose pull
```

to pull the latest image, or

```
docker compose build
```

to build from source.

Next, run

```
docker compose run --rm --entrypoint gen-keys pds
```

to generate some of the environment variables you'll need.

Copy [`.env.example`](.env.example) to `.env` and fill in the environment variables marked as required. See [Environment](#environment) for further details on configuration.

After that, run

```
docker compose up -d
```

to start the PDS, then navigate to `https://{PDS_HOSTNAME}/admin` to log in with the admin password you specified and create an invite code or a new account on the PDS.

If your reverse proxy changes headers, make sure that it leaves the port in `Host` if there is one, and that it doesn't add `Referrer-Policy: no-referrer`. The website's forms don't work in some older browsers otherwise.

### updating

If you're running pegasus with Docker, update the checkout and rebuild or pull the container:

```
git pull
docker compose pull
docker compose up -d
```

If you build pegasus from source, make sure to

```
git pull
```

then run the update helper:

```
./tools/update
```

Accounts can use [spaces](#spaces) after an update from a version that didn't have them, or that had them turned off by default, unless you turn them off. If you don't, read [what that does to older accounts](#accounts-from-before-spaces) first.

If there's a CDN or another proxy with a public address in front of the server, add its ranges to `PDS_TRUSTED_PROXIES`, which is described in [`.env.example`](.env.example). Otherwise everyone who comes through it shares the same rate limits. `docker-compose.yaml` only opens port 8008 on the machine itself, so change that if your proxy is on another machine.

## environment

Documentation for most environment variables can be found in [`.env.example`](.env.example). These categories need some more explanation:

### SMTP

The PDS can email users for password changes, identity updates, and account deletion. If these environment variables are not set, emails will instead be logged to the process' stdout.

- `PDS_SMTP_AUTH_URI` — The URI to connect to the mail server. This should look like `smtp[s]://user:pass@host[:port]`.
- `PDS_SMTP_STARTTLS=false` — Whether to use STARTTLS when connecting to the mail server. Defaults to false. If true, the connection will default to port 587. If false, the connection will default to port 465. Setting a port in `PDS_SMTP_AUTH_URI` will override either one.
- `PDS_SMTP_SENDER` — The identity to send emails as. Can be an email address (`e@mail.com`) or a mailbox (`Name <e@mail.com>`).

### S3

The PDS can be configured to back up server data to and/or store blobs in S3(-compatible storage).

- `PDS_S3_BLOBS_ENABLED=false` — Whether to store blobs in S3. By default, blobs are stored locally in `{PDS_DATA_DIR}/blobs/[did]/`.
- `PDS_S3_BACKUPS_ENABLED=false` — Whether to [back up](#s3-backups) databases to S3.
- `PDS_S3_BACKUP_INTERVAL_S=3600` — How long to wait between backups to S3, in seconds. The first one starts when the PDS does.
- `PDS_S3_ENDPOINT`, `PDS_S3_REGION`, `PDS_S3_BUCKET`, `PDS_S3_ACCESS_KEY`, `PDS_S3_SECRET_KEY` — S3 configuration.
- `PDS_S3_CDN_URL` — You may optionally set this to redirect `getBlob` requests to `{PDS_S3_CDN_URL}/blobs/{did}/{cid}`. When unset, blobs will be fetched either from local storage or from S3, depending on `PDS_S3_BLOBS_ENABLED`.

Blobs in S3 are stored in two places:

- `blobs/{did}/{cid}` has the ones that public records use. `PDS_S3_CDN_URL` only needs access to these.
- `blobs/private/{did}/{cid}/` has the ones that no public record uses (yet), such as new uploads and files in [spaces](#spaces). They have random names, and are only served by the PDS itself. If you make the bucket public or put a CDN in front of it, leave `blobs/private/` out if you can, and make sure that nobody else can list the contents of the bucket.

With a CDN, a blob moves to the first folder when a public record starts to use it. Its file there is deleted once no public record uses it, so the S3 credentials need to be allowed to delete files. Without that, everything still works, but blobs that aren't public anymore can still be found through the CDN.

#### <a id="s3-backups"></a>Backups

Every backup has a complete copy of the main database and of each account's database, including deactivated accounts. A few things to know:

- Blobs that are stored locally aren't backed up, and neither are your environment variables. You need the same `PDS_ROTATION_KEY_MULTIBASE` and `PDS_JWK_MULTIBASE` to restore a backup, so keep a copy of them somewhere safe.
- Blobs in S3 aren't copied into backups. If you restore one, blobs that were deleted after it was made are missing. Blobs that were only moved can still be found, as long as the S3 credentials are allowed to list files.
- Old backups are never deleted. You can set up a lifecycle rule in your bucket that deletes files in `backups/` after some time. Add one that aborts incomplete multipart uploads too, because stopping the PDS during an upload can leave one behind.
- A copy is made in `PDS_DATA_DIR` before it's uploaded, so there has to be enough free disk space for a copy of your largest database, plus the same again or 100 MB, whichever is less.
- The PDS logs `S3 backup completed` when everything was uploaded, and `S3 backup is incomplete` or `S3 backup stopped` with the reasons when it wasn't. It doesn't make backups while it has no accounts.

To restore a backup:

1. Stop the PDS.
2. Move everything in `PDS_DATA_DIR` except for `blobs/` somewhere else. Files that end in `-wal` or `-shm` belong to the old databases, and would damage the restored ones.
3. Download the latest `backups/pegasus-{time}-{random}.db` from before the problem to `{PDS_DATA_DIR}/pegasus.db`. Times are in UTC. Newer backups can be missing accounts if the PDS kept running after something went wrong.
4. For each account, download its latest `backups/store/{account}-{time}-{random}.db` from before the problem to `{PDS_DATA_DIR}/store/{account}.db`. `{account}` is a DID with `_` instead of `:`.
5. If an account has a `did:web` with a port, put the colon before the port back, like in `store/did_web_example.com:8080.db`.
6. If any blobs are stored in S3, run `pegasus migrate-blobs` (with Docker, `docker compose run --rm pds migrate-blobs`), and run it again if it reports errors. It finds blobs that were moved after the backup was made, and deletes files that were waiting to be deleted. Until you do this, the PDS doesn't move or delete anything in S3. Don't go back to the databases from step 2 afterwards. Files that were uploaded after the backup was made stay in the bucket.
7. If the backup is from before you updated to a version that has `pegasus mark-restored`, or you've used any other copy, run that now, like [below](#other-copies). The PDS recognizes newer backups by itself.
8. Start the PDS. It tells apps and other servers what your accounts have in [spaces](#spaces) now.
9. Run `pegasus kem-keys check` (with Docker, `docker compose exec pds pegasus kem-keys check`). It finds accounts whose second key was added after the backup was made. Apps can't verify these accounts' space data until you've [replaced the key](pegasus/docs/kem-key-backfill.md#after-restoring-an-older-pegasusdb).
10. If any accounts have moved to another PDS since the backup was made, they're active here again, so deactivate them at `/admin/users`. `kem-keys check` says that their DID document lists another PDS or another signing key.

If a database is damaged, its backups have names that end in `-damaged.db`. Use the latest one from before that instead. If there isn't one, SQLite can often [recover](https://sqlite.org/recovery.html) most of a damaged one. Then it's one of the [other copies](#other-copies).

To try out a backup while the PDS is still running, use a different `PDS_DATA_DIR`, set `PDS_SPACES_ENABLED=false`, and leave out all of the `PDS_S3_*` settings, even if blobs are stored in S3. Those blobs won't load then. With spaces turned on, it would tell other servers that what your accounts have in spaces has changed. **Two servers must never use the same bucket**, because each of them deletes and backs up files without knowing about the other.

To only restore one account, stop the PDS, and replace the account's `.db` file in `{PDS_DATA_DIR}/store/` after moving it and its `-wal` and `-shm` files somewhere else. If any of its blobs are stored in S3, run `pegasus migrate-blobs {did}` before you start it again.

#### <a id="other-copies"></a>Other copies

The PDS can't tell that a database is older than it should be if it didn't make that copy itself, for example if you've copied `PDS_DATA_DIR`, gone back to a snapshot of the disk, or recovered a damaged database. It also can't tell with backups from versions that didn't have the command below. Apps and other servers ignore some of what's in [spaces](#spaces) then, because they've already seen something newer. So after you've put the copies in their place, and before you start the PDS, run `pegasus mark-restored` (with Docker, `docker compose run --rm pds mark-restored`), or `pegasus mark-restored {did}` if you've only replaced the database of one account. There's no harm in doing it when it wasn't needed.

Only copy databases while the PDS is stopped, and copy the files that end in `-wal` along with them.

### Spaces

[Spaces](https://github.com/bluesky-social/proposals/tree/main/0016-permissioned-data) are for records and files that only some people and apps are allowed to see, such as those of a private group. They're new in atproto. The PDS supports them without any setup.

- `PDS_SPACES_ENABLED=true` — Whether accounts can use spaces.
- `PDS_SPACES_LOG_DAYS=30` — How many days to keep the log of what changed in each space. Apps that were away for longer than that have to download everything again.

A few things to know:

- Spaces are private, but not encrypted. Anyone who can read `PDS_DATA_DIR` or its backups can read what's in them.
- Records in spaces are in the account's database, so they're part of its backups. After you restore one, everything about a space is like it was when the backup was made, including who is allowed to read it. Apps may not find what people from other servers have written in it since then, until these people write in it again.
- Admins can see every file that an account has at `/admin/blobs`, also the ones that are only in spaces. The page says which ones these are, and only shows them when you open them.
- After a space is deleted, the PDS remembers its address for 30 days, so that it can tell apps that the space is gone.
- The PDS tells apps and other servers when something changes in a space. It only sends that to `https://` addresses that are public.
- A proxy in front of the PDS has to leave the headers `Authorization`, `Signature-Input`, `Signature`, `Accept-Signature` and `Atproto-Space-Audience` in requests. Most do that by default.

#### Accounts from before spaces

Each account needs a second key in its DID document, which apps use to verify its space data. New accounts have it from the start. For older ones, the PDS adds it when they use a space for the first time. That's an operation in the PLC directory, which is public, has a date, and can't be deleted, so anyone can see when that was. To avoid this, add the key to all accounts before anyone can use spaces:

1. Set `PDS_SPACES_ENABLED=false` before you update.
2. Update, and start the PDS.
3. Follow [these steps](pegasus/docs/kem-key-backfill.md#running-it) to add the keys.
4. Remove the setting, and start the PDS again. With Docker, run `docker compose up -d`, because `docker compose restart` keeps the old settings.

If you use your own `docker-compose.yaml`, make sure that it passes `PDS_SPACES_ENABLED` and `PDS_SPACES_LOG_DAYS` on to the container like [the one here](docker-compose.yaml) does. Otherwise they have no effect. The PDS logs whether spaces are on when it starts.

The PDS can't do this for `did:web` accounts. Their owners have to add the key themselves, and find it at `/account/identity`. For older accounts, it's there once they've used a space, or after you've run `pegasus kem-keys generate`.

#### Moving accounts

The page at `/account/migrate` also moves an account's spaces here from its old PDS. They stay behind if the account is moved with another tool that doesn't support them. `PDS_MAX_REPO_IMPORT_SIZE` also limits how large what an account has in one space can be, and there has to be enough free disk space for a copy of that.

The old PDS keeps its copy until the account is deleted there. If it's the reference PDS (as of version 0.7.3), it also doesn't tell this PDS until then when its other accounts write in a space that was moved here.

#### Turning spaces off

With `PDS_SPACES_ENABLED=false`, nobody can use or read spaces on this PDS, and the page at `/account/migrate` doesn't move them. Nothing is deleted, and it's all back when you turn them on again. Other servers only try for a while to tell this one about changes, which is a day for pegasus, and once for the reference PDS (as of version 0.7.3). So if someone with an account elsewhere wrote in a space of an account here in the meantime, apps may only find out when that person writes in it again.

## libraries

This repo contains several libraries in addition to the `pegasus` PDS. Each library has its own README with detailed documentation.

### <a id="ipld"></a>[ipld](ipld/README.md)

A mostly [DASL-compliant](https://dasl.ing/) implementation of [CIDs](https://dasl.ing/cid.html), [CAR](https://dasl.ing/car.html), and [DAG-CBOR](https://dasl.ing/drisl.html).

Provides content addressing primitives for IPLD: Content Identifiers (CIDs), Content Addressable aRchives (CAR), and deterministic CBOR encoding.

### <a id="kleidos"></a>[kleidos](kleidos/README.md)

An atproto-valid interface for secp256k1 and secp256r1 key management, signing/verifying, and encoding/decoding.

Handles cryptographic operations for both K-256 and P-256 elliptic curves with multikey encoding and did:ket generation.

### <a id="mist"></a>[mist](mist/README.md)

A [Merkle Search Tree](https://atproto.com/specs/repository#mst-structure) implementation for data repository purposes with a swappable storage backend.

### <a id="hermes"></a>[hermes](hermes/README.md)

An XRPC client for atproto with three components:

- **hermes** - Core XRPC client library
- **hermes_ppx** - PPX extension for ergonomic API calls
- **hermes-cli** - CLI to generate OCaml types from atproto lexicons

### <a id="frontend"></a>[frontend](frontend/README.md)

The PDS frontend, containing the admin dashboard and account page.

### <a id="pegasus-library"></a>[pegasus](pegasus/README.md)

The PDS implementation.

## development

To start developing, you'll need:

- [`opam`](https://opam.ocaml.org/doc/Install.html), the OCaml Package Manager
- and the following packages, or their equivalents on your operating system: `cmake git libev-dev libffi-dev libgmp-dev libssl-dev libsqlite3-dev libpcre3-dev pkg-config`

Start by running the update helper. It creates or updates the local opam switch; similar to a Python virtual environment, storing the dependencies for this project and a specific compiler version. It also installs the patched [`dune`](https://dune.build) version currently needed to build pegasus.

```
./tools/update
```

You may need to run `eval $(opam env --switch=. --set-switch)` after this if `dune` isn't available to your shell.

Set the required environment variables (see [Environment](#environment)), noting that the program won't automatically read from `.env`, then either run

```
dune exec pegasus
```

to run the program directly, or

```
dune build
```

to produce an executable that you'll likely find in `_build/default/bin`.

For development, you'll also want to run

```
dune tools exec ocamlformat
dune tools exec ocamllsp
```

to download the formatter and LSP services. You can run `dune fmt` to format the project.

The [frontend](frontend/) and [email templates](pegasus/lib/emails/) are written in [MLX](https://github.com/ocaml-mlx/mlx), a JSX-ish OCaml dialect. To format them, you'll need to `opam install ocamlformat-mlx`, then `ocamlformat-mlx -i ./{frontend,pegasus}/**/*.mlx`.
