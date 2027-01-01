# Adding the KEM key to existing accounts

[Atproto spaces](https://github.com/bluesky-social/proposals/tree/main/0016-permissioned-data) need a second key in every account's DID document: a dedicated P-256 key, published as the `#atproto_kem` verification method. The account's PDS holds the private half and uses it to prove to syncers that space data came from the account's host.

Accounts created on this version of pegasus, or migrated to it, get the key automatically. Accounts from before that have `actors.kem_key = NULL`, or a key that isn't in their document yet, and keep working as they always have. This document is about bringing them up to date. The code is in [`kem_backfill.ml`](../lib/kem_backfill.ml), and the admin's commands are in [`kem_keys.ml`](../../bin/kem_keys.ml).

An upgrade doesn't publish any keys. That happens for accounts that an admin asks for with `pegasus kem-keys publish`, and for each other account when it uses a space for the first time (`Kem_backfill.request`), unless spaces are [turned off](../../README.md#turning-spaces-off). The PLC directory shows everyone when a key was added, so if you don't want it to show when somebody started to use spaces, publish all of them before that.

## Running it

Use these in order. With Docker, put `docker compose exec pds` in front of them. The server has to be up to date and running, since it's what publishes the keys.

1. `pegasus kem-keys check` is a dry run. It looks up every account in the PLC directory and shows which ones need a key, which ones can't get one, and why. It also shows whether the directory can be used safely (see [below](#the-directory-has-to-support-if-match)). It changes nothing. Add `--operations` to see exactly what would be submitted.
2. `pegasus kem-keys generate` makes the missing keys and saves them. Nothing is published.
3. Back up `pegasus.db`, then run `pegasus kem-keys check-backup <file>` on the copy to see that every key is in it. There are two ways to make one:
   - With [S3 backups](../../README.md#s3-backups) on, wait for the next `S3 backup completed` in the server's log, and download the latest `backups/pegasus-{time}-{random}.db` from the bucket.
   - Otherwise, stop the server and copy `pegasus.db`, along with `pegasus.db-wal` if there is one, then start the server again. If `pegasus.db-wal` was copied too, it has to be next to the copy, with the same name and `-wal` at the end.
4. `pegasus kem-keys publish <account>` publishes the key of one account. Start with a throwaway account, then your own. After each of these steps, check that the accounts still resolve, can post, and appear on the firehose.
5. `pegasus kem-keys publish --limit 10` does the same for up to ten accounts.
6. `pegasus kem-keys publish --all` does the rest.

Publishing asks for confirmation first, unless there's `--yes`. It can be stopped at any time with ctrl-c, and continues with the remaining accounts when it's run again. It stops by itself at the first account that the directory refuses, in case the same would happen to others, and after three accounts in a row that the directory has trouble with. If the directory had trouble with any account, it says so at the end and exits with 1. An account whose audit log can't be read is only left out.

`--limit` and `--all` leave out these accounts, and name them. Publishing one by itself goes ahead with it:

- The directory refused it before. This tries it again.
- Its document had a key before that has been removed since. The owner may have done that on purpose. This puts the key back.
- Its document has a KEM key that this server doesn't have (see [below](#after-restoring-an-older-pegasusdb)). This replaces it.

The owners of `did:web` accounts have to add the key to their document themselves. `/account/identity` shows them what to add, and `pegasus kem-keys check` shows the key too.

### After restoring an older `pegasus.db`

Accounts whose keys were made or published after the backup have another key in their document than the server has now, or the server has none for them. Apps can't verify what such an account has in spaces until that's fixed, so always run `pegasus kem-keys check` after restoring `pegasus.db`. It says that the document has a KEM key that this server doesn't have.

If there's a newer copy of the database that can still be read, use that one instead. Otherwise, run `pegasus kem-keys generate`, back up the database, and publish each of these accounts by itself. The server also logs a warning with the command when such an account uses a space.

This doesn't work if the server's rotation key isn't in the document. Then only the account's owner can replace the key, with the one that `check` shows.

## What can go wrong

Each update is a signed operation in a public, append-only log, against the identity of an account we don't own. These are the failures that the procedure is built around:

| Failure | Consequence | Prevention |
| --- | --- | --- |
| A key is published, then its private half is lost | Syncers can't verify the account's space data until the key is replaced | The key is on disk before it's published, and can be backed up before that |
| A stale read overwrites a concurrent change | A handle, rotation key or PDS change is undone | The operation is made from the latest one, names it as `prev`, and is submitted with `If-Match`. Nothing is submitted to a directory that doesn't support that |
| A key comes back after its owner removed it | We overrule an account's owner | The directory's log shows that the document had the key before. That also counts if it was another key, since ours can be new after a backup was restored. Only an admin can put it back, for one account at a time, and it's submitted once |
| Another field changes by accident | The account could lose its handle, repo or recovery key | Every field is copied, and the result is compared with the original before it's submitted |
| Another server's key is replaced | That server's space data can't be verified | The document has to name our signing key, rotation key and address, so the key can only be an older one of ours, or a mistake. Only an admin can replace it, for one account at a time, and it's submitted once |
| We update an account that has moved away | We interfere with another host's account | The document has to name our signing key, rotation key and address |
| An account's owner is changing or moving their identity | The operation they were given is refused | The account is left alone while they have a code for an operation, and for an hour after they got one |
| Two updates, or a restart, race | Duplicate operations, or two different keys | A key is only saved where there was none. One update per account at a time, and one published key at a time |
| Many keys at once | The PLC directory is overloaded or rate limits us | One account at a time with a second in between, and a pause for all of them if the directory has trouble with several |

## How it works

### Generating keys

A key is only ever saved where `kem_key` is `NULL`, and what's published is whatever is in the database at that time. This includes deactivated and `did:web` accounts, and involves no network requests.

It has one visible effect: `getRecommendedDidCredentials` starts returning the key, so an account owner who submits the recommended credentials publishes it themselves. That's safe, because the key is already stored.

The database runs in WAL mode with `synchronous = NORMAL`, so a power cut can undo a transaction that was already committed. Keys are therefore saved with `synchronous = FULL`. `kem-keys generate` also moves everything from the WAL to `pegasus.db` itself, so that a copy of only that file has the keys.

### Publishing keys

Requests go in the `kem_publication` table, which has one row for each account that a key was asked for: its state, what went wrong, the number of attempts and when to try again. The running server handles them one at a time. Other processes, such as `pegasus kem-keys`, only add requests and watch what becomes of them. They can't announce identity changes, because the firehose's recent events and the DID document cache are in the server's memory.

For each account, the server:

1. Reads the latest operation that wasn't nullified, and its CID, from the PLC directory, never from the DID document cache. The operation is refused if its CID doesn't match its contents, or if it has anything in it that we don't know, since that would be lost.
2. Stops unless the key can be added, going by the table below.
3. Copies the operation, puts our key in `verificationMethods`, sets `prev`, and signs it with the PDS rotation key. Nothing else may differ.
4. Asks the directory for the latest operation again. If that has changed, it starts over. If the directory doesn't show that it supports `If-Match`, it stops.
5. Records on disk that it's about to submit something, and submits the operation with the CID of the latest one in `If-Match`.
6. Reads the directory again to confirm that it lists our key.
7. Evicts the DID from the document cache, and sequences an `#identity` event so that relays and apps refresh the document.
8. Records the account as published.

| State | Test | Action |
| --- | --- | --- |
| Published | The document lists our key | Go to step 7 if an earlier attempt may have submitted it without getting that far, otherwise to step 8 |
| Ready | `did:plc`, names our signing key and address, includes our rotation key, no KEM key | Continue |
| Moved | The document names another signing key or server | Skip |
| No rotation key | Our rotation key isn't listed | Skip. The owner has to publish the key, or replace the one that's there |
| Foreign key | The document lists a KEM key that isn't ours | Skip, unless an admin publishes this account by itself |
| Removed | An earlier operation has our key, or any KEM key since the account came to this server, but the latest one has none | Skip, unless an admin publishes this account by itself |
| Tombstoned | The latest operation is a tombstone | Skip |
| Unregistered | The directory doesn't know the DID | Skip |
| `did:web` | Not in the PLC directory | Skip, unless its document lists our key |
| Deactivated | `deactivated_at` is set | Skip, since the account may be in the middle of a migration |
| Changing | The owner has asked for a code to sign an operation with, or was given one in the last hour | Skip |

An account that was skipped is looked at again when its key is next asked for. For the use of a space, that's at most once an hour.

Whatever interrupts this, starting over is safe, because every step can be repeated. The result is one key and one operation. The `#identity` event can be sent twice if the server stops right after the first one, which is harmless. If it isn't clear whether an operation was accepted, for example after a timeout, the answer is in the directory: the next attempt reads it before doing anything else. If the directory doesn't answer, answers with a 429 or has an error of its own, the account waits for a minute, then for two, and so on up to an hour. If the same happens to the next account, all of them wait for a minute, then for two, and so on up to five minutes. After that, the accounts with the fewest attempts go first, so one that keeps failing doesn't hold up the others. An operation that the directory refuses isn't tried again by itself.

Handle changes and operations that owners submit take the same lock on the account, so the server never makes two operations from the same one. Handle changes and the identity page also use `If-Match`, so they keep a change that the owner submits to the directory at the same time.

### The directory has to support `If-Match`

If an operation follows an older one than the latest, and is signed by a rotation key with higher priority than the newer one's, the directory accepts it and *nullifies* the newer one. That's meant for recovering an account, but it could also undo a change that an account's owner makes while we add the key. With `If-Match`, the directory refuses the operation instead.

It has only supported that since November 2026, and older versions ignore the header without saying so. The same version started to send the latest operation's CID as the `ETag` of `/log/last`, so step 4 relies on that. If it's missing or something else, nothing is submitted, and the server looks again later.

## Undoing it

An unused KEM key is harmless, so the usual response to a problem is to stop. To remove a published key, submit another operation without it. Keep the private key regardless, since syncers may have the old document cached. `validate_kem_key` refuses such an operation through the ordinary endpoints, so removal needs its own admin path, which doesn't exist yet.

If an operation damages an identity, a higher-priority rotation key can replace it within the PLC directory's 72 hour recovery window. Most accounts here list the PDS key first and have no other, in which case the only fix is a new operation restoring the previous values. That is why step 3 compares every field.

## Testing changes to it

Use a local PLC directory, never the real one. `pegasus/test/test_kem_backfill.ml` has a small stand-in for it, and covers every state above, being interrupted at each step, answers that get lost, and changes at the worst moment. The [real directory server](https://github.com/did-method-plc/did-method-plc) can be run locally too.
