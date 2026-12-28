# Adding the KEM key to existing accounts

Status: design only. Nothing in pegasus generates or publishes a KEM key for an existing account yet.

## Background

[Atproto spaces](https://github.com/bluesky-social/proposals/tree/main/0016-permissioned-data) need a second key in every account's DID document: a dedicated P-256 key, published as the `#atproto_kem` verification method. The account's PDS holds the private half and uses it to prove to syncers that space data came from the account's host.

Accounts created on this version of pegasus, or migrated to it, get the key automatically. That includes accounts returning to a server they once left: the migration page gives them a key if they don't have one. The key is stored in `actors.kem_key`, named in the genesis operation or in the credentials recommended during a migration, and protected by `Plc.validate_kem_key`. Other accounts that already existed have `kem_key = NULL` and behave exactly as before. This document covers how to bring them up to date.

A new account's genesis operation is submitted before its keys are saved, as has always been the case for the signing key. If the server stops in between, the DID is orphaned and its owner has to sign up again. That's acceptable for an account that doesn't exist yet, but not for one that does.

## What can go wrong

Each update is a signed operation in a public, append-only log, against the identity of an account we don't own. The design is built around these failures:

| Failure | Consequence | Prevention |
| --- | --- | --- |
| A key is published, then its private half is lost | Syncers can't verify the account's space data until the key is replaced | Commit the key to the database, make sure it's on disk, and back it up before publishing |
| A stale read overwrites a concurrent change | A handle, rotation key or PDS change is undone | Build the operation from the latest one, and name its CID as `prev` |
| Another field changes by accident | The account could lose its handle, repo or recovery key | Copy every field from the latest operation; add only `atproto_kem` |
| We update an account that has moved away | We interfere with another host's account | Check that the document still names our signing key and rotation key |
| Two workers, or a restart, race | Duplicate operations, or two different keys | Write the key only where it's `NULL`; recheck the directory before every publish |
| Every PDS updates at once | The PLC directory is overloaded or rate limits us | Random start delay, one account at a time, back off globally |

## Procedure

The backfill has two separate phases. The first is local and reversible. The second is public.

### Phase 1: generate keys

For each account without a key, generate a P-256 key and store it:

```sql
UPDATE actors SET kem_key = :key WHERE did = :did AND kem_key IS NULL
```

Then read the row back and use whatever it holds, so that a racing worker can't leave us publishing a key we didn't keep. This includes deactivated and `did:web` accounts, and involves no network requests.

Phase 1 has a visible effect: `getRecommendedDidCredentials` starts returning the key, so an account owner who submits the recommended credentials publishes it themselves. That's safe, because the key is already stored.

The database runs in WAL mode with `synchronous = NORMAL`, so a power cut can undo a transaction that was already committed. Run `PRAGMA wal_checkpoint(TRUNCATE)` after phase 1, and check that it succeeded, before relying on the keys being there. Then take a full backup of the main database, and confirm that it contains the keys.

### Phase 2: publish keys

For each active account, one at a time:

1. Read the latest non-nullified operation, and its CID, from the PLC directory. Never use the DID document cache. The oldest accounts can have a legacy `create` operation in their log, which `Plc.get_audit_log` can't parse yet. If it's their latest one, its fields have to be converted to a regular operation first.
2. Classify the account using the table below. Stop unless it is *publishable*.
3. Copy the latest operation, set `verificationMethods.atproto_kem` to our key and `prev` to its CID, and sign it with the PDS rotation key.
4. Compare the new operation with the latest one. Abort if anything differs other than `atproto_kem`, `prev` and `sig`.
5. Submit it. The directory rejects an operation whose `prev` is no longer the latest, unless it's signed by a rotation key with higher priority than the one that signed the operation it replaces. In that case it would *nullify* the newer operation, so repeat step 1 immediately before submitting and give up on any mismatch.
6. Read the directory again and confirm that it lists our key.
7. Evict the DID from `Id_resolver.Did.cache`, and sequence an `#identity` event so that relays and apps refresh the document.
8. Record the account as published.

| State | Test | Action |
| --- | --- | --- |
| Published | Document lists our key | Skip to step 7. This recovers from a crash between steps 5 and 8 |
| Publishable | `did:plc`, names our signing key, includes our rotation key, no KEM key | Continue |
| Foreign key | Document lists a KEM key that isn't ours | Don't replace it. Report it to the operator |
| Moved | Document names another signing key | Skip permanently |
| No rotation key | Our rotation key isn't listed | Skip. The owner has to publish the key |
| Tombstoned | Latest operation is a tombstone | Skip permanently |
| `did:web` | Not in the PLC directory | Skip. Show the owner the key to add |
| Deactivated | `deactivated_at` is set | Wait for activation, since the account may be mid-migration |

Progress goes in its own table, one row per account: state, attempts, last error, next attempt and published time. Every step can be repeated, so an interrupted run resumes by starting the account over.

Leave at least a second between accounts, after a random delay of up to a day. On a 429, a 5xx or a timeout, pause the whole run with exponential backoff. An uncertain result, such as a timeout after submitting, is resolved by returning to step 1, never by resubmitting.

## Operating it

Phase 2 must never start because of an upgrade. It should be an explicit admin action with these modes, used in order:

1. **Dry run** (the default). Performs steps 1 to 4 for every account, prints the state counts and the exact operations, and submits nothing.
2. **Single account.** Publishes for one named DID. Start with a throwaway account, then the operator's own.
3. **Batch.** Publishes for a limited number of accounts and stops at the first unexpected error.
4. **All.** Runs the rest, and can be paused.

After each stage, check that the affected accounts still resolve, can post, and appear on the firehose.

## Undoing it

An unused KEM key is harmless, so the usual response to a problem is to pause. To remove a published key, submit another operation without it. Keep the private key regardless, since syncers may have the old document cached. `validate_kem_key` refuses such an operation through the ordinary endpoints, so removal needs its own admin path.

If an operation damages an identity, a higher-priority rotation key can replace it within the PLC directory's 72 hour recovery window. Most accounts here list the PDS key first and have no other, in which case the only fix is a new operation restoring the previous values. That is why step 4 is a hard stop.

## Tests needed before running it

- Run against a local PLC directory, never the real one.
- Every state in the table above.
- An operation that preserves unknown verification methods, extra services and the order of rotation keys.
- A crash after each step, followed by a resumed run that ends with exactly one key and one published operation.
- A handle change that lands between reading and submitting.
- A 429, and a timeout where the operation was in fact accepted.

## Open questions

- Pegasus can't yet reserve a KEM key before an account exists (`com.atproto.server.reserveKemKey`). It isn't needed for the backfill, but outside migration tools may call it.
- How to publish the key when an account first uses a space, for accounts that a sweep missed. The same steps apply, including the checkpoint, but the user is waiting for the result.
