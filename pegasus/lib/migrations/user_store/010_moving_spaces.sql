-- the spaces that an account which is moving here has on the server that it's leaving, and
-- which of them have been copied. they're only here until the account has moved, except for
-- the ones that there's still something to say about
CREATE TABLE IF NOT EXISTS moving_space (
  uri TEXT NOT NULL PRIMARY KEY,
  -- which move this is about, since an account can move away and back
  move TEXT NOT NULL,
  -- how it was when the other server last listed it. repo is the state of the account's own
  -- repo in it, and space_rev is only known for the account's own spaces
  listed_at INTEGER NOT NULL,
  repo TEXT NOT NULL,
  space_rev TEXT,
  -- the same for what was copied, and the hashes of the archive with everything about the
  -- space that isn't in a repo, and of only its policy and members. none if that hasn't been
  -- copied, or was replaced since
  copied_repo TEXT,
  copied_space_rev TEXT,
  copied_meta TEXT,
  copied_rules TEXT,
  -- the rev that the space got here by that
  local_space_rev TEXT,
  -- when it was last known to be the same on both servers, or when copying it last failed. zero
  -- if neither is known
  checked_at INTEGER NOT NULL DEFAULT 0,
  -- why it couldn't be copied, as the person was told
  problem TEXT,
  -- whether they chose to go on without it
  is_accepted INTEGER NOT NULL DEFAULT 0,
  -- the account's repo in it, or its members, can be here from an earlier stay. these are the
  -- numbers of both here and on the other server, if there are so many less there that the
  -- person has to say which copy to use. choice is 'here' or 'there' once they have
  records_here INTEGER,
  records_there INTEGER,
  members_here INTEGER,
  members_there INTEGER,
  choice TEXT,
  -- whether they were asked before the move was started again, and what's here is still from
  -- the earlier stay
  must_ask INTEGER NOT NULL DEFAULT 0,
  -- for the account's own spaces once it has moved, if it isn't known that the same people have
  -- access on both servers: 'unchecked', 'changed', or 'gone' if it was deleted there
  access TEXT
) WITHOUT ROWID;
