package redisstore

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// The in-flight merge's claim (--inflight-merge store): one small key beside a relay entry's, held
// by the router that went to a provider for that entry while its call is out. Its value is the
// holder's name, or MergeNothingStored once the holder ended without writing the entry. Every
// claim expires on its own, so a router that dies leaves nothing to clean up.

// MergeNothingStored is the value a claim is turned into when its holder wrote no entry: a router
// that reads it neither waits for an entry nor takes the claim.
const MergeNothingStored = "-"

// ReadMergeClaim returns the claim's value, "" when there is none. It reads where entries are
// read, so a reader that sees a claim gone also sees the entry written before it went.
func (s *Store) ReadMergeClaim(ctx context.Context, key string) (string, error) {
	value, err := s.read.Get(ctx, s.key(key)).Result()
	if err == redis.Nil {
		return "", nil
	}
	return value, err
}

// claimMergeScript sets the claim when the key is free and returns the value the key holds after
// the call: the caller's own, or the one that was there. A script, as the sticky claim is
// (setStickyIfAbsentScript): two routers that read "free" in two round trips would both send.
var claimMergeScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur then
  return cur
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return ARGV[1]
`)

// ClaimMerge takes the claim for owner when the key is free, for ttl, and returns the value the
// key holds after the call: owner when the claim was taken, another router's name or
// MergeNothingStored when it was not.
func (s *Store) ClaimMerge(ctx context.Context, key, owner string, ttl time.Duration) (string, error) {
	return claimMergeScript.Run(ctx, s.write, []string{s.key(key)}, owner, max(ttl.Milliseconds(), 1)).Text()
}

// endMergeScript ends owner's claim: deleted, or turned into ARGV[2] for ARGV[3] ms when ARGV[2]
// is not empty. A key that holds anything else, another router's claim or a mark, is left alone.
// GET, SET and UNLINK are commands the store's user already runs for entries and resets.
var endMergeScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
if ARGV[2] == '' then
  redis.call('UNLINK', KEYS[1])
else
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
end
return 1
`)

// ReleaseMerge deletes owner's claim: the entry it stood for is written.
func (s *Store) ReleaseMerge(ctx context.Context, key, owner string) error {
	return endMergeScript.Run(ctx, s.write, []string{s.key(key)}, owner, "", 0).Err()
}

// MarkMergeNothingStored turns owner's claim into MergeNothingStored for ttl: the holder wrote no
// entry.
func (s *Store) MarkMergeNothingStored(ctx context.Context, key, owner string, ttl time.Duration) error {
	return endMergeScript.Run(ctx, s.write, []string{s.key(key)}, owner, MergeNothingStored, max(ttl.Milliseconds(), 1)).Err()
}
