package blog

import (
	"context"
	"encoding/json"
	"log"
	"strconv"
	"time"

	"github.com/afteracademy/gomicro/blog-service/api/blog/dto"
	"github.com/afteracademy/gomicro/blog-service/api/blog/model"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Read-cache consistency protocol
// --------------------------------
//
// The reader endpoints (/blog/id/:id, /blog/slug/:slug) are cache-aside.
// Historically each path stored a full PublicBlog JSON under a fixed key
// ("blog_<id>", "blog_<slug>") and write operations never invalidated them, so
// updates, slug renames and status changes left stale entries alive for the
// whole TTL; a renamed slug kept serving the old article from the old key and
// the id/slug keys could present different versions.
//
// The protocol below removes that class of bugs:
//
//   - Every committed blog document carries a monotonic Revision that is
//     incremented atomically with each write (in the same Mongo update).
//   - The rendered PublicBlog for a given revision is stored under an
//     immutable, versioned key:  blog:data:<id>:<rev>.
//   - Two pointer keys name the current committed version for each read path:
//     blog:id:<id>      -> "<L|T><id>:<rev>"
//     blog:slug:<slug>  -> "<L|T><id>:<rev>"
//     L = the revision is publicly readable (published && status)
//     T = tombstone (the newest revision is not publicly readable)
//   - Pointers are advanced with an atomic max-revision Lua script. A cache
//     fill driven by a concurrent reader that observed an older revision can
//     therefore never regress a pointer that a later write already advanced.
//   - After every successful write the writer calls
//     SyncBlogCacheAfterWrite, which re-reads the committed document and
//     reconciles BOTH path pointers (including the previous slug on rename)
//     to the committed revision, writes the immutable payload when public and
//     removes the legacy fixed keys.
//   - Every Redis operation is best-effort and failures fall back to the
//     database. Pointer keys carry a short TTL as a backstop so a failed
//     invalidation can never leave a permanent dirty cache. A connectivity
//     watcher flushes the cache DB on a Redis down->up transition so recovery
//     is immediate rather than waiting for TTL.

const (
	// pointerTTL bounds how long a pointer may survive without a write
	// reconciliation; it is the final backstop against a failed invalidation.
	pointerTTL = 60 * time.Second
	// dataTTL reclaims immutable versioned payloads. It is intentionally longer
	// than pointerTTL because payloads are content-addressed by revision.
	dataTTL = 10 * time.Minute

	cacheOpTimeout = 3 * time.Second
	syncOpTimeout  = 5 * time.Second

	// Key prefixes for the fenced protocol.
	keyDataPrefix    = "blog:data:"
	keyIDPtrPrefix   = "blog:id:"
	keySlugPtrPrefix = "blog:slug:"
	keyLegacyPrefix  = "blog_" // legacy keys: blog_<idHex> and blog_<slug>

	tokenLive      byte = 'L'
	tokenTombstone byte = 'T'
)

// advancePointerScript atomically sets KEYS[1] to ARGV[1] (a pointer token)
// only when its encoded revision is >= the revision currently stored. This
// makes cache fills from stale reads unable to regress a newer pointer.
var advancePointerScript = `
local cur = redis.call('GET', KEYS[1])
local curRev = -1
if cur ~= false and cur ~= nil then
  local m = string.match(cur, ':(%d+)$')
  if m then
    curRev = tonumber(m)
  end
end
local candRev = tonumber(ARGV[2])
if candRev >= curRev then
  redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[3]))
  return 1
end
return 0
`

func liveToken(id primitive.ObjectID, rev int64) string {
	return string(tokenLive) + id.Hex() + ":" + strconv.FormatInt(rev, 10)
}

func tombstoneToken(id primitive.ObjectID, rev int64) string {
	return string(tokenTombstone) + id.Hex() + ":" + strconv.FormatInt(rev, 10)
}

// parsePointerToken decodes a pointer token. It returns the kind, the blog id
// hex and the revision.
func parsePointerToken(token string) (kind byte, idHex string, rev int64, ok bool) {
	if len(token) < 27 { // kind + 24 hex id + ":" + at least one rev digit
		return 0, "", 0, false
	}
	kind = token[0]
	if kind != tokenLive && kind != tokenTombstone {
		return 0, "", 0, false
	}
	colon := -1
	for i := len(token) - 1; i >= 1; i-- {
		if token[i] == ':' {
			colon = i
			break
		}
	}
	if colon != 25 { // kind(1) + ObjectID hex(24) == 25
		return 0, "", 0, false
	}
	idHex = token[1:25]
	if _, err := primitive.ObjectIDFromHex(idHex); err != nil {
		return 0, "", 0, false
	}
	rev, err := strconv.ParseInt(token[colon+1:], 10, 64)
	if err != nil || rev <= 0 {
		return 0, "", 0, false
	}
	return kind, idHex, rev, true
}

// fencedLookup performs a cache read through a pointer key.
// It returns (blog, true) only on a live, complete cache hit. Every other case
// (missing key, Redis error, tombstone, evicted payload, corrupt JSON) returns
// (nil, false) so the caller falls back to the database.
func (s *service) fencedLookup(ptrKey string) (*dto.PublicBlog, bool) {
	if s.store == nil {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), cacheOpTimeout)
	defer cancel()

	client := s.store.GetInstance()
	ptr, err := client.Get(ctx, ptrKey).Result()
	if err != nil {
		return nil, false // cache miss or Redis unavailable -> database fallback
	}

	kind, idHex, rev, ok := parsePointerToken(ptr)
	if !ok || kind != tokenLive {
		return nil, false // tombstone or unrecognized token -> database is authoritative
	}

	dataKey := keyDataPrefix + idHex + ":" + strconv.FormatInt(rev, 10)
	raw, err := client.Get(ctx, dataKey).Bytes()
	if err != nil {
		return nil, false // payload evicted/lost -> database rebuilds it
	}

	var blog dto.PublicBlog
	if err := json.Unmarshal(raw, &blog); err != nil {
		return nil, false
	}
	return &blog, true
}

// storePublicBlog writes the immutable payload and advances both path pointers
// to the revision of the blog that was loaded from the database. It is used by
// read-through repopulation and is best-effort: any failure is logged and the
// next read simply falls back to the database again.
func (s *service) storePublicBlog(blog *dto.PublicBlog) {
	if s.store == nil || blog == nil || blog.Revision <= 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), syncOpTimeout)
	defer cancel()

	raw, err := json.Marshal(blog)
	if err != nil {
		return
	}

	client := s.store.GetInstance()
	dataKey := keyDataPrefix + blog.ID.Hex() + ":" + strconv.FormatInt(blog.Revision, 10)
	if err := client.Set(ctx, dataKey, raw, dataTTL).Err(); err != nil {
		log.Printf("[blog-cache] failed to store payload %s: %v", dataKey, err)
		return
	}

	token := liveToken(blog.ID, blog.Revision)
	s.advancePointer(ctx, keyIDPtrPrefix+blog.ID.Hex(), token, blog.Revision)
	s.advancePointer(ctx, keySlugPtrPrefix+blog.Slug, token, blog.Revision)
}

// advancePointer runs the atomic max-revision pointer update.
func (s *service) advancePointer(ctx context.Context, ptrKey, token string, rev int64) {
	if s.store == nil {
		return
	}
	if err := s.advancePointerErr(ctx, ptrKey, token, rev); err != nil {
		log.Printf("[blog-cache] failed to advance pointer %s -> %s: %v", ptrKey, token, err)
	}
}

func (s *service) advancePointerErr(ctx context.Context, ptrKey, token string, rev int64) error {
	return s.store.GetInstance().Eval(
		ctx,
		advancePointerScript,
		[]string{ptrKey},
		token,
		strconv.FormatInt(rev, 10),
		strconv.Itoa(int(pointerTTL.Seconds())),
	).Err()
}

// SyncBlogCacheAfterWrite reconciles the reader cache after a blog write has
// committed to MongoDB. It is the single invalidation entry point for all
// author/editor mutations. oldSlug must be the slug the blog had BEFORE a slug
// change (pass "" when the slug did not change); the previous slug pointer is
// fenced as a tombstone so the old read path can never serve the renamed blog.
//
// The method never returns an error to the caller: the database write is the
// source of truth and has already committed. Cache reconciliation is retried
// and its residual failure modes are bounded by pointerTTL / handled by the
// Redis reconnect flush watcher.
func (s *service) SyncBlogCacheAfterWrite(id primitive.ObjectID, oldSlug string) {
	if s.store == nil {
		return
	}

	// Re-read the committed document so the fence always matches database truth,
	// including the freshly incremented revision and the final slug/status.
	doc, err := s.blogQueryBuilder.SingleQuery().FindOne(bson.M{"_id": id}, nil)
	if err != nil || doc == nil {
		log.Printf("[blog-cache] post-write reload failed for blog %s: %v; cache left to TTL backstop", id.Hex(), err)
		return
	}

	rev := doc.Revision
	if rev <= 0 {
		// Defensive: documents created before revision tracking would still be
		// served correctly through database fallback; use a positive fence.
		rev = 1
	}

	var payload []byte
	public := doc.Published && doc.Status
	if public {
		publicBlog, perr := s.newPublicBlog(doc)
		if perr != nil {
			log.Printf("[blog-cache] cannot render public payload for blog %s: %v; pointers will be rebuilt on read", id.Hex(), perr)
		} else {
			publicBlog.Revision = rev
			payload, err = json.Marshal(publicBlog)
			if err != nil {
				log.Printf("[blog-cache] marshal public payload for blog %s: %v", id.Hex(), err)
				payload = nil
			}
		}
	}

	// Retry the whole reconciliation: every operation is idempotent
	// (immutable SET, max-fence pointer advance, DEL).
	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			time.Sleep(time.Duration(attempt-1) * 80 * time.Millisecond)
		}
		if lastErr = s.applyCacheFence(doc, rev, oldSlug, public, payload); lastErr == nil {
			return
		}
		log.Printf("[blog-cache] reconciliation attempt %d/3 for blog %s failed: %v", attempt, id.Hex(), lastErr)
	}
	log.Printf("[blog-cache] cache reconciliation for blog %s failed after retries: %v; stale pointers are bounded by %s", id.Hex(), lastErr, pointerTTL)
}

// applyCacheFence performs the concrete Redis reconciliation for one revision.
func (s *service) applyCacheFence(doc *model.Blog, rev int64, oldSlug string, public bool, payload []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), syncOpTimeout)
	defer cancel()

	client := s.store.GetInstance()
	idHex := doc.ID.Hex()

	// 1) Remove the legacy fixed keys written by older versions of the service.
	legacyKeys := []string{keyLegacyPrefix + idHex, keyLegacyPrefix + doc.Slug}
	if oldSlug != "" && oldSlug != doc.Slug {
		legacyKeys = append(legacyKeys, keyLegacyPrefix+oldSlug)
	}
	if err := client.Del(ctx, legacyKeys...).Err(); err != nil {
		// Deleting legacy keys is hygiene; the fenced protocol never reads them.
		log.Printf("[blog-cache] legacy key cleanup failed for blog %s: %v", idHex, err)
	}

	// 2) Write the immutable versioned payload for a publicly visible revision.
	if public && payload != nil {
		dataKey := keyDataPrefix + idHex + ":" + strconv.FormatInt(rev, 10)
		if err := client.Set(ctx, dataKey, payload, dataTTL).Err(); err != nil {
			return err
		}
	}

	// 3) Advance every relevant pointer to the committed revision.
	token := tombstoneToken(doc.ID, rev)
	if public {
		token = liveToken(doc.ID, rev)
	}

	if err := s.advancePointerErr(ctx, keyIDPtrPrefix+idHex, token, rev); err != nil {
		return err
	}
	if err := s.advancePointerErr(ctx, keySlugPtrPrefix+doc.Slug, token, rev); err != nil {
		return err
	}

	// 4) A renamed slug must retire the OLD slug path with a tombstone at the
	//    new revision (max-fence prevents stale fills from resurrecting it).
	if oldSlug != "" && oldSlug != doc.Slug {
		if err := s.advancePointerErr(ctx, keySlugPtrPrefix+oldSlug, tombstoneToken(doc.ID, rev), rev); err != nil {
			return err
		}
	}

	return nil
}

// StartCacheReconnectReconciler watches Redis connectivity and flushes the
// blog cache database on a down->up transition. The cache is purely derivative
// data; after an outage during which invalidations may have been lost, dropping
// it forces every read to rebuild from MongoDB, giving immediate convergence
// once Redis recovers instead of waiting for TTL.
func (s *service) StartCacheReconnectReconciler(ctx context.Context, interval time.Duration) {
	if s.store == nil {
		return
	}
	if interval <= 0 {
		interval = time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		wasUp := s.redisPingOK(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				up := s.redisPingOK(ctx)
				if !wasUp && up {
					log.Printf("[blog-cache] Redis reconnected; flushing blog cache DB to reconcile missed invalidations")
					flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					err := s.store.GetInstance().FlushDB(flushCtx).Err()
					cancel()
					if err != nil {
						log.Printf("[blog-cache] post-reconnect FLUSHDB failed: %v", err)
					}
				}
				wasUp = up
			}
		}
	}()
}

func (s *service) redisPingOK(parent context.Context) bool {
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	return s.store.GetInstance().Ping(ctx).Err() == nil
}
