package blog

import (
	"context"
	"time"

	"github.com/afteracademy/gomicro/blog-service/api/auth"
	"github.com/afteracademy/gomicro/blog-service/api/blog/dto"
	"github.com/afteracademy/gomicro/blog-service/api/blog/model"
	coredto "github.com/afteracademy/goserve/v2/dto"
	"github.com/afteracademy/goserve/v2/mongo"
	"github.com/afteracademy/goserve/v2/network"
	"github.com/afteracademy/goserve/v2/redis"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type Service interface {
	// Reader-facing read paths. GetCached* implement the version-fenced
	// cache with database fallback and transparent repopulation.
	GetCachedBlogById(id primitive.ObjectID) (*dto.PublicBlog, error)
	GetCachedBlogBySlug(slug string) (*dto.PublicBlog, error)
	// Database-only authoritative reads of publicly visible blogs.
	GetPublishedBlogById(id primitive.ObjectID) (*dto.PublicBlog, error)
	GetPublishedBlogBySlug(slug string) (*dto.PublicBlog, error)
	// SyncBlogCacheAfterWrite reconciles both reader cache paths after a
	// successful author/editor write (create/update/submit/withdraw/
	// deactivate/publish/unpublish), retiring the previous slug on rename.
	SyncBlogCacheAfterWrite(blogId primitive.ObjectID, oldSlug string)
	// StartCacheReconnectReconciler keeps the cache convergent across Redis
	// outages/recoveries.
	StartCacheReconnectReconciler(ctx context.Context, interval time.Duration)
	BlogSlugExists(slug string) bool
	getPublicPublishedBlog(filter bson.M) (*dto.PublicBlog, error)
	getPaginated(filter bson.M, p *coredto.Pagination, opts *options.FindOptions) ([]*dto.InfoBlog, error)
}

type service struct {
	blogQueryBuilder mongo.QueryBuilder[model.Blog]
	store            redis.Store
	authService      auth.Service
}

func NewService(db mongo.Database, store redis.Store, authService auth.Service) Service {
	return &service{
		blogQueryBuilder: mongo.NewQueryBuilder[model.Blog](db, model.CollectionName),
		store:            store,
		authService:      authService,
	}
}

func (s *service) BlogSlugExists(slug string) bool {
	filter := bson.M{"slug": slug}
	projection := bson.D{{Key: "status", Value: 1}}
	opts := options.FindOne().SetProjection(projection)
	_, err := s.blogQueryBuilder.SingleQuery().FindOne(filter, opts)
	return err == nil
}

// GetCachedBlogById serves /blog/id/:id through the fenced cache. A cache miss,
// tombstone or Redis failure transparently falls back to the authoritative
// database read; a successful DB read repopulates the cache.
func (s *service) GetCachedBlogById(id primitive.ObjectID) (*dto.PublicBlog, error) {
	if blog, ok := s.fencedLookup(keyIDPtrPrefix + id.Hex()); ok {
		return blog, nil
	}

	blog, err := s.GetPublishedBlogById(id)
	if err != nil {
		return nil, err
	}

	s.storePublicBlog(blog)
	return blog, nil
}

// GetCachedBlogBySlug serves /blog/slug/:slug with the same guarantees as the
// id path; both pointers always reference the same committed revision.
func (s *service) GetCachedBlogBySlug(slug string) (*dto.PublicBlog, error) {
	if blog, ok := s.fencedLookup(keySlugPtrPrefix+slug); ok {
		return blog, nil
	}

	blog, err := s.GetPublishedBlogBySlug(slug)
	if err != nil {
		return nil, err
	}

	s.storePublicBlog(blog)
	return blog, nil
}

func (s *service) GetPublishedBlogById(id primitive.ObjectID) (*dto.PublicBlog, error) {
	filter := bson.M{"_id": id, "published": true, "status": true}
	return s.getPublicPublishedBlog(filter)
}

func (s *service) GetPublishedBlogBySlug(slug string) (*dto.PublicBlog, error) {
	filter := bson.M{"slug": slug, "published": true, "status": true}
	return s.getPublicPublishedBlog(filter)
}

func (s *service) getPublicPublishedBlog(filter bson.M) (*dto.PublicBlog, error) {
	projection := bson.D{{Key: "draftText", Value: 0}}
	opts := options.FindOne().SetProjection(projection)
	blog, err := s.blogQueryBuilder.SingleQuery().FindOne(filter, opts)
	if err != nil {
		return nil, network.NewNotFoundError("blog not found", err)
	}

	return s.newPublicBlog(blog)
}

// newPublicBlog renders the public DTO from a committed blog document. The
// document's revision is carried on the DTO (never serialized) so cache
// entries are fenced by the exact committed version they represent.
func (s *service) newPublicBlog(blog *model.Blog) (*dto.PublicBlog, error) {
	author, err := s.authService.FindUserPublicProfile(blog.Author)
	if err != nil {
		return nil, network.NewNotFoundError("author not found", err)
	}

	publicBlog, err := dto.NewPublicBlog(blog, author)
	if err != nil {
		return nil, err
	}
	publicBlog.Revision = blog.Revision
	return publicBlog, nil
}

func (s *service) getPaginated(filter bson.M, p *coredto.Pagination, opts *options.FindOptions) ([]*dto.InfoBlog, error) {
	blogs, err := s.blogQueryBuilder.SingleQuery().FindPaginated(filter, p.Page, p.Limit, opts)
	if err != nil {
		return nil, err
	}

	dtos := make([]*dto.InfoBlog, len(blogs))

	for i, b := range blogs {
		d, err := dto.NewInfoBlog(b)
		if err != nil {
			return nil, err
		}
		dtos[i] = d
	}

	return dtos, nil
}
