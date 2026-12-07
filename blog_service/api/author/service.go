package author

import (
	"time"

	"github.com/afteracademy/gomicro/blog-service/api/auth/message"
	"github.com/afteracademy/gomicro/blog-service/api/author/dto"
	"github.com/afteracademy/gomicro/blog-service/api/blog"
	blogDto "github.com/afteracademy/gomicro/blog-service/api/blog/dto"
	"github.com/afteracademy/gomicro/blog-service/api/blog/model"
	"github.com/afteracademy/gomicro/blog-service/utils"
	coredto "github.com/afteracademy/goserve/v2/dto"
	"github.com/afteracademy/goserve/v2/mongo"
	"github.com/afteracademy/goserve/v2/network"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type Service interface {
	CreateBlog(createBlogDto *dto.CreateBlog, author *message.User) (*dto.PrivateBlog, error)
	UpdateBlog(updateBlogDto *dto.UpdateBlog, author *message.User) (*dto.PrivateBlog, error)
	DeactivateBlog(blogId primitive.ObjectID, author *message.User) error
	BlogSubmission(blogId primitive.ObjectID, author *message.User, submit bool) error
	GetBlogById(id primitive.ObjectID, author *message.User) (*dto.PrivateBlog, error)
	GetPaginatedDrafts(author *message.User, p *coredto.Pagination) ([]*blogDto.InfoBlog, error)
	GetPaginatedPublished(author *message.User, p *coredto.Pagination) ([]*blogDto.InfoBlog, error)
	GetPaginatedSubmitted(author *message.User, p *coredto.Pagination) ([]*blogDto.InfoBlog, error)
	getPaginated(filter bson.M, p *coredto.Pagination, opts *options.FindOptions) ([]*blogDto.InfoBlog, error)
}

type service struct {
	blogQueryBuilder mongo.QueryBuilder[model.Blog]
	blogService      blog.Service
}

func NewService(db mongo.Database, blogService blog.Service) Service {
	return &service{
		blogQueryBuilder: mongo.NewQueryBuilder[model.Blog](db, model.CollectionName),
		blogService:      blogService,
	}
}

func (s *service) CreateBlog(b *dto.CreateBlog, author *message.User) (*dto.PrivateBlog, error) {
	b.Slug = utils.FormatEndpoint(b.Slug)

	exists := s.blogService.BlogSlugExists(b.Slug)
	if exists {
		return nil, network.NewBadRequestError("Blog with slug: "+b.Slug+" already exists", nil)
	}

	blog, err := model.NewBlog(b.Slug, b.Title, b.Description, b.DraftText, b.Tags, author)
	if err != nil {
		return nil, err
	}

	created, err := s.blogQueryBuilder.SingleQuery().InsertAndRetrieveOne(blog)
	if err != nil {
		return nil, err
	}

	// A new blog is a draft and therefore not reader-visible, but reconcile
	// the cache anyway so any key tied to the new id/slug starts from the
	// committed revision instead of an unrelated stale entry.
	s.blogService.SyncBlogCacheAfterWrite(created.ID, "")

	return dto.NewPrivateBlog(created, author)
}

func (s *service) UpdateBlog(b *dto.UpdateBlog, author *message.User) (*dto.PrivateBlog, error) {
	filter := bson.M{"_id": b.ID, "author": author.ID, "status": true}
	blog, err := s.blogQueryBuilder.SingleQuery().FindOne(filter, nil)
	if err != nil {
		return nil, network.NewNotFoundError("Blog with id: "+b.ID.Hex()+" does not exists", nil)
	}

	updates := bson.M{}

	if b.Slug != nil {
		slug := utils.FormatEndpoint(*b.Slug)
		if slug != blog.Slug {
			exists := s.blogService.BlogSlugExists(slug)
			if exists {
				return nil, network.NewBadRequestError("Blog with slug: "+slug+" already exists", nil)
			}
			updates["slug"] = slug
		}
	}

	if b.Title != nil {
		updates["title"] = *b.Title
	}

	if b.Description != nil {
		updates["description"] = *b.Description
	}

	if b.DraftText != nil {
		updates["draftText"] = *b.DraftText
	}

	if b.Tags != nil {
		updates["tags"] = *b.Tags
	}

	if b.ImgURL != nil {
		updates["imgUrl"] = *b.ImgURL
	}

	updates["updatedBy"] = author.ID
	updates["updatedAt"] = time.Now()

	// revision is fenced into the reader cache; increment it atomically with
	// the content change so every committed version has a unique token.
	update := bson.M{
		"$set": bson.M(updates),
		"$inc": bson.M{"revision": 1},
	}
	_, err = s.blogQueryBuilder.SingleQuery().UpdateOne(filter, update)
	if err != nil {
		return nil, err
	}

	// Reconcile both reader cache paths to the committed document. Pass the
	// pre-update slug so a renamed slug's old pointer is retired as well.
	s.blogService.SyncBlogCacheAfterWrite(blog.ID, blog.Slug)

	return s.GetBlogById(blog.ID, author)
}

func (s *service) DeactivateBlog(blogId primitive.ObjectID, author *message.User) error {
	filter := bson.M{"_id": blogId, "author": author.ID, "status": true}
	update := bson.M{
		"$set": bson.M{"status": false, "updatedBy": author.ID, "updatedAt": time.Now()},
		"$inc": bson.M{"revision": 1},
	}
	result, err := s.blogQueryBuilder.SingleQuery().UpdateOne(filter, update)
	if err != nil {
		return err
	}

	if result.MatchedCount == 0 {
		return network.NewNotFoundError("blog not found", nil)
	}

	// status=false makes the blog invisible on both reader paths; fence the
	// id and slug pointers as tombstones and purge legacy cache keys.
	s.blogService.SyncBlogCacheAfterWrite(blogId, "")

	return nil
}

func (s *service) BlogSubmission(blogId primitive.ObjectID, author *message.User, submit bool) error {
	filter := bson.M{"_id": blogId, "author": author.ID, "status": true}
	// Submit moves the blog out of the drafts list into the submitted list;
	// withdraw moves it back. Keeping the two flags coherent makes the
	// author-facing list queries reflect the operation just performed.
	update := bson.M{
		"$set": bson.M{
			"submitted": submit,
			"drafted":   !submit,
			"updatedBy": author.ID,
			"updatedAt": time.Now(),
		},
		"$inc": bson.M{"revision": 1},
	}
	result, err := s.blogQueryBuilder.SingleQuery().UpdateOne(filter, update)
	if err != nil {
		return err
	}

	if result.MatchedCount == 0 {
		return network.NewNotFoundError("blog not found", nil)
	}

	// Submission state changes must be visible immediately on every reader
	// path: reconcile the cache to the committed revision (tombstone/fence
	// when the document is not publicly readable).
	s.blogService.SyncBlogCacheAfterWrite(blogId, "")

	return nil
}

func (s *service) GetBlogById(id primitive.ObjectID, author *message.User) (*dto.PrivateBlog, error) {
	filter := bson.M{"_id": id, "author": author.ID, "status": true}

	blog, err := s.blogQueryBuilder.SingleQuery().FindOne(filter, nil)
	if err != nil {
		return nil, err
	}

	return dto.NewPrivateBlog(blog, author)
}

func (s *service) GetPaginatedDrafts(author *message.User, p *coredto.Pagination) ([]*blogDto.InfoBlog, error) {
	filter := bson.M{"author": author.ID, "status": true, "drafted": true}
	return s.getPaginated(filter, p, nil)
}

func (s *service) GetPaginatedPublished(author *message.User, p *coredto.Pagination) ([]*blogDto.InfoBlog, error) {
	filter := bson.M{"author": author.ID, "status": true, "published": true}
	return s.getPaginated(filter, p, nil)
}

func (s *service) GetPaginatedSubmitted(author *message.User, p *coredto.Pagination) ([]*blogDto.InfoBlog, error) {
	filter := bson.M{"author": author.ID, "status": true, "submitted": true}
	return s.getPaginated(filter, p, nil)
}

func (s *service) getPaginated(filter bson.M, p *coredto.Pagination, opts *options.FindOptions) ([]*blogDto.InfoBlog, error) {
	blogs, err := s.blogQueryBuilder.SingleQuery().FindPaginated(filter, p.Page, p.Limit, opts)
	if err != nil {
		return nil, err
	}

	dtos := make([]*blogDto.InfoBlog, len(blogs))

	for i, b := range blogs {
		d, err := blogDto.NewInfoBlog(b)
		if err != nil {
			return nil, err
		}
		dtos[i] = d
	}

	return dtos, nil
}
