package gql

import (
	"context"
	"errors"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"github.com/tengen-io/server/repository"
	"log"
)

type Resolver struct {
	repo *repository.Repository
	auth auth
}

func (r *Resolver) Mutation() MutationResolver {
	return &mutationResolver{r}
}
func (r *Resolver) Query() QueryResolver {
	return &queryResolver{r}
}
func (r *Resolver) Game() GameResolver {
	return &gameResolver{r}
}
func (r *Resolver) Subscription() SubscriptionResolver {
	return &subscriptionResolver{r}
}

type gameResolver struct{ *Resolver }

func (r *gameResolver) Users(ctx context.Context, obj *models.Game) ([]models.GameUserEdge, error) {
	return r.repo.GetUsersForGame(obj.Id)
}

type mutationResolver struct{ *Resolver }

func (m mutationResolver) CreateMatchmakingRequest(ctx context.Context, input models.CreateMatchmakingRequestInput) (*models.CreateMatchmakingRequestPayload, error) {
	identity, ok := ctx.Value(IdentityContextKey).(models.Identity)
	if !ok {
		return nil, errors.New("invalid user")
	}

	if input.Delta < 0 {
		return nil, errors.New("rank delta must be non-negative")
	}
	rank := repository.DefaultRank
	if input.Rank != nil {
		if *input.Rank < 0 {
			return nil, errors.New("rank must be non-negative")
		}
		rank = *input.Rank
	}

	// Idempotent submit: the repository upsert returns the existing active
	// request when the player is already queued instead of inserting a
	// duplicate. The unique (user_id) constraint is the database-level
	// guarantee; the ON CONFLICT path makes concurrent duplicate submits
	// converge on the same row.
	var rv models.CreateMatchmakingRequestPayload
	err := m.repo.WithTx(func(r *repository.Repository) error {
		req, _, err := r.CreateMatchmakingRequest(identity.User, rank, input.Delta)
		if err != nil {
			log.Println("unable to create mm request", err)
			return err
		}
		rv.Request = req
		return nil
	})

	if err != nil {
		log.Println("unable to commit mm txn", err)
		return nil, err
	}

	return &rv, nil
}

func (m mutationResolver) CancelMatchmakingRequest(ctx context.Context) (*models.CancelMatchmakingRequestPayload, error) {
	identity, ok := ctx.Value(IdentityContextKey).(models.Identity)
	if !ok {
		return nil, errors.New("invalid user")
	}

	// Cancellation deletes the active queue row. Any scan that has already
	// locked the row will either commit first (then the delete affects zero
	// rows and the player is already matched, which is reported as not
	// waiting) or block on the lock until the pairing transaction rolls
	// back/commits; after a successful cancel no scan can pair the user.
	req, found, err := m.repo.CancelMatchmakingRequestForUser(identity.User.Id)
	if err != nil {
		log.Println("unable to cancel mm request", err)
		return nil, err
	}
	if !found {
		return nil, errors.New("no active matchmaking request for this user")
	}

	return &models.CancelMatchmakingRequestPayload{Request: req}, nil
}

type queryResolver struct{ *Resolver }

func (r *queryResolver) User(ctx context.Context, id *string, name *string) (*models.User, error) {
	if id != nil {
		user, err := r.repo.GetUserById(*id)
		if err != nil {
			return nil, err
		}

		return user, nil
	}

	panic("not implemented")
}

func (r *queryResolver) Users(ctx context.Context, ids []string, names []string) ([]*models.User, error) {
	panic("not implemented")
}

func (r *queryResolver) Viewer(ctx context.Context) (*models.Identity, error) {
	identity, ok := ctx.Value(IdentityContextKey).(models.Identity)
	if !ok {
		// TODO(eac): this is asserted already by @hasAuth. Should I just ignore the error?
		return nil, errors.New("invalid user")
	}

	return &identity, nil
}

func (r *queryResolver) Game(ctx context.Context, id *string) (*models.Game, error) {
	if id != nil {
		game, err := r.repo.GetGameById(*id)
		if err != nil {
			return nil, err
		}

		return game, nil
	}

	panic("not implemented")
}

func (r *queryResolver) Games(ctx context.Context, ids []string, states []models.GameState) ([]*models.Game, error) {
	if len(ids) > 0 && len(states) > 0 {
		return nil, errors.New("arguments are mutually exclusive")
	}

	if len(ids) > 0 {
		return r.repo.GetGamesByIds(ids)
	}

	if len(states) > 0 {
		return r.repo.GetGamesByState(states)
	}

	panic("not implemented")
}

func (r *queryResolver) MatchmakingRequests(ctx context.Context) ([]models.MatchmakingRequest, error) {
	id, err := r.auth.authForContext(ctx)
	if err != nil {
		return nil, err
	}

	requests, err := r.repo.GetMatchmakingRequestsForUser(id.User)
	if err != nil {
		return nil, err
	}

	return requests, nil
}

type subscriptionResolver struct{ *Resolver }

func (r *subscriptionResolver) MatchmakingRequestCompletions(ctx context.Context) (<-chan *models.MatchmakingRequestCompletionPayload, error) {
	id, err := r.auth.authForContext(ctx)
	if err != nil {
		return nil, err
	}

	rv := make(chan *models.MatchmakingRequestCompletionPayload, 5)
	c := r.repo.Subscribe(pubsub.MkTopic(pubsub.TopicCategoryMatchmakeRequests, id.User.Id))

	go func() {
		for event := range c {
			gameId, ok := event.Payload["game"].(string)
			if !ok {
				// TODO: log
				return
			}
			game, err := r.repo.GetGameById(gameId)

			if err != nil {
				// TODO: log
				return
			}

			payload := &models.MatchmakingRequestCompletionPayload{
				Game: *game,
			}

			rv <- payload
		}
	}()

	return rv, nil
}
