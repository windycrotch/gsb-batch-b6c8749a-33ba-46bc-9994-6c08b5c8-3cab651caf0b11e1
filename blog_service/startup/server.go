package startup

import (
	"context"
	"log"
	"time"

	"github.com/afteracademy/gomicro/blog-service/config"
	"github.com/afteracademy/goserve/v2/micro"
	"github.com/afteracademy/goserve/v2/mongo"
	"github.com/afteracademy/goserve/v2/network"
	"github.com/afteracademy/goserve/v2/redis"
	"github.com/gin-gonic/gin"
)

type Shutdown = func()

func Server() {
	env := config.NewEnv(".env", true)
	router, _, shutdown := create(env)
	defer shutdown()
	router.Start(env.ServerHost, env.ServerPort)
}

func create(env *config.Env) (micro.Router, Module, Shutdown) {
	ctx := context.Background()
	cacheCtx, cancelCacheReconciler := context.WithCancel(ctx)

	dbConfig := mongo.DbConfig{
		User:        env.DBUser,
		Pwd:         env.DBUserPwd,
		Host:        env.DBHost,
		Port:        env.DBPort,
		Name:        env.DBName,
		MinPoolSize: env.DBMinPoolSize,
		MaxPoolSize: env.DBMaxPoolSize,
		Timeout:     time.Duration(env.DBQueryTimeout) * time.Second,
	}

	db := mongo.NewDatabase(ctx, dbConfig)
	db.Connect()

	if env.GoMode != gin.TestMode {
		EnsureDbIndexes(db)
	}

	redisConfig := redis.Config{
		Host: env.RedisHost,
		Port: env.RedisPort,
		Pwd:  env.RedisPwd,
		DB:   env.RedisDB,
	}

	store := redis.NewStore(ctx, &redisConfig)
	// Redis is a cache only. A missing/unreachable Redis at boot must not
	// prevent the service from starting: every cache operation degrades to a
	// database read, and the reconnect reconciler flushes/rebuilds once Redis
	// recovers.
	pingCtx, pingCancel := context.WithTimeout(ctx, 3*time.Second)
	if err := store.GetInstance().Ping(pingCtx).Err(); err != nil {
		log.Printf("warning: redis at %s:%d is unreachable at startup (%v); reader paths will fall back to MongoDB until Redis recovers", env.RedisHost, env.RedisPort, err)
	} else {
		log.Println("connected to Redis")
	}
	pingCancel()

	natsConfig := micro.Config{
		NatsUrl:            env.NatsUrl,
		NatsServiceName:    env.NatsServiceName,
		NatsServiceVersion: env.NatsServiceVersion,
		Timeout:            time.Duration(env.NatsTimeoutSec) * time.Second,
	}

	natsClient := micro.NewNatsClient(&natsConfig)

	module := NewModule(ctx, env, db, store, natsClient)

	// Keep the fenced read cache convergent across Redis outages/recoveries.
	module.GetInstance().BlogService.StartCacheReconnectReconciler(cacheCtx, time.Second)

	router := micro.NewRouter(env.GoMode, natsClient)
	router.RegisterValidationParsers(network.CustomTagNameFunc())
	router.LoadRootMiddlewares(module.RootMiddlewares())
	router.LoadControllers(module.Controllers())

	shutdown := func() {
		cancelCacheReconciler()
		db.Disconnect()
		store.Disconnect()
		natsClient.Disconnect()
	}

	return router, module, shutdown
}
