package store

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	routeMemberSeparator = "\x1f"
	// go-zero records every pipeline command name in redis.cmds. Fifty owners
	// cap that attribute at 100 entries (one HSET and one EXPIRE per owner).
	ownerPipelineBatchSize = 50
	routePipelineBatchSize = 50
)

type RedisStore struct {
	rds *redis.Redis
	now func() time.Time
}

func NewRedisStore(rds *redis.Redis) *RedisStore {
	return &RedisStore{rds: rds, now: time.Now}
}

func (s *RedisStore) SetOwner(ctx context.Context, owner Owner, ttl time.Duration) error {
	return s.SetOwners(ctx, []Owner{owner}, ttl)
}

func (s *RedisStore) SetOwners(ctx context.Context, owners []Owner, ttl time.Duration) error {
	if len(owners) == 0 {
		return nil
	}
	now := s.now()
	for start := 0; start < len(owners); start += ownerPipelineBatchSize {
		end := min(start+ownerPipelineBatchSize, len(owners))
		if err := s.setOwnerBatch(ctx, owners[start:end], ttl, now); err != nil {
			return err
		}
	}
	return nil
}

func (s *RedisStore) setOwnerBatch(ctx context.Context, owners []Owner, ttl time.Duration, now time.Time) error {
	return s.rds.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
		for _, owner := range owners {
			owner.ExpiresAt = now.Add(ttl).UnixMilli()
			key := ownerKey(owner.SessionID)
			pipe.HSet(ctx, key, map[string]any{
				"node_id":    owner.NodeID,
				"generation": owner.Generation,
				"expires_at": strconv.FormatInt(owner.ExpiresAt, 10),
			})
			pipe.Expire(ctx, key, ttl)
		}
		return nil
	})
}

func (s *RedisStore) DeleteOwner(ctx context.Context, sessionID, nodeID, generation string) error {
	values, err := s.rds.HmgetCtx(ctx, ownerKey(sessionID), "node_id", "generation")
	if err != nil || len(values) != 2 {
		return err
	}
	if values[0] != nodeID || values[1] != generation {
		return nil
	}
	_, err = s.rds.DelCtx(ctx, ownerKey(sessionID))
	return err
}

func (s *RedisStore) RefreshRoutes(ctx context.Context, nodeID, generation string, routes []Route, ttl time.Duration) error {
	if len(routes) == 0 {
		return nil
	}
	expiresAt := s.now().Add(ttl).UnixMilli()
	member := routeMember(nodeID, generation)
	for start := 0; start < len(routes); start += routePipelineBatchSize {
		end := min(start+routePipelineBatchSize, len(routes))
		batch := routes[start:end]
		if err := s.rds.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
			for _, route := range batch {
				key := routeKey(route.Kind, route.ID)
				pipe.ZAdd(ctx, key, redis.Z{Score: float64(expiresAt), Member: member})
				pipe.Expire(ctx, key, ttl+time.Minute)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *RedisStore) DetachRoutes(ctx context.Context, nodeID, generation string, routes []Route) error {
	if len(routes) == 0 {
		return nil
	}
	member := routeMember(nodeID, generation)
	for start := 0; start < len(routes); start += routePipelineBatchSize {
		end := min(start+routePipelineBatchSize, len(routes))
		batch := routes[start:end]
		if err := s.rds.PipelinedCtx(ctx, func(pipe redis.Pipeliner) error {
			for _, route := range batch {
				pipe.ZRem(ctx, routeKey(route.Kind, route.ID), member)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func ownerKey(sessionID string) string {
	return fmt.Sprintf("session:owners:{%s}", sessionID)
}

func routeKey(kind RouteKind, id int64) string {
	return fmt.Sprintf("gateway:routes:%s:{%d}:nodes", kind, id)
}

func routeMember(nodeID, generation string) string {
	return nodeID + routeMemberSeparator + generation
}
