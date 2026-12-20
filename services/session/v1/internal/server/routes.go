package server

import (
	"context"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	"github.com/soasurs/cordis/pkg/sessionregistry"
	"github.com/soasurs/cordis/services/session/v1/internal/store"
)

func (s *Server) refreshNode(ctx context.Context) {
	ticker := time.NewTicker(s.svcCtx.Cfg.Node.HeartbeatInterval())
	defer ticker.Stop()
	for {
		nodeStatus := sessionregistry.StatusReady
		if s.draining.Load() {
			nodeStatus = sessionregistry.StatusDraining
		}
		err := s.registerNode(ctx, nodeStatus)
		if err != nil && ctx.Err() == nil {
			logx.WithContext(ctx).Errorw("register session node", logx.Field("error", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) registerNode(ctx context.Context, nodeStatus string) error {
	return s.svcCtx.SessionRegistry.Register(ctx, sessionregistry.Node{
		ID: s.nodeID, Generation: s.generation, RPCAddress: s.rpcAddress, Status: nodeStatus,
	}, s.svcCtx.Cfg.Node.NodeTTL())
}

func (s *Server) refreshRoutes(ctx context.Context) {
	ticker := time.NewTicker(s.svcCtx.Cfg.Node.RouteRefreshInterval())
	defer ticker.Stop()
	for {
		s.refreshAllRoutes(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) refreshAllRoutes(ctx context.Context) {
	// Always acquire routeMu before mu (via routeSnapshot) so concurrent
	// syncRoutes and refreshAllRoutes calls cannot race on publishedRoutes.
	s.routeMu.Lock()
	defer s.routeMu.Unlock()

	routes := s.routeSnapshot()
	active := make(map[store.Route]struct{}, len(routes))
	for _, route := range routes {
		active[route] = struct{}{}
	}

	detached := make([]store.Route, 0)
	for route := range s.publishedRoutes {
		if _, ok := active[route]; !ok {
			detached = append(detached, route)
		}
	}
	if err := s.svcCtx.Store.DetachRoutes(ctx, s.nodeID, s.generation, detached); err != nil {
		if ctx.Err() == nil {
			logx.WithContext(ctx).Errorw("detach session routes", logx.Field("error", err))
		}
	} else {
		for _, route := range detached {
			delete(s.publishedRoutes, route)
		}
	}

	if err := s.svcCtx.Store.RefreshRoutes(ctx, s.nodeID, s.generation, routes, s.svcCtx.Cfg.Node.RouteTTL()); err != nil && ctx.Err() == nil {
		logx.WithContext(ctx).Errorw("refresh session routes", logx.Field("error", err))
	} else if err == nil {
		for route := range active {
			s.publishedRoutes[route] = struct{}{}
		}
	}
}

func (s *Server) syncRoutes(ctx context.Context, candidates []store.Route) {
	if len(candidates) == 0 {
		return
	}

	s.routeMu.Lock()
	defer s.routeMu.Unlock()

	seen := make(map[store.Route]struct{}, len(candidates))
	unique := make([]store.Route, 0, len(candidates))
	for _, route := range candidates {
		if route.ID <= 0 {
			continue
		}
		if _, exists := seen[route]; exists {
			continue
		}
		seen[route] = struct{}{}
		unique = append(unique, route)
	}
	if len(unique) == 0 {
		return
	}

	var toRefresh, toDetach []store.Route
	s.mu.RLock()
	for _, route := range unique {
		active := false
		switch route.Kind {
		case store.RouteUser:
			active = len(s.users[route.ID]) > 0
		case store.RouteGuild:
			active = len(s.guilds[route.ID]) > 0
		}
		_, published := s.publishedRoutes[route]
		if active && !published {
			toRefresh = append(toRefresh, route)
		} else if !active && published {
			toDetach = append(toDetach, route)
		}
	}
	s.mu.RUnlock()

	if len(toDetach) > 0 {
		if err := s.svcCtx.Store.DetachRoutes(ctx, s.nodeID, s.generation, toDetach); err != nil {
			if ctx.Err() == nil {
				logx.WithContext(ctx).Errorw("detach session routes", logx.Field("error", err))
			}
		} else {
			for _, route := range toDetach {
				delete(s.publishedRoutes, route)
			}
		}
	}

	if len(toRefresh) > 0 {
		if err := s.svcCtx.Store.RefreshRoutes(ctx, s.nodeID, s.generation, toRefresh, s.svcCtx.Cfg.Node.RouteTTL()); err != nil {
			if ctx.Err() == nil {
				logx.WithContext(ctx).Errorw("refresh session routes", logx.Field("error", err))
			}
		} else {
			for _, route := range toRefresh {
				s.publishedRoutes[route] = struct{}{}
			}
		}
	}
}

func sessionCandidateRoutes(userID int64, guildIDs []int64) []store.Route {
	routes := make([]store.Route, 0, 1+len(guildIDs))
	if userID > 0 {
		routes = append(routes, store.Route{Kind: store.RouteUser, ID: userID})
	}
	for _, guildID := range guildIDs {
		if guildID > 0 {
			routes = append(routes, store.Route{Kind: store.RouteGuild, ID: guildID})
		}
	}
	return routes
}

func (s *Server) routeSnapshot() []store.Route {
	s.mu.RLock()
	defer s.mu.RUnlock()
	routes := make([]store.Route, 0, len(s.users)+len(s.guilds))
	for id := range s.users {
		routes = append(routes, store.Route{Kind: store.RouteUser, ID: id})
	}
	for id := range s.guilds {
		routes = append(routes, store.Route{Kind: store.RouteGuild, ID: id})
	}
	return routes
}
