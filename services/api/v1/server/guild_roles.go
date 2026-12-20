package server

import (
	"context"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/pkg/apierror"
)

func (s *guildServer) CreateGuildRole(ctx context.Context, req *apiv1.CreateGuildRoleRequest) (*apiv1.CreateGuildRoleResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	if err := checkGuildResourceCreate(ctx, auth.GetUserId(), req.GetGuildId()); err != nil {
		return nil, err
	}
	svcReq := new(guildv1.CreateGuildRoleRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetName(req.GetName())
	svcReq.SetPermissions(req.GetPermissions())
	if req.HasColor() {
		svcReq.SetColor(req.GetColor())
	}
	if req.HasHoist() {
		svcReq.SetHoist(req.GetHoist())
	}
	if req.HasMentionable() {
		svcReq.SetMentionable(req.GetMentionable())
	}
	if req.HasIdempotencyKey() {
		svcReq.SetIdempotencyKey(req.GetIdempotencyKey())
	}
	svcResp, err := s.svcCtx.GuildClient.CreateGuildRole(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.CreateGuildRoleResponse)
	resp.SetRole(guildRoleToAPI(svcResp.GetRole()))
	return resp, nil
}

func (s *guildServer) GetGuildRole(ctx context.Context, req *apiv1.GetGuildRoleRequest) (*apiv1.GetGuildRoleResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.GetGuildRoleRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	svcResp, err := s.svcCtx.GuildClient.GetGuildRole(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.GetGuildRoleResponse)
	resp.SetRole(guildRoleToAPI(svcResp.GetRole()))
	return resp, nil
}

func (s *guildServer) ListGuildRoles(ctx context.Context, req *apiv1.ListGuildRolesRequest) (*apiv1.ListGuildRolesResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.ListGuildRolesRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.GuildClient.ListGuildRoles(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.ListGuildRolesResponse)
	resp.SetRoles(guildRolesToAPI(svcResp.GetRoles()))
	return resp, nil
}

func (s *guildServer) UpdateGuildRole(ctx context.Context, req *apiv1.UpdateGuildRoleRequest) (*apiv1.UpdateGuildRoleResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.UpdateGuildRoleRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	if req.HasName() {
		svcReq.SetName(req.GetName())
	}
	if req.HasPermissions() {
		svcReq.SetPermissions(req.GetPermissions())
	}
	if req.HasColor() {
		svcReq.SetColor(req.GetColor())
	}
	if req.HasHoist() {
		svcReq.SetHoist(req.GetHoist())
	}
	if req.HasMentionable() {
		svcReq.SetMentionable(req.GetMentionable())
	}
	svcResp, err := s.svcCtx.GuildClient.UpdateGuildRole(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UpdateGuildRoleResponse)
	resp.SetRole(guildRoleToAPI(svcResp.GetRole()))
	return resp, nil
}

func (s *guildServer) DeleteGuildRole(ctx context.Context, req *apiv1.DeleteGuildRoleRequest) (*apiv1.DeleteGuildRoleResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.DeleteGuildRoleRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	svcResp, err := s.svcCtx.GuildClient.DeleteGuildRole(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.DeleteGuildRoleResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *guildServer) ReorderGuildRoles(ctx context.Context, req *apiv1.ReorderGuildRolesRequest) (*apiv1.ReorderGuildRolesResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	positions := make([]*guildv1.GuildRolePosition, 0, len(req.GetPositions()))
	for _, position := range req.GetPositions() {
		value := new(guildv1.GuildRolePosition)
		value.SetRoleId(position.GetRoleId())
		value.SetPosition(position.GetPosition())
		positions = append(positions, value)
	}
	svcReq := new(guildv1.ReorderGuildRolesRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetPositions(positions)
	svcResp, err := s.svcCtx.GuildClient.ReorderGuildRoles(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.ReorderGuildRolesResponse)
	resp.SetRoles(guildRolesToAPI(svcResp.GetRoles()))
	return resp, nil
}

func (s *guildServer) AddGuildMemberRole(ctx context.Context, req *apiv1.AddGuildMemberRoleRequest) (*apiv1.AddGuildMemberRoleResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.AddGuildMemberRoleRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetUserId(req.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	svcResp, err := s.svcCtx.GuildClient.AddGuildMemberRole(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.AddGuildMemberRoleResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *guildServer) RemoveGuildMemberRole(ctx context.Context, req *apiv1.RemoveGuildMemberRoleRequest) (*apiv1.RemoveGuildMemberRoleResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.RemoveGuildMemberRoleRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetUserId(req.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	svcResp, err := s.svcCtx.GuildClient.RemoveGuildMemberRole(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.RemoveGuildMemberRoleResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *guildServer) AddGuildRoleMembers(ctx context.Context, req *apiv1.AddGuildRoleMembersRequest) (*apiv1.AddGuildRoleMembersResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.AddGuildRoleMembersRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	svcReq.SetUserIds(req.GetUserIds())
	svcResp, err := s.svcCtx.GuildClient.AddGuildRoleMembers(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.AddGuildRoleMembersResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *guildServer) RemoveGuildRoleMembers(ctx context.Context, req *apiv1.RemoveGuildRoleMembersRequest) (*apiv1.RemoveGuildRoleMembersResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.RemoveGuildRoleMembersRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	svcReq.SetUserIds(req.GetUserIds())
	svcResp, err := s.svcCtx.GuildClient.RemoveGuildRoleMembers(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.RemoveGuildRoleMembersResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *guildServer) ListGuildMemberRoles(ctx context.Context, req *apiv1.ListGuildMemberRolesRequest) (*apiv1.ListGuildMemberRolesResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.ListGuildMemberRolesRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetUserId(req.GetUserId())
	svcResp, err := s.svcCtx.GuildClient.ListGuildMemberRoles(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.ListGuildMemberRolesResponse)
	resp.SetRoles(guildRolesToAPI(svcResp.GetRoles()))
	return resp, nil
}

func (s *guildServer) ListGuildRoleMembers(ctx context.Context, req *apiv1.ListGuildRoleMembersRequest) (*apiv1.ListGuildRoleMembersResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.ListGuildRoleMembersRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetRoleId(req.GetRoleId())
	if req.HasCursor() {
		svcReq.SetCursor(req.GetCursor())
	}
	svcReq.SetLimit(req.GetLimit())
	svcResp, err := s.svcCtx.GuildClient.ListGuildRoleMembers(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	members, err := s.guildMembersToAPIWithProfiles(ctx, svcResp.GetMembers())
	if err != nil {
		return nil, err
	}
	resp := new(apiv1.ListGuildRoleMembersResponse)
	resp.SetMembers(members)
	if svcResp.HasNextCursor() {
		resp.SetNextCursor(svcResp.GetNextCursor())
	}
	return resp, nil
}

func (s *guildServer) GetGuildMemberPermissions(ctx context.Context, req *apiv1.GetGuildMemberPermissionsRequest) (*apiv1.GetGuildMemberPermissionsResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.GetGuildMemberPermissionsRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetUserId(req.GetUserId())
	svcResp, err := s.svcCtx.GuildClient.GetGuildMemberPermissions(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.GetGuildMemberPermissionsResponse)
	resp.SetPermissions(svcResp.GetPermissions())
	return resp, nil
}

func guildRoleToAPI(role *guildv1.GuildRole) *apiv1.GuildRole {
	if role == nil {
		return nil
	}
	resp := new(apiv1.GuildRole)
	resp.SetId(role.GetId())
	resp.SetGuildId(role.GetGuildId())
	resp.SetName(role.GetName())
	resp.SetPermissions(role.GetPermissions())
	resp.SetPosition(role.GetPosition())
	resp.SetIsDefault(role.GetIsDefault())
	resp.SetRevision(role.GetRevision())
	resp.SetCreatedAt(role.GetCreatedAt())
	resp.SetUpdatedAt(role.GetUpdatedAt())
	resp.SetColor(role.GetColor())
	resp.SetHoist(role.GetHoist())
	resp.SetMentionable(role.GetMentionable())
	return resp
}

func guildRolesToAPI(roles []*guildv1.GuildRole) []*apiv1.GuildRole {
	values := make([]*apiv1.GuildRole, 0, len(roles))
	for _, role := range roles {
		values = append(values, guildRoleToAPI(role))
	}
	return values
}
