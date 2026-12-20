package server

import (
	"context"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/apierror"
)

func allowedMentionsToService(in *apiv1.AllowedMentions) *messagev1.AllowedMentions {
	if in == nil {
		return nil
	}
	out := new(messagev1.AllowedMentions)
	if len(in.GetParse()) > 0 {
		parse := make([]messagev1.MentionParseType, 0, len(in.GetParse()))
		for _, item := range in.GetParse() {
			parse = append(parse, messagev1.MentionParseType(item))
		}
		out.SetParse(parse)
	}
	if len(in.GetUsers()) > 0 {
		out.SetUsers(in.GetUsers())
	}
	if len(in.GetRoles()) > 0 {
		out.SetRoles(in.GetRoles())
	}
	if in.HasRepliedUser() {
		out.SetRepliedUser(in.GetRepliedUser())
	}
	return out
}

func threadToAPI(thread *messagev1.Thread) *apiv1.Thread {
	if thread == nil {
		return nil
	}
	out := new(apiv1.Thread)
	out.SetId(thread.GetId())
	out.SetGuildId(thread.GetGuildId())
	out.SetParentChannelId(thread.GetParentChannelId())
	out.SetStarterMessageId(thread.GetStarterMessageId())
	out.SetCreatorUserId(thread.GetCreatorUserId())
	out.SetName(thread.GetName())
	out.SetArchived(thread.GetArchived())
	out.SetLocked(thread.GetLocked())
	out.SetAutoArchiveDurationMinutes(thread.GetAutoArchiveDurationMinutes())
	out.SetMessageCount(thread.GetMessageCount())
	out.SetMemberCount(thread.GetMemberCount())
	out.SetLastMessageId(thread.GetLastMessageId())
	out.SetLastActivityAt(thread.GetLastActivityAt())
	out.SetCreatedAt(thread.GetCreatedAt())
	out.SetUpdatedAt(thread.GetUpdatedAt())
	out.SetJoined(thread.GetJoined())
	return out
}

func (s *messageServer) BulkDeleteMessages(ctx context.Context, req *apiv1.BulkDeleteMessagesRequest) (*apiv1.BulkDeleteMessagesResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.BulkDeleteMessagesRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcReq.SetMessageIds(req.GetMessageIds())
	svcResp, err := s.svcCtx.MessageClient.BulkDeleteMessages(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.BulkDeleteMessagesResponse)
	resp.SetDeletedMessageIds(svcResp.GetDeletedMessageIds())
	return resp, nil
}

func (s *messageServer) SearchMessages(ctx context.Context, req *apiv1.SearchMessagesRequest) (*apiv1.SearchMessagesResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.SearchMessagesRequest)
	svcReq.SetUserId(auth.GetUserId())
	if req.HasGuildId() {
		svcReq.SetGuildId(req.GetGuildId())
	}
	if req.HasChannelId() {
		svcReq.SetChannelId(req.GetChannelId())
	}
	svcReq.SetQuery(req.GetQuery())
	if req.HasAuthorId() {
		svcReq.SetAuthorId(req.GetAuthorId())
	}
	if req.HasHasAttachments() {
		svcReq.SetHasAttachments(req.GetHasAttachments())
	}
	if req.HasCursor() {
		svcReq.SetCursor(req.GetCursor())
	}
	svcReq.SetLimit(req.GetLimit())
	svcResp, err := s.svcCtx.MessageClient.SearchMessages(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	authorsByID := make(map[int64]*userv1.UserProfile, len(svcResp.GetAuthors()))
	for _, author := range svcResp.GetAuthors() {
		if author != nil {
			authorsByID[author.GetUserId()] = author
		}
	}
	apiMessages := make([]*apiv1.Message, 0, len(svcResp.GetMessages()))
	for _, msg := range svcResp.GetMessages() {
		apiMessages = append(apiMessages, messageToAPI(msg, authorsByID[msg.GetAuthorId()]))
	}
	resp := new(apiv1.SearchMessagesResponse)
	resp.SetMessages(apiMessages)
	if svcResp.HasNextCursor() {
		resp.SetNextCursor(svcResp.GetNextCursor())
	}
	return resp, nil
}

func (s *messageServer) CreateThread(ctx context.Context, req *apiv1.CreateThreadRequest) (*apiv1.CreateThreadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.CreateThreadRequest)
	svcReq.SetParentChannelId(req.GetParentChannelId())
	svcReq.SetActorUserId(auth.GetUserId())
	if req.HasStarterMessageId() {
		svcReq.SetStarterMessageId(req.GetStarterMessageId())
	}
	svcReq.SetName(req.GetName())
	if req.HasAutoArchiveDurationMinutes() {
		svcReq.SetAutoArchiveDurationMinutes(req.GetAutoArchiveDurationMinutes())
	}
	svcResp, err := s.svcCtx.MessageClient.CreateThread(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.CreateThreadResponse)
	resp.SetThread(threadToAPI(svcResp.GetThread()))
	return resp, nil
}

func (s *messageServer) GetThread(ctx context.Context, req *apiv1.GetThreadRequest) (*apiv1.GetThreadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.GetThreadRequest)
	svcReq.SetThreadId(req.GetThreadId())
	svcReq.SetUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.GetThread(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.GetThreadResponse)
	resp.SetThread(threadToAPI(svcResp.GetThread()))
	return resp, nil
}

func (s *messageServer) ListThreads(ctx context.Context, req *apiv1.ListThreadsRequest) (*apiv1.ListThreadsResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.ListThreadsRequest)
	svcReq.SetParentChannelId(req.GetParentChannelId())
	svcReq.SetUserId(auth.GetUserId())
	if req.HasArchived() {
		svcReq.SetArchived(req.GetArchived())
	}
	if req.HasCursor() {
		svcReq.SetCursor(req.GetCursor())
	}
	svcReq.SetLimit(req.GetLimit())
	svcResp, err := s.svcCtx.MessageClient.ListThreads(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	threads := make([]*apiv1.Thread, 0, len(svcResp.GetThreads()))
	for _, thread := range svcResp.GetThreads() {
		threads = append(threads, threadToAPI(thread))
	}
	resp := new(apiv1.ListThreadsResponse)
	resp.SetThreads(threads)
	if svcResp.HasNextCursor() {
		resp.SetNextCursor(svcResp.GetNextCursor())
	}
	return resp, nil
}

func (s *messageServer) UpdateThread(ctx context.Context, req *apiv1.UpdateThreadRequest) (*apiv1.UpdateThreadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.UpdateThreadRequest)
	svcReq.SetThreadId(req.GetThreadId())
	svcReq.SetActorUserId(auth.GetUserId())
	if req.HasName() {
		svcReq.SetName(req.GetName())
	}
	if req.HasArchived() {
		svcReq.SetArchived(req.GetArchived())
	}
	if req.HasLocked() {
		svcReq.SetLocked(req.GetLocked())
	}
	if req.HasAutoArchiveDurationMinutes() {
		svcReq.SetAutoArchiveDurationMinutes(req.GetAutoArchiveDurationMinutes())
	}
	svcResp, err := s.svcCtx.MessageClient.UpdateThread(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UpdateThreadResponse)
	resp.SetThread(threadToAPI(svcResp.GetThread()))
	return resp, nil
}

func (s *messageServer) DeleteThread(ctx context.Context, req *apiv1.DeleteThreadRequest) (*apiv1.DeleteThreadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.DeleteThreadRequest)
	svcReq.SetThreadId(req.GetThreadId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.DeleteThread(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.DeleteThreadResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *messageServer) JoinThread(ctx context.Context, req *apiv1.JoinThreadRequest) (*apiv1.JoinThreadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.JoinThreadRequest)
	svcReq.SetThreadId(req.GetThreadId())
	svcReq.SetUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.JoinThread(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.JoinThreadResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *messageServer) LeaveThread(ctx context.Context, req *apiv1.LeaveThreadRequest) (*apiv1.LeaveThreadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.LeaveThreadRequest)
	svcReq.SetThreadId(req.GetThreadId())
	svcReq.SetUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.LeaveThread(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.LeaveThreadResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}
