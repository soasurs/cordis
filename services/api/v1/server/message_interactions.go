package server

import (
	"context"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/apierror"
	apiratelimit "github.com/soasurs/cordis/services/api/v1/ratelimit"
)

func (s *messageServer) AddReaction(ctx context.Context, req *apiv1.AddReactionRequest) (*apiv1.AddReactionResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	if err := checkUserPolicy(ctx, apiratelimit.PolicyReactionWriteUser, auth.GetUserId()); err != nil {
		return nil, err
	}

	svcReq := new(messagev1.AddReactionRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetMessageId(req.GetMessageId())
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetEmoji(req.GetEmoji())
	svcResp, err := s.svcCtx.MessageClient.AddReaction(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.AddReactionResponse)
	resp.SetReaction(messageReactionToAPI(svcResp.GetReaction()))
	return resp, nil
}

func (s *messageServer) RemoveReaction(ctx context.Context, req *apiv1.RemoveReactionRequest) (*apiv1.RemoveReactionResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	if err := checkUserPolicy(ctx, apiratelimit.PolicyReactionWriteUser, auth.GetUserId()); err != nil {
		return nil, err
	}

	svcReq := new(messagev1.RemoveReactionRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetMessageId(req.GetMessageId())
	svcReq.SetActorUserId(auth.GetUserId())
	if req.HasUserId() {
		svcReq.SetTargetUserId(req.GetUserId())
	}
	svcReq.SetEmoji(req.GetEmoji())
	svcResp, err := s.svcCtx.MessageClient.RemoveReaction(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.RemoveReactionResponse)
	resp.SetReaction(messageReactionToAPI(svcResp.GetReaction()))
	return resp, nil
}

func (s *messageServer) ListReactionUsers(ctx context.Context, req *apiv1.ListReactionUsersRequest) (*apiv1.ListReactionUsersResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	svcReq := new(messagev1.ListReactionUsersRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetMessageId(req.GetMessageId())
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetEmoji(req.GetEmoji())
	if req.HasCursor() {
		svcReq.SetCursor(req.GetCursor())
	}
	svcReq.SetLimit(req.GetLimit())
	svcResp, err := s.svcCtx.MessageClient.ListReactionUsers(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}

	profiles, err := getUserProfiles(ctx, s.svcCtx.UserClient, svcResp.GetUserIds())
	if err != nil {
		return nil, err
	}
	users := make([]*apiv1.UserProfile, 0, len(svcResp.GetUserIds()))
	for _, userID := range svcResp.GetUserIds() {
		users = append(users, userProfileToAPI(profiles[userID]))
	}
	resp := new(apiv1.ListReactionUsersResponse)
	resp.SetUsers(users)
	if svcResp.HasNextCursor() {
		resp.SetNextCursor(svcResp.GetNextCursor())
	}
	return resp, nil
}

func (s *messageServer) PinMessage(ctx context.Context, req *apiv1.PinMessageRequest) (*apiv1.PinMessageResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	svcReq := new(messagev1.PinMessageRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetMessageId(req.GetMessageId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.PinMessage(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.PinMessageResponse)
	resp.SetPinned(svcResp.GetPinned())
	resp.SetPinnedAt(svcResp.GetPinnedAt())
	return resp, nil
}

func (s *messageServer) UnpinMessage(ctx context.Context, req *apiv1.UnpinMessageRequest) (*apiv1.UnpinMessageResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	svcReq := new(messagev1.UnpinMessageRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetMessageId(req.GetMessageId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.UnpinMessage(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UnpinMessageResponse)
	resp.SetUnpinned(svcResp.GetUnpinned())
	return resp, nil
}

func (s *messageServer) ListPinnedMessages(ctx context.Context, req *apiv1.ListPinnedMessagesRequest) (*apiv1.ListPinnedMessagesResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	svcReq := new(messagev1.ListPinnedMessagesRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.ListPinnedMessages(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	authorsByID := make(map[int64]*userv1.UserProfile, len(svcResp.GetAuthors()))
	for _, author := range svcResp.GetAuthors() {
		if author != nil {
			authorsByID[author.GetUserId()] = author
		}
	}
	items := make([]*apiv1.PinnedMessage, 0, len(svcResp.GetItems()))
	for _, item := range svcResp.GetItems() {
		if item == nil {
			continue
		}
		msg := item.GetMessage()
		apiItem := new(apiv1.PinnedMessage)
		apiItem.SetMessage(messageToAPI(msg, authorsByID[msg.GetAuthorId()]))
		apiItem.SetPinnedByUserId(item.GetPinnedByUserId())
		apiItem.SetPinnedAt(item.GetPinnedAt())
		items = append(items, apiItem)
	}
	resp := new(apiv1.ListPinnedMessagesResponse)
	resp.SetItems(items)
	return resp, nil
}

func (s *messageServer) TriggerTyping(ctx context.Context, req *apiv1.TriggerTypingRequest) (*apiv1.TriggerTypingResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	if err := checkUserPolicy(ctx, apiratelimit.PolicyTriggerTypingUser, auth.GetUserId()); err != nil {
		return nil, err
	}

	svcReq := new(messagev1.TriggerTypingRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.TriggerTyping(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.TriggerTypingResponse)
	resp.SetExpiresAt(svcResp.GetExpiresAt())
	return resp, nil
}

func (s *messageServer) ListNotificationSettings(ctx context.Context, _ *apiv1.ListNotificationSettingsRequest) (*apiv1.ListNotificationSettingsResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	svcReq := new(messagev1.ListNotificationSettingsRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.ListNotificationSettings(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	settings := make([]*apiv1.NotificationSetting, 0, len(svcResp.GetSettings()))
	for _, setting := range svcResp.GetSettings() {
		settings = append(settings, notificationSettingToAPI(setting))
	}
	resp := new(apiv1.ListNotificationSettingsResponse)
	resp.SetSettings(settings)
	return resp, nil
}

func (s *messageServer) UpdateNotificationSetting(ctx context.Context, req *apiv1.UpdateNotificationSettingRequest) (*apiv1.UpdateNotificationSettingResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	if err := checkUserPolicy(ctx, apiratelimit.PolicyNotificationSettingWriteUser, auth.GetUserId()); err != nil {
		return nil, err
	}

	svcReq := new(messagev1.UpdateNotificationSettingRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetScopeType(messagev1.NotificationScopeType(req.GetScopeType()))
	svcReq.SetTargetId(req.GetTargetId())
	if req.HasNotificationLevel() {
		svcReq.SetNotificationLevel(messagev1.NotificationLevel(req.GetNotificationLevel()))
	}
	if req.HasMuted() {
		svcReq.SetMuted(req.GetMuted())
	}
	if req.HasMutedUntil() {
		svcReq.SetMutedUntil(req.GetMutedUntil())
	}
	if req.HasSuppressEveryone() {
		svcReq.SetSuppressEveryone(req.GetSuppressEveryone())
	}
	if req.HasSuppressRoles() {
		svcReq.SetSuppressRoles(req.GetSuppressRoles())
	}
	svcResp, err := s.svcCtx.MessageClient.UpdateNotificationSetting(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UpdateNotificationSettingResponse)
	resp.SetSetting(notificationSettingToAPI(svcResp.GetSetting()))
	return resp, nil
}

func messageReactionsToAPI(reactions []*messagev1.MessageReaction) []*apiv1.MessageReaction {
	if len(reactions) == 0 {
		return nil
	}
	values := make([]*apiv1.MessageReaction, 0, len(reactions))
	for _, reaction := range reactions {
		if value := messageReactionToAPI(reaction); value != nil {
			values = append(values, value)
		}
	}
	return values
}

func messageReactionToAPI(reaction *messagev1.MessageReaction) *apiv1.MessageReaction {
	if reaction == nil {
		return nil
	}
	value := new(apiv1.MessageReaction)
	value.SetEmoji(reaction.GetEmoji())
	value.SetCount(reaction.GetCount())
	value.SetMe(reaction.GetMe())
	return value
}

func notificationSettingToAPI(setting *messagev1.NotificationSetting) *apiv1.NotificationSetting {
	if setting == nil {
		return nil
	}
	value := new(apiv1.NotificationSetting)
	value.SetScopeType(apiv1.NotificationScopeType(setting.GetScopeType()))
	value.SetTargetId(setting.GetTargetId())
	value.SetNotificationLevel(apiv1.NotificationLevel(setting.GetNotificationLevel()))
	value.SetMuted(setting.GetMuted())
	value.SetMutedUntil(setting.GetMutedUntil())
	value.SetSuppressEveryone(setting.GetSuppressEveryone())
	value.SetSuppressRoles(setting.GetSuppressRoles())
	value.SetUpdatedAt(setting.GetUpdatedAt())
	return value
}
