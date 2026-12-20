package server

import (
	"context"

	"google.golang.org/grpc"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
)

type fakeMessageClient struct {
	messagev1.MessageServiceClient
	createRequest  *messagev1.CreateMessageRequest
	createResponse *messagev1.CreateMessageResponse
	createError    error
	updateRequest  *messagev1.UpdateMessageRequest
	updateResponse *messagev1.UpdateMessageResponse
	updateError    error
	deleteRequest  *messagev1.DeleteMessageRequest
	deleteResponse *messagev1.DeleteMessageResponse
	deleteError    error
	getRequest     *messagev1.GetMessageRequest
	getResponse    *messagev1.GetMessageResponse
	getError       error
	listRequest    *messagev1.ListMessagesRequest
	listResponse   *messagev1.ListMessagesResponse
	listError      error
	uploadRequest  *messagev1.CreateAttachmentUploadRequest
	uploadResponse *messagev1.CreateAttachmentUploadResponse
	uploadError    error

	createDmChannelRequest  *messagev1.CreateDmChannelRequest
	createDmChannelResponse *messagev1.CreateDmChannelResponse
	createDmChannelError    error
	listDmChannelsRequest   *messagev1.ListDmChannelsRequest
	listDmChannelsResponse  *messagev1.ListDmChannelsResponse
	listDmChannelsError     error

	ackMessageRequest     *messagev1.AckMessageRequest
	ackMessageResponse    *messagev1.AckMessageResponse
	ackMessageError       error
	getReadStatesRequest  *messagev1.GetReadStatesRequest
	getReadStatesResponse *messagev1.GetReadStatesResponse
	getReadStatesError    error

	addReactionRequest                *messagev1.AddReactionRequest
	addReactionResponse               *messagev1.AddReactionResponse
	addReactionError                  error
	removeReactionRequest             *messagev1.RemoveReactionRequest
	removeReactionResponse            *messagev1.RemoveReactionResponse
	removeReactionError               error
	listReactionUsersRequest          *messagev1.ListReactionUsersRequest
	listReactionUsersResponse         *messagev1.ListReactionUsersResponse
	listReactionUsersError            error
	pinMessageRequest                 *messagev1.PinMessageRequest
	pinMessageResponse                *messagev1.PinMessageResponse
	pinMessageError                   error
	unpinMessageRequest               *messagev1.UnpinMessageRequest
	unpinMessageResponse              *messagev1.UnpinMessageResponse
	unpinMessageError                 error
	listPinnedMessagesRequest         *messagev1.ListPinnedMessagesRequest
	listPinnedMessagesResponse        *messagev1.ListPinnedMessagesResponse
	listPinnedMessagesError           error
	triggerTypingRequest              *messagev1.TriggerTypingRequest
	triggerTypingResponse             *messagev1.TriggerTypingResponse
	triggerTypingError                error
	listNotificationSettingsRequest   *messagev1.ListNotificationSettingsRequest
	listNotificationSettingsResponse  *messagev1.ListNotificationSettingsResponse
	listNotificationSettingsError     error
	updateNotificationSettingRequest  *messagev1.UpdateNotificationSettingRequest
	updateNotificationSettingResponse *messagev1.UpdateNotificationSettingResponse
	updateNotificationSettingError    error

	bulkDeleteRequest  *messagev1.BulkDeleteMessagesRequest
	bulkDeleteResponse *messagev1.BulkDeleteMessagesResponse
	bulkDeleteError    error
	searchRequest      *messagev1.SearchMessagesRequest
	searchResponse     *messagev1.SearchMessagesResponse
	searchError        error
	createThreadReq    *messagev1.CreateThreadRequest
	createThreadResp   *messagev1.CreateThreadResponse
	getThreadReq       *messagev1.GetThreadRequest
	getThreadResp      *messagev1.GetThreadResponse
	listThreadsReq     *messagev1.ListThreadsRequest
	listThreadsResp    *messagev1.ListThreadsResponse
	updateThreadReq    *messagev1.UpdateThreadRequest
	updateThreadResp   *messagev1.UpdateThreadResponse
	deleteThreadReq    *messagev1.DeleteThreadRequest
	deleteThreadResp   *messagev1.DeleteThreadResponse
	joinThreadReq      *messagev1.JoinThreadRequest
	joinThreadResp     *messagev1.JoinThreadResponse
	leaveThreadReq     *messagev1.LeaveThreadRequest
	leaveThreadResp    *messagev1.LeaveThreadResponse

	registerPushTokenReq    *messagev1.RegisterPushTokenRequest
	registerPushTokenResp   *messagev1.RegisterPushTokenResponse
	registerPushTokenErr    error
	unregisterPushTokenReq  *messagev1.UnregisterPushTokenRequest
	unregisterPushTokenResp *messagev1.UnregisterPushTokenResponse
	unregisterPushTokenErr  error
	listPushTokensReq       *messagev1.ListPushTokensRequest
	listPushTokensResp      *messagev1.ListPushTokensResponse
	listPushTokensErr       error
}

func (f *fakeMessageClient) CreateMessage(_ context.Context, req *messagev1.CreateMessageRequest, _ ...grpc.CallOption) (*messagev1.CreateMessageResponse, error) {
	f.createRequest = req
	return f.createResponse, f.createError
}

func (f *fakeMessageClient) UpdateMessage(_ context.Context, req *messagev1.UpdateMessageRequest, _ ...grpc.CallOption) (*messagev1.UpdateMessageResponse, error) {
	f.updateRequest = req
	return f.updateResponse, f.updateError
}

func (f *fakeMessageClient) DeleteMessage(_ context.Context, req *messagev1.DeleteMessageRequest, _ ...grpc.CallOption) (*messagev1.DeleteMessageResponse, error) {
	f.deleteRequest = req
	return f.deleteResponse, f.deleteError
}

func (f *fakeMessageClient) GetMessage(_ context.Context, req *messagev1.GetMessageRequest, _ ...grpc.CallOption) (*messagev1.GetMessageResponse, error) {
	f.getRequest = req
	return f.getResponse, f.getError
}

func (f *fakeMessageClient) ListMessages(_ context.Context, req *messagev1.ListMessagesRequest, _ ...grpc.CallOption) (*messagev1.ListMessagesResponse, error) {
	f.listRequest = req
	return f.listResponse, f.listError
}

func (f *fakeMessageClient) CreateAttachmentUpload(
	_ context.Context,
	req *messagev1.CreateAttachmentUploadRequest,
	_ ...grpc.CallOption,
) (*messagev1.CreateAttachmentUploadResponse, error) {
	f.uploadRequest = req
	return f.uploadResponse, f.uploadError
}

func (f *fakeMessageClient) CreateDmChannel(_ context.Context, req *messagev1.CreateDmChannelRequest, _ ...grpc.CallOption) (*messagev1.CreateDmChannelResponse, error) {
	f.createDmChannelRequest = req
	if f.createDmChannelError != nil {
		return nil, f.createDmChannelError
	}
	return f.createDmChannelResponse, nil
}

func (f *fakeMessageClient) ListDmChannels(_ context.Context, req *messagev1.ListDmChannelsRequest, _ ...grpc.CallOption) (*messagev1.ListDmChannelsResponse, error) {
	f.listDmChannelsRequest = req
	if f.listDmChannelsError != nil {
		return nil, f.listDmChannelsError
	}
	return f.listDmChannelsResponse, nil
}

func (f *fakeMessageClient) AckMessage(_ context.Context, req *messagev1.AckMessageRequest, _ ...grpc.CallOption) (*messagev1.AckMessageResponse, error) {
	f.ackMessageRequest = req
	if f.ackMessageError != nil {
		return nil, f.ackMessageError
	}
	return f.ackMessageResponse, nil
}

func (f *fakeMessageClient) GetReadStates(_ context.Context, req *messagev1.GetReadStatesRequest, _ ...grpc.CallOption) (*messagev1.GetReadStatesResponse, error) {
	f.getReadStatesRequest = req
	if f.getReadStatesError != nil {
		return nil, f.getReadStatesError
	}
	return f.getReadStatesResponse, nil
}

func (f *fakeMessageClient) AddReaction(_ context.Context, req *messagev1.AddReactionRequest, _ ...grpc.CallOption) (*messagev1.AddReactionResponse, error) {
	f.addReactionRequest = req
	if f.addReactionError != nil {
		return nil, f.addReactionError
	}
	return f.addReactionResponse, nil
}

func (f *fakeMessageClient) RemoveReaction(_ context.Context, req *messagev1.RemoveReactionRequest, _ ...grpc.CallOption) (*messagev1.RemoveReactionResponse, error) {
	f.removeReactionRequest = req
	if f.removeReactionError != nil {
		return nil, f.removeReactionError
	}
	return f.removeReactionResponse, nil
}

func (f *fakeMessageClient) ListReactionUsers(_ context.Context, req *messagev1.ListReactionUsersRequest, _ ...grpc.CallOption) (*messagev1.ListReactionUsersResponse, error) {
	f.listReactionUsersRequest = req
	if f.listReactionUsersError != nil {
		return nil, f.listReactionUsersError
	}
	return f.listReactionUsersResponse, nil
}

func (f *fakeMessageClient) PinMessage(_ context.Context, req *messagev1.PinMessageRequest, _ ...grpc.CallOption) (*messagev1.PinMessageResponse, error) {
	f.pinMessageRequest = req
	if f.pinMessageError != nil {
		return nil, f.pinMessageError
	}
	return f.pinMessageResponse, nil
}

func (f *fakeMessageClient) UnpinMessage(_ context.Context, req *messagev1.UnpinMessageRequest, _ ...grpc.CallOption) (*messagev1.UnpinMessageResponse, error) {
	f.unpinMessageRequest = req
	if f.unpinMessageError != nil {
		return nil, f.unpinMessageError
	}
	return f.unpinMessageResponse, nil
}

func (f *fakeMessageClient) ListPinnedMessages(_ context.Context, req *messagev1.ListPinnedMessagesRequest, _ ...grpc.CallOption) (*messagev1.ListPinnedMessagesResponse, error) {
	f.listPinnedMessagesRequest = req
	if f.listPinnedMessagesError != nil {
		return nil, f.listPinnedMessagesError
	}
	return f.listPinnedMessagesResponse, nil
}

func (f *fakeMessageClient) TriggerTyping(_ context.Context, req *messagev1.TriggerTypingRequest, _ ...grpc.CallOption) (*messagev1.TriggerTypingResponse, error) {
	f.triggerTypingRequest = req
	if f.triggerTypingError != nil {
		return nil, f.triggerTypingError
	}
	return f.triggerTypingResponse, nil
}

func (f *fakeMessageClient) ListNotificationSettings(_ context.Context, req *messagev1.ListNotificationSettingsRequest, _ ...grpc.CallOption) (*messagev1.ListNotificationSettingsResponse, error) {
	f.listNotificationSettingsRequest = req
	if f.listNotificationSettingsError != nil {
		return nil, f.listNotificationSettingsError
	}
	return f.listNotificationSettingsResponse, nil
}

func (f *fakeMessageClient) UpdateNotificationSetting(_ context.Context, req *messagev1.UpdateNotificationSettingRequest, _ ...grpc.CallOption) (*messagev1.UpdateNotificationSettingResponse, error) {
	f.updateNotificationSettingRequest = req
	if f.updateNotificationSettingError != nil {
		return nil, f.updateNotificationSettingError
	}
	return f.updateNotificationSettingResponse, nil
}

func (f *fakeMessageClient) BulkDeleteMessages(_ context.Context, req *messagev1.BulkDeleteMessagesRequest, _ ...grpc.CallOption) (*messagev1.BulkDeleteMessagesResponse, error) {
	f.bulkDeleteRequest = req
	return f.bulkDeleteResponse, f.bulkDeleteError
}

func (f *fakeMessageClient) SearchMessages(_ context.Context, req *messagev1.SearchMessagesRequest, _ ...grpc.CallOption) (*messagev1.SearchMessagesResponse, error) {
	f.searchRequest = req
	return f.searchResponse, f.searchError
}

func (f *fakeMessageClient) CreateThread(_ context.Context, req *messagev1.CreateThreadRequest, _ ...grpc.CallOption) (*messagev1.CreateThreadResponse, error) {
	f.createThreadReq = req
	return f.createThreadResp, nil
}

func (f *fakeMessageClient) GetThread(_ context.Context, req *messagev1.GetThreadRequest, _ ...grpc.CallOption) (*messagev1.GetThreadResponse, error) {
	f.getThreadReq = req
	return f.getThreadResp, nil
}

func (f *fakeMessageClient) ListThreads(_ context.Context, req *messagev1.ListThreadsRequest, _ ...grpc.CallOption) (*messagev1.ListThreadsResponse, error) {
	f.listThreadsReq = req
	return f.listThreadsResp, nil
}

func (f *fakeMessageClient) UpdateThread(_ context.Context, req *messagev1.UpdateThreadRequest, _ ...grpc.CallOption) (*messagev1.UpdateThreadResponse, error) {
	f.updateThreadReq = req
	return f.updateThreadResp, nil
}

func (f *fakeMessageClient) DeleteThread(_ context.Context, req *messagev1.DeleteThreadRequest, _ ...grpc.CallOption) (*messagev1.DeleteThreadResponse, error) {
	f.deleteThreadReq = req
	return f.deleteThreadResp, nil
}

func (f *fakeMessageClient) JoinThread(_ context.Context, req *messagev1.JoinThreadRequest, _ ...grpc.CallOption) (*messagev1.JoinThreadResponse, error) {
	f.joinThreadReq = req
	return f.joinThreadResp, nil
}

func (f *fakeMessageClient) LeaveThread(_ context.Context, req *messagev1.LeaveThreadRequest, _ ...grpc.CallOption) (*messagev1.LeaveThreadResponse, error) {
	f.leaveThreadReq = req
	return f.leaveThreadResp, nil
}

func (f *fakeMessageClient) RegisterPushToken(_ context.Context, req *messagev1.RegisterPushTokenRequest, _ ...grpc.CallOption) (*messagev1.RegisterPushTokenResponse, error) {
	f.registerPushTokenReq = req
	return f.registerPushTokenResp, f.registerPushTokenErr
}

func (f *fakeMessageClient) UnregisterPushToken(_ context.Context, req *messagev1.UnregisterPushTokenRequest, _ ...grpc.CallOption) (*messagev1.UnregisterPushTokenResponse, error) {
	f.unregisterPushTokenReq = req
	return f.unregisterPushTokenResp, f.unregisterPushTokenErr
}

func (f *fakeMessageClient) ListPushTokens(_ context.Context, req *messagev1.ListPushTokensRequest, _ ...grpc.CallOption) (*messagev1.ListPushTokensResponse, error) {
	f.listPushTokensReq = req
	return f.listPushTokensResp, f.listPushTokensErr
}
