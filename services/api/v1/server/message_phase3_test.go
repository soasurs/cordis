package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
)

func TestAPIMessagePhase3ForwardingAndMapping(t *testing.T) {
	msg := new(messagev1.Message)
	msg.SetId(100)
	msg.SetChannelId(10)
	msg.SetAuthorId(1001)
	msg.SetContent("hello <#77>")
	msg.SetMentionChannelIds([]int64{77})

	author := new(userv1.UserProfile)
	author.SetUserId(1001)
	author.SetUsername("alice")

	thread := new(messagev1.Thread)
	thread.SetId(200)
	thread.SetGuildId(3001)
	thread.SetParentChannelId(10)
	thread.SetName("topic")
	thread.SetJoined(true)

	createResp := new(messagev1.CreateMessageResponse)
	createResp.SetMessage(msg)
	createResp.SetAuthor(author)

	searchResp := new(messagev1.SearchMessagesResponse)
	searchResp.SetMessages([]*messagev1.Message{msg})
	searchResp.SetAuthors([]*userv1.UserProfile{author})
	searchResp.SetNextCursor("next-search")

	bulkResp := new(messagev1.BulkDeleteMessagesResponse)
	bulkResp.SetDeletedMessageIds([]int64{100, 101})

	createThreadResp := new(messagev1.CreateThreadResponse)
	createThreadResp.SetThread(thread)

	listThreadsResp := new(messagev1.ListThreadsResponse)
	listThreadsResp.SetThreads([]*messagev1.Thread{thread})
	listThreadsResp.SetNextCursor("next-thread")

	client := &fakeMessageClient{
		createResponse:     createResp,
		searchResponse:     searchResp,
		bulkDeleteResponse: bulkResp,
		createThreadResp:   createThreadResp,
		listThreadsResp:    listThreadsResp,
	}

	authClient := &fakeAuthenticatorClient{verifyResponse: verifyAccessTokenResponse(1001)}
	apiClient, closeServer := newMessageHTTPClient(t, authClient, client, "access-token")
	defer closeServer()

	// CreateMessage forwards allowed_mentions and returns mention_channel_ids.
	allowed := new(apiv1.AllowedMentions)
	allowed.SetParse([]apiv1.MentionParseType{apiv1.MentionParseType_MENTION_PARSE_TYPE_USERS})
	createReq := new(apiv1.CreateMessageRequest)
	createReq.SetChannelId(10)
	createReq.SetContent("hello <#77>")
	createReq.SetAllowedMentions(allowed)
	created, err := apiClient.CreateMessage(t.Context(), createReq)
	require.NoError(t, err)
	require.True(t, client.createRequest.HasAllowedMentions())
	require.Equal(t, []int64{77}, created.GetMessage().GetMentionChannelIds())

	// BulkDeleteMessages.
	bulkReq := new(apiv1.BulkDeleteMessagesRequest)
	bulkReq.SetChannelId(10)
	bulkReq.SetMessageIds([]int64{100, 101})
	deleted, err := apiClient.BulkDeleteMessages(t.Context(), bulkReq)
	require.NoError(t, err)
	require.Equal(t, []int64{100, 101}, deleted.GetDeletedMessageIds())

	// SearchMessages hydrates authors.
	searchReq := new(apiv1.SearchMessagesRequest)
	searchReq.SetGuildId(3001)
	searchReq.SetQuery("hello")
	searched, err := apiClient.SearchMessages(t.Context(), searchReq)
	require.NoError(t, err)
	require.Equal(t, "next-search", searched.GetNextCursor())
	require.Len(t, searched.GetMessages(), 1)
	require.Equal(t, "alice", searched.GetMessages()[0].GetAuthor().GetUsername())

	// Threads create + list.
	ctReq := new(apiv1.CreateThreadRequest)
	ctReq.SetParentChannelId(10)
	ctReq.SetName("topic")
	ctResp, err := apiClient.CreateThread(t.Context(), ctReq)
	require.NoError(t, err)
	require.Equal(t, int64(200), ctResp.GetThread().GetId())

	ltReq := new(apiv1.ListThreadsRequest)
	ltReq.SetParentChannelId(10)
	ltResp, err := apiClient.ListThreads(t.Context(), ltReq)
	require.NoError(t, err)
	require.Equal(t, "next-thread", ltResp.GetNextCursor())
	require.Len(t, ltResp.GetThreads(), 1)
	require.True(t, ltResp.GetThreads()[0].GetJoined())
}
