package server

type dmChannelsPayload struct {
	UserID         int64 `json:"uid"`
	LastActivityAt int64 `json:"act"`
	ID             int64 `json:"id"`
}

type reactionUsersPayload struct {
	CallerUserID   int64  `json:"uid"`
	ChannelID      int64  `json:"cid"`
	MessageID      int64  `json:"mid"`
	Emoji          string `json:"e"`
	AfterCreatedAt int64  `json:"at"`
	AfterUserID    int64  `json:"auid"`
}

type messageSearchPayload struct {
	UserID         int64  `json:"uid"`
	GuildID        int64  `json:"gid,omitempty"`
	ChannelID      int64  `json:"cid,omitempty"`
	Query          string `json:"q"`
	AuthorID       int64  `json:"aid,omitempty"`
	HasAttachments bool   `json:"att,omitempty"`
	BeforeID       int64  `json:"bid"`
}

type channelThreadsPayload struct {
	UserID               int64 `json:"uid"`
	ParentChannelID      int64 `json:"pcid"`
	Archived             bool  `json:"arc,omitempty"`
	BeforeLastActivityAt int64 `json:"act"`
	BeforeID             int64 `json:"bid"`
}

func readCursor(has bool, value string) (string, error) {
	if !has {
		return "", nil
	}
	if value == "" {
		return "", invalidRequest("cursor is invalid")
	}
	return value, nil
}
