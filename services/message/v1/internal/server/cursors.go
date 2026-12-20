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

func readCursor(has bool, value string) (string, error) {
	if !has {
		return "", nil
	}
	if value == "" {
		return "", invalidRequest("cursor is invalid")
	}
	return value, nil
}
