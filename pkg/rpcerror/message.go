package rpcerror

const (
	MessageDomain = "message.cordis"

	MessageNotFound              = "message_not_found"
	MessagePermissionDenied      = "message_permission_denied"
	MessageInvalidRequest        = "message_invalid_request"
	MessageDmRequiresFriendship  = "dm_requires_friendship"
	MessageResourceLimitExceeded = "message_resource_limit_exceeded"
	MessageIdempotencyKeyReused  = "message_idempotency_key_reused"
	MessageSlowmodeActive        = "slowmode_active"
)
