package server

import (
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

func messageToProto(message *model.Message) *messagev1.Message {
	result := new(messagev1.Message)
	result.SetId(message.ID)
	result.SetChannelId(message.ChannelID)
	result.SetAuthorId(message.AuthorID)
	result.SetContent(message.Content)
	result.SetType(messagev1.MessageType(message.Type))
	result.SetFlags(message.Flags)
	result.SetReferencedMessageId(message.ReferencedMessageID)
	result.SetReferencedChannelId(message.ReferencedChannelID)
	result.SetAttachments(attachmentsToProto(message.Attachments))
	result.SetEditedAt(message.EditedAt)
	result.SetCreatedAt(message.CreatedAt)
	result.SetUpdatedAt(message.UpdatedAt)
	result.SetRevision(message.Revision)
	result.SetMentionUserIds(message.Mentions.UserIDs)
	result.SetMentionRoleIds(message.Mentions.RoleIDs)
	result.SetMentionChannelIds(message.Mentions.ChannelIDs)
	result.SetMentionEveryone(message.Mentions.Everyone)
	if len(message.Reactions) > 0 {
		reactions := make([]*messagev1.MessageReaction, 0, len(message.Reactions))
		for _, r := range message.Reactions {
			reactions = append(reactions, messageReactionToProto(r))
		}
		result.SetReactions(reactions)
	}
	result.SetPinned(message.Pinned)
	return result
}

func messageReactionToProto(reaction model.MessageReaction) *messagev1.MessageReaction {
	result := new(messagev1.MessageReaction)
	result.SetEmoji(reaction.Emoji)
	result.SetCount(reaction.Count)
	result.SetMe(reaction.Me)
	return result
}

func notificationSettingToProto(setting *model.NotificationSetting) *messagev1.NotificationSetting {
	result := new(messagev1.NotificationSetting)
	result.SetScopeType(messagev1.NotificationScopeType(setting.ScopeType))
	result.SetTargetId(setting.TargetID)
	result.SetNotificationLevel(messagev1.NotificationLevel(setting.NotificationLevel))
	result.SetMuted(setting.Muted)
	result.SetMutedUntil(setting.MutedUntil)
	result.SetSuppressEveryone(setting.SuppressEveryone)
	result.SetSuppressRoles(setting.SuppressRoles)
	result.SetUpdatedAt(setting.UpdatedAt)
	return result
}

func attachmentsToProto(attachments []model.Attachment) []*messagev1.Attachment {
	values := make([]*messagev1.Attachment, 0, len(attachments))
	for _, attachment := range attachments {
		result := new(messagev1.Attachment)
		result.SetAssetId(attachment.AssetID)
		result.SetFilename(attachment.Filename)
		result.SetSize(attachment.Size)
		result.SetContentType(attachment.ContentType)
		result.SetWidth(attachment.Width)
		result.SetHeight(attachment.Height)
		result.SetBlurhash(attachment.Blurhash)
		result.SetUrl(attachment.URL)
		result.SetUrlExpiresAt(attachment.URLExpiresAt)
		values = append(values, result)
	}
	return values
}

func threadToProto(thread *model.Thread) *messagev1.Thread {
	if thread == nil {
		return nil
	}
	result := new(messagev1.Thread)
	result.SetId(thread.ID)
	result.SetGuildId(thread.GuildID)
	result.SetParentChannelId(thread.ParentChannelID)
	result.SetStarterMessageId(thread.StarterMessageID)
	result.SetCreatorUserId(thread.CreatorUserID)
	result.SetName(thread.Name)
	result.SetArchived(thread.Archived)
	result.SetLocked(thread.Locked)
	result.SetAutoArchiveDurationMinutes(thread.AutoArchiveDurationMinutes)
	result.SetMessageCount(thread.MessageCount)
	result.SetMemberCount(thread.MemberCount)
	result.SetLastMessageId(thread.LastMessageID)
	result.SetLastActivityAt(thread.LastActivityAt)
	result.SetCreatedAt(thread.CreatedAt)
	result.SetUpdatedAt(thread.UpdatedAt)
	result.SetJoined(thread.Joined)
	return result
}
