package server

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
)

func TestReadyGuildSerializesExtendedRoleAndChannelMetadata(t *testing.T) {
	guild := new(guildv1.Guild)
	guild.SetId(10)
	guild.SetOwnerId(1001)
	guild.SetName("Cordis")

	role := new(guildv1.GuildRole)
	role.SetId(20)
	role.SetGuildId(10)
	role.SetName("mod")
	role.SetPermissions(4096)
	role.SetColor(0x112233)
	role.SetHoist(true)
	role.SetMentionable(true)

	channel := new(guildv1.GuildChannel)
	channel.SetId(30)
	channel.SetGuildId(10)
	channel.SetName("general")
	channel.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT)
	channel.SetRateLimitPerUser(15)
	channel.SetNsfw(true)

	ready := new(guildv1.ReadyGuild)
	ready.SetGuild(guild)
	ready.SetRoles([]*guildv1.GuildRole{role})
	ready.SetChannels([]*guildv1.GuildChannel{channel})

	encoded, err := json.Marshal(readyGuildValues([]*guildv1.ReadyGuild{ready}))
	require.NoError(t, err)

	var decoded []map[string]any
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Len(t, decoded, 1)

	roles := decoded[0]["roles"].([]any)
	roleObj := roles[0].(map[string]any)
	require.Equal(t, float64(0x112233), roleObj["color"])
	require.Equal(t, true, roleObj["hoist"])
	require.Equal(t, true, roleObj["mentionable"])

	channels := decoded[0]["channels"].([]any)
	channelObj := channels[0].(map[string]any)
	require.Equal(t, float64(15), channelObj["rate_limit_per_user"])
	require.Equal(t, true, channelObj["nsfw"])
}
