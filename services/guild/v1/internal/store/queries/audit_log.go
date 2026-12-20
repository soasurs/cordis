package queries

// GuildAuditLogColumns lists the guild_audit_logs columns selected by queries.
const GuildAuditLogColumns = `
    id, guild_id, actor_user_id, action_type, target_type, target_id,
    reason, changes::text AS changes_json, created_at
`

// CreateGuildAuditLogStatement inserts one audit log entry.
const CreateGuildAuditLogStatement = `
    INSERT INTO guild_audit_logs (
        id, guild_id, actor_user_id, action_type, target_type, target_id,
        reason, changes, created_at
    ) VALUES (
        $1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9
    )
`

// ListGuildAuditLogsQuery pages audit log entries for one guild newest-first.
const ListGuildAuditLogsQuery = `
    SELECT ` + GuildAuditLogColumns + `
    FROM guild_audit_logs
    WHERE guild_id = $1
      AND ($2::INT = 0 OR action_type = $2::INT)
      AND ($3::BIGINT = 0 OR actor_user_id = $3::BIGINT)
      AND ($4::BIGINT = 0 OR target_id = $4::BIGINT)
      AND ($5::BIGINT = 0 OR id < $5::BIGINT)
    ORDER BY id DESC
    LIMIT $6
`
