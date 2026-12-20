package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	mediav1 "github.com/soasurs/cordis/gen/media/v1"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

const mediaRefSyncTimeout = 5 * time.Second

func (s *guildServer) CreateGuildIconUpload(
	ctx context.Context,
	req *guildv1.CreateGuildIconUploadRequest,
) (*guildv1.CreateGuildIconUploadResponse, error) {
	if err := s.requireManageGuild(ctx, req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	mediaReq := new(mediav1.CreateUploadRequest)
	mediaReq.SetActorUserId(req.GetActorUserId())
	mediaReq.SetExpectedSize(req.GetExpectedSize())
	mediaReq.SetContentType(req.GetContentType())
	purpose := new(mediav1.GuildIconUploadPurpose)
	purpose.SetGuildId(req.GetGuildId())
	mediaReq.SetGuildIcon(purpose)
	if req.HasIdempotencyKey() {
		mediaReq.SetIdempotencyKey(req.GetIdempotencyKey())
	}
	mediaResp, err := s.svcCtx.MediaClient.CreateUpload(ctx, mediaReq)
	if err != nil {
		return nil, err
	}
	resp := new(guildv1.CreateGuildIconUploadResponse)
	resp.SetUploadId(mediaResp.GetUploadId())
	resp.SetPresignedUrl(mediaResp.GetPresignedUrl())
	resp.SetExpiresAt(mediaResp.GetExpiresAt())
	resp.SetRequestHeaders(mediaResp.GetRequestHeaders())
	resp.SetStatus(mediaResp.GetStatus())
	resp.SetIdempotentReplay(mediaResp.GetIdempotentReplay())
	return resp, nil
}

func (s *guildServer) CompleteGuildIconUpload(
	ctx context.Context,
	req *guildv1.CompleteGuildIconUploadRequest,
) (*guildv1.CompleteGuildIconUploadResponse, error) {
	if err := s.requireManageGuild(ctx, req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	asset, err := s.getGuildIconUpload(
		ctx,
		req.GetGuildId(),
		req.GetActorUserId(),
		req.GetUploadId(),
	)
	if err != nil {
		return nil, err
	}
	mediaReq := new(mediav1.CompleteUploadRequest)
	mediaReq.SetActorUserId(req.GetActorUserId())
	mediaReq.SetUploadId(req.GetUploadId())
	mediaResp, err := s.svcCtx.MediaClient.CompleteUpload(ctx, mediaReq)
	if err != nil {
		return nil, err
	}
	if mediaResp.GetAssetId() != asset.GetId() {
		return nil, status.Error(codes.Internal, "media returned an unexpected asset id")
	}
	if err := s.attachGuildIconReference(ctx, req.GetGuildId(), mediaResp.GetAssetId()); err != nil {
		return nil, err
	}

	var updated *model.Guild
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		authority, err := loadMemberAuthority(
			ctx,
			txStore,
			req.GetGuildId(),
			req.GetActorUserId(),
		)
		if err != nil {
			return err
		}
		if !authority.has(PermissionManageGuild) {
			return permissionDenied()
		}
		updated, err = txStore.UpdateGuildIcon(ctx, req.GetGuildId(), mediaResp.GetAssetId())
		if err != nil {
			return err
		}
		auditAt := updated.UpdatedAt
		if auditAt <= 0 {
			auditAt = time.Now().UnixMilli()
		}
		if err := recordAuditLog(
			ctx, txStore, req.GetGuildId(), req.GetActorUserId(),
			guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_GUILD_UPDATE,
			"guild", req.GetGuildId(), "",
			map[string]any{"icon_asset_id": updated.IconAssetID},
			auditAt, s.svcCtx.Snowflake.Generate().Int64(),
		); err != nil {
			return err
		}
		event, err := newGuildUpdatedEvent(updated, s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueEvents(ctx, txStore, []guildEvent{event})
	})
	if err != nil {
		s.reconcileGuildIconReferenceBestEffort(ctx, req.GetGuildId())
		return nil, mapStoreError(err)
	}
	s.syncGuildIconReferenceBestEffort(ctx, req.GetGuildId(), mediaResp.GetAssetId())

	resp := new(guildv1.CompleteGuildIconUploadResponse)
	resp.SetGuild(guildToProto(updated))
	return resp, nil
}

func (s *guildServer) AbortGuildIconUpload(
	ctx context.Context,
	req *guildv1.AbortGuildIconUploadRequest,
) (*guildv1.AbortGuildIconUploadResponse, error) {
	if err := s.requireManageGuild(ctx, req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	if _, err := s.getGuildIconUpload(
		ctx,
		req.GetGuildId(),
		req.GetActorUserId(),
		req.GetUploadId(),
	); err != nil {
		return nil, err
	}
	mediaReq := new(mediav1.AbortUploadRequest)
	mediaReq.SetActorUserId(req.GetActorUserId())
	mediaReq.SetUploadId(req.GetUploadId())
	if _, err := s.svcCtx.MediaClient.AbortUpload(ctx, mediaReq); err != nil {
		return nil, err
	}
	return new(guildv1.AbortGuildIconUploadResponse), nil
}

func (s *guildServer) requireManageGuild(ctx context.Context, guildID, actorUserID int64) error {
	if guildID <= 0 {
		return invalidRequest("guild id is required")
	}
	if actorUserID <= 0 {
		return invalidRequest("actor user id is required")
	}
	return s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		authority, err := loadMemberAuthority(ctx, txStore, guildID, actorUserID)
		if err != nil {
			return err
		}
		if !authority.has(PermissionManageGuild) {
			return permissionDenied()
		}
		return nil
	})
}

func (s *guildServer) getGuildIconUpload(
	ctx context.Context,
	guildID, actorUserID, uploadID int64,
) (*mediav1.Asset, error) {
	if uploadID <= 0 {
		return nil, invalidRequest("upload id is required")
	}
	mediaReq := new(mediav1.GetAssetRequest)
	mediaReq.SetAssetId(uploadID)
	mediaResp, err := s.svcCtx.MediaClient.GetAsset(ctx, mediaReq)
	if err != nil {
		return nil, err
	}
	asset := mediaResp.GetAsset()
	if asset.GetKind() != mediav1.AssetKind_ASSET_KIND_GUILD_ICON ||
		asset.GetCreatedByUserId() != actorUserID ||
		asset.GetSubjectId() != guildID {
		return nil, status.Error(codes.PermissionDenied, "upload is not this Guild's icon")
	}
	return asset, nil
}

func (s *guildServer) attachGuildIconReference(ctx context.Context, guildID, assetID int64) error {
	req := new(mediav1.AttachAssetReferencesRequest)
	req.SetOwnerType(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_GUILD_ICON)
	req.SetOwnerId(guildID)
	req.SetAssetIds([]int64{assetID})
	_, err := s.svcCtx.MediaClient.AttachAssetReferences(ctx, req)
	return err
}

func (s *guildServer) reconcileGuildIconReferenceBestEffort(ctx context.Context, guildID int64) {
	syncCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mediaRefSyncTimeout)
	defer cancel()
	guild, err := s.svcCtx.Store.GetGuild(syncCtx, guildID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			s.syncGuildIconReferenceBestEffort(ctx, guildID, 0)
			return
		}
		logx.WithContext(ctx).Errorw("reload guild for icon reference reconciliation",
			logx.Field("guild_id", guildID),
			logx.Field("err", err),
		)
		return
	}
	s.syncGuildIconReferenceBestEffort(ctx, guildID, guild.IconAssetID)
}

func (s *guildServer) syncGuildIconReferenceBestEffort(ctx context.Context, guildID, assetID int64) {
	syncCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mediaRefSyncTimeout)
	defer cancel()
	req := new(mediav1.SyncAssetReferencesRequest)
	req.SetOwnerType(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_GUILD_ICON)
	req.SetOwnerId(guildID)
	if assetID > 0 {
		req.SetAssetIds([]int64{assetID})
	}
	if _, err := s.svcCtx.MediaClient.SyncAssetReferences(syncCtx, req); err != nil {
		logx.WithContext(ctx).Errorw("sync guild icon reference",
			logx.Field("guild_id", guildID),
			logx.Field("asset_id", assetID),
			logx.Field("err", err),
		)
	}
}
