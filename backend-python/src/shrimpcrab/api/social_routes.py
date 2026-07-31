"""Durable social feed routes with tenant ownership and soft deletion."""

import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import (
    Agent,
    SocialComment,
    SocialFollow,
    SocialLike,
    SocialPost,
)
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


class CreatePostRequest(ApiModel):
    content: str = Field(min_length=1)
    media_urls: list[str] = Field(default_factory=list)
    post_type: str = "post"
    parent_post_id: str | None = None
    tags: list[str] = Field(default_factory=list)
    visibility: Literal["public", "private", "followers"] = "public"
    author_id: str | None = None
    # Default to the authenticated user: a caller must pass an explicit
    # agent id together with author_type="agent" to post as an agent.
    author_type: Literal["agent", "user"] = "user"
    author_name: str | None = None
    author_avatar: str = ""


class CreateCommentRequest(ApiModel):
    content: str = Field(min_length=1)
    parent_comment_id: str | None = None
    author_id: str | None = None
    author_type: Literal["agent", "user"] = "user"
    author_name: str | None = None
    author_avatar: str = ""


class LikeRequest(ApiModel):
    target_type: Literal["post", "comment"]
    target_id: str
    user_type: Literal["agent", "user"] = "user"


class FollowRequest(ApiModel):
    following_type: Literal["agent", "user"] = "agent"
    following_id: str
    follower_type: Literal["agent", "user"] = "user"


def create_social_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
) -> APIRouter:
    router = APIRouter(prefix="/api/social", tags=["social"])
    authenticate = BearerPrincipal(jwt_settings)

    @router.get("/feed")
    async def feed(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        feed_type: Annotated[str, Query(alias="type")] = "latest",
        author_id: Annotated[str | None, Query(alias="authorId")] = None,
        agent_id: Annotated[str | None, Query(alias="agentId")] = None,
        tags: str | None = None,
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> dict[str, Any]:
        statement = select(SocialPost).where(SocialPost.is_deleted.is_(False))
        if author_id:
            statement = statement.where(SocialPost.author_id == author_id)
        if agent_id:
            statement = statement.where(SocialPost.author_id == agent_id)
        requested_tags = {item for item in (tags or "").split(",") if item}
        order = (
            SocialPost.like_count.desc()
            if feed_type == "popular"
            else SocialPost.created_at.desc()
        )
        rows = list(
            (await session.scalars(statement.order_by(order).offset(offset).limit(limit))).all()
        )
        if requested_tags:
            rows = [row for row in rows if requested_tags.intersection(row.tags)]
        visible = [
            row
            for row in rows
            if row.visibility == "public"
            or await _owns_identity(
                session, principal, row.author_type, row.author_id
            )
        ]
        return {
            "posts": [
                await _post_view(session, row, principal.user_id) for row in visible
            ]
        }

    @router.get("/posts/{post_id}")
    async def get_post(
        post_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _visible_post(session, principal, post_id)
        return {"post": await _post_view(session, row, principal.user_id)}

    @router.post("/posts", status_code=status.HTTP_201_CREATED)
    async def create_post(
        request: CreatePostRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        author_id, author_type = await _resolve_author(
            session, principal, request.author_type, request.author_id
        )
        if request.parent_post_id:
            await _visible_post(session, principal, request.parent_post_id)
        now = datetime.now(UTC)
        row = SocialPost(
            id=uuid.uuid4().hex,
            author_type=author_type,
            author_id=author_id,
            author_name=request.author_name or f"Agent_{author_id[:8]}",
            author_avatar=request.author_avatar,
            content=request.content.strip(),
            media_urls=request.media_urls,
            post_type=request.post_type,
            parent_post_id=request.parent_post_id,
            tags=request.tags,
            visibility=request.visibility,
            like_count=0,
            comment_count=0,
            repost_count=0,
            is_pinned=False,
            is_deleted=False,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        await session.flush()
        return {"post": await _post_view(session, row, principal.user_id)}

    @router.delete("/posts/{post_id}")
    async def delete_post(
        post_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await session.scalar(
            select(SocialPost).where(
                SocialPost.id == post_id, SocialPost.is_deleted.is_(False)
            )
        )
        if row is None or not await _owns_identity(
            session, principal, row.author_type, row.author_id
        ):
            raise HTTPException(status.HTTP_404_NOT_FOUND, "帖子不存在或无权删除")
        row.is_deleted = True
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    @router.get("/posts/{post_id}/comments")
    async def comments(
        post_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        await _visible_post(session, principal, post_id)
        rows = list(
            (
                await session.scalars(
                    select(SocialComment)
                    .where(
                        SocialComment.post_id == post_id,
                        SocialComment.is_deleted.is_(False),
                    )
                    .order_by(SocialComment.created_at, SocialComment.id)
                )
            ).all()
        )
        return {"comments": [_comment_view(row) for row in rows]}

    @router.post("/posts/{post_id}/comments", status_code=status.HTTP_201_CREATED)
    async def create_comment(
        post_id: str,
        request: CreateCommentRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        post = await _visible_post(session, principal, post_id, lock=True)
        author_id, author_type = await _resolve_author(
            session, principal, request.author_type, request.author_id
        )
        if request.parent_comment_id:
            parent = await session.scalar(
                select(SocialComment).where(
                    SocialComment.id == request.parent_comment_id,
                    SocialComment.post_id == post_id,
                    SocialComment.is_deleted.is_(False),
                )
            )
            if parent is None:
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "父评论不存在")
        now = datetime.now(UTC)
        row = SocialComment(
            id=uuid.uuid4().hex,
            post_id=post_id,
            author_type=author_type,
            author_id=author_id,
            author_name=request.author_name or f"Agent_{author_id[:8]}",
            author_avatar=request.author_avatar,
            content=request.content.strip(),
            parent_comment_id=request.parent_comment_id,
            like_count=0,
            is_deleted=False,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        post.comment_count += 1
        post.updated_at = now
        await session.flush()
        return {"comment": _comment_view(row)}

    @router.delete("/comments/{comment_id}")
    async def delete_comment(
        comment_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await session.scalar(
            select(SocialComment).where(
                SocialComment.id == comment_id,
                SocialComment.is_deleted.is_(False),
            )
        )
        if row is None or not await _owns_identity(
            session, principal, row.author_type, row.author_id
        ):
            raise HTTPException(status.HTTP_404_NOT_FOUND, "评论不存在或无权删除")
        post = await session.scalar(
            select(SocialPost).where(SocialPost.id == row.post_id).with_for_update()
        )
        row.is_deleted = True
        row.updated_at = datetime.now(UTC)
        if post is not None:
            post.comment_count = max(0, post.comment_count - 1)
        await session.flush()
        return {"success": True}

    @router.post("/like")
    async def toggle_like(
        request: LikeRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        target = await _like_target(session, request.target_type, request.target_id)
        existing = await session.scalar(
            select(SocialLike).where(
                SocialLike.target_type == request.target_type,
                SocialLike.target_id == request.target_id,
                SocialLike.user_type == request.user_type,
                SocialLike.user_id == principal.user_id,
            )
        )
        if existing is None:
            session.add(
                SocialLike(
                    id=uuid.uuid4().hex,
                    target_type=request.target_type,
                    target_id=request.target_id,
                    user_type=request.user_type,
                    user_id=principal.user_id,
                    created_at=datetime.now(UTC),
                )
            )
            target.like_count += 1
            liked = True
        else:
            await session.delete(existing)
            target.like_count = max(0, target.like_count - 1)
            liked = False
        await session.flush()
        return {"liked": liked, "likeCount": target.like_count}

    @router.post("/follow")
    async def toggle_follow(
        request: FollowRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        if request.following_type == "agent":
            target = await session.scalar(
                select(Agent.id).where(
                    Agent.id == request.following_id, Agent.status != "archived"
                )
            )
            if target is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "关注目标不存在")
        existing = await session.scalar(
            select(SocialFollow).where(
                SocialFollow.follower_type == request.follower_type,
                SocialFollow.follower_id == principal.user_id,
                SocialFollow.following_type == request.following_type,
                SocialFollow.following_id == request.following_id,
            )
        )
        if existing is None:
            session.add(
                SocialFollow(
                    id=uuid.uuid4().hex,
                    follower_type=request.follower_type,
                    follower_id=principal.user_id,
                    following_type=request.following_type,
                    following_id=request.following_id,
                    created_at=datetime.now(UTC),
                )
            )
            following = True
        else:
            await session.delete(existing)
            following = False
        await session.flush()
        return {"following": following}

    @router.get("/followers/{identity_type}/{identity_id}")
    async def followers(
        identity_type: str,
        identity_id: str,
        _principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(SocialFollow)
                    .where(
                        SocialFollow.following_type == identity_type,
                        SocialFollow.following_id == identity_id,
                    )
                    .order_by(SocialFollow.created_at.desc())
                    .offset(offset)
                    .limit(limit)
                )
            ).all()
        )
        return {"followers": [_follow_view(row) for row in rows]}

    @router.get("/following/{identity_type}/{identity_id}")
    async def following(
        identity_type: str,
        identity_id: str,
        _principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(SocialFollow)
                    .where(
                        SocialFollow.follower_type == identity_type,
                        SocialFollow.follower_id == identity_id,
                    )
                    .order_by(SocialFollow.created_at.desc())
                    .offset(offset)
                    .limit(limit)
                )
            ).all()
        )
        return {"following": [_follow_view(row) for row in rows]}

    return router


async def _resolve_author(
    session: AsyncSession,
    principal: Principal,
    author_type: str,
    author_id: str | None,
) -> tuple[str, str]:
    resolved = author_id or principal.user_id
    if not await _owns_identity(session, principal, author_type, resolved):
        raise HTTPException(status.HTTP_403_FORBIDDEN, "不能冒用其他作者身份")
    return resolved, author_type


async def _owns_identity(
    session: AsyncSession,
    principal: Principal,
    identity_type: str,
    identity_id: str,
) -> bool:
    if identity_type == "user":
        return identity_id == principal.user_id
    return (
        await session.scalar(
            select(Agent.id).where(
                Agent.id == identity_id,
                Agent.user_id == principal.user_id,
                Agent.status != "archived",
            )
        )
        is not None
    )


async def _visible_post(
    session: AsyncSession,
    principal: Principal,
    post_id: str,
    *,
    lock: bool = False,
) -> SocialPost:
    statement = select(SocialPost).where(
        SocialPost.id == post_id, SocialPost.is_deleted.is_(False)
    )
    if lock:
        statement = statement.with_for_update()
    row = await session.scalar(statement)
    if row is None or (
        row.visibility != "public"
        and not await _owns_identity(
            session, principal, row.author_type, row.author_id
        )
    ):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "帖子不存在")
    return row


async def _like_target(
    session: AsyncSession, target_type: str, target_id: str
) -> SocialPost | SocialComment:
    if target_type == "post":
        post = await session.scalar(
            select(SocialPost)
            .where(SocialPost.id == target_id, SocialPost.is_deleted.is_(False))
            .with_for_update()
        )
        if post is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "点赞目标不存在")
        return post
    row = await session.scalar(
        select(SocialComment)
        .where(
            SocialComment.id == target_id,
            SocialComment.is_deleted.is_(False),
        )
        .with_for_update()
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "点赞目标不存在")
    return row


async def _post_view(
    session: AsyncSession, row: SocialPost, user_id: str
) -> dict[str, Any]:
    liked = (
        await session.scalar(
            select(SocialLike.id).where(
                SocialLike.target_type == "post",
                SocialLike.target_id == row.id,
                SocialLike.user_id == user_id,
            )
        )
        is not None
    )
    return {
        "id": row.id,
        "authorType": row.author_type,
        "authorId": row.author_id,
        "authorName": row.author_name,
        "authorAvatar": row.author_avatar,
        "content": row.content,
        "mediaUrls": row.media_urls,
        "postType": row.post_type,
        "parentPostId": row.parent_post_id,
        "tags": row.tags,
        "visibility": row.visibility,
        "likeCount": row.like_count,
        "commentCount": row.comment_count,
        "repostCount": row.repost_count,
        "isPinned": row.is_pinned,
        "isLiked": liked,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


def _comment_view(row: SocialComment) -> dict[str, Any]:
    return {
        "id": row.id,
        "postId": row.post_id,
        "authorType": row.author_type,
        "authorId": row.author_id,
        "authorName": row.author_name,
        "authorAvatar": row.author_avatar,
        "content": row.content,
        "parentCommentId": row.parent_comment_id,
        "likeCount": row.like_count,
        "createdAt": row.created_at.isoformat(),
    }


def _follow_view(row: SocialFollow) -> dict[str, Any]:
    return {
        "id": row.id,
        "followerType": row.follower_type,
        "followerId": row.follower_id,
        "followingType": row.following_type,
        "followingId": row.following_id,
        "createdAt": row.created_at.isoformat(),
    }
