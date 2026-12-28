"""浏览器隔离管理器、多平台抓取器与交互式登录入口（PEP 562 按需惰性导出，消除 59 文件循环导入与冷启动开销）。"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any
import importlib

if TYPE_CHECKING:
    from .account_hub import (
        do_follow,
        fetch_account_works,
        fetch_dm_conversations,
        fetch_dm_history,
        fetch_douyin_account_works_api,
        fetch_follows,
        send_dm,
        send_dm_api,
    )
    from .bili_fetcher import (
        fetch_bili_comments,
        fetch_bili_home_feed,
        fetch_bili_search,
        fetch_bili_self_profile,
        fetch_bili_videos,
        post_bili_comment,
    )
    from .channels_fetcher import (
        fetch_channels_comments,
        fetch_channels_self_profile,
        fetch_channels_works,
        post_channels_comment,
    )
    from .douyin_secure_api import douyin_secure_post_api, douyin_secure_search_api
    from .facebook_actions import (
        do_facebook_follow,
        do_facebook_group_membership,
        do_facebook_like,
        do_facebook_share,
        post_facebook_comment,
        send_facebook_dm,
    )
    from .facebook_fetcher import (
        fetch_facebook_comments,
        fetch_facebook_dm_conversations,
        fetch_facebook_dm_history,
        fetch_facebook_entities_search,
        fetch_facebook_follows,
        fetch_facebook_groups,
        fetch_facebook_home_feed,
        fetch_facebook_pages,
        fetch_facebook_post_detail,
        fetch_facebook_search,
        fetch_facebook_self_profile,
        fetch_facebook_user_posts,
    )
    from .fetcher import (
        fetch_comments,
        fetch_creator_comments,
        fetch_creator_danmaku,
        fetch_danmaku,
        fetch_douyin_home_feed,
        fetch_douyin_search,
        fetch_self_profile,
        fetch_videos,
        post_comment_browser,
    )
    from .identity import Identity, fingerprint_script, generate_identity_fields, seed_from_id
    from .ig_fetcher import (
        fetch_ig_comments,
        fetch_ig_home_feed,
        fetch_ig_posts,
        fetch_ig_search,
        fetch_ig_self_profile,
        post_ig_comment,
    )
    from .ks_fetcher import (
        fetch_ks_comments,
        fetch_ks_creator_profile,
        fetch_ks_home_feed,
        fetch_ks_search,
        fetch_ks_self_profile,
        fetch_ks_video_detail,
        fetch_ks_videos,
        post_ks_comment,
    )
    from .login import (
        interactive_bilibili_creator_login,
        interactive_bilibili_login,
        interactive_channels_creator_login,
        interactive_channels_login,
        interactive_creator_login,
        interactive_facebook_creator_login,
        interactive_facebook_login,
        interactive_instagram_creator_login,
        interactive_instagram_login,
        interactive_ks_creator_login,
        interactive_ks_login,
        interactive_login,
        interactive_rednote_creator_login,
        interactive_rednote_login,
        interactive_tiktok_login,
        interactive_twitter_creator_login,
        interactive_twitter_login,
        interactive_xhs_creator_login,
        interactive_xhs_login,
        interactive_youtube_creator_login,
        interactive_youtube_login,
    )
    from .manager import BrowserManager, cookie_string_to_state
    from .rednote_fetcher import (
        fetch_rednote_comments,
        fetch_rednote_creator_published,
        fetch_rednote_favorite_boards,
        fetch_rednote_favorites,
        fetch_rednote_home_feed,
        fetch_rednote_note_detail,
        fetch_rednote_notes,
        fetch_rednote_search,
        fetch_rednote_self_profile,
    )
    from .tiktok_fetcher import fetch_tiktok_home_feed
    from .twitter_actions import (
        do_twitter_follow,
        do_twitter_like,
        do_twitter_retweet,
        post_twitter_comment,
        send_twitter_dm,
    )
    from .twitter_fetcher import (
        fetch_twitter_comments,
        fetch_twitter_dm_conversations,
        fetch_twitter_dm_history,
        fetch_twitter_follows,
        fetch_twitter_home_feed,
        fetch_twitter_search,
        fetch_twitter_self_profile,
        fetch_twitter_tweet_detail,
        fetch_twitter_user_tweets,
        fetch_twitter_users,
    )
    from .xhs_fetcher import (
        fetch_creator_published,
        fetch_xhs_comments,
        fetch_xhs_creator_profile,
        fetch_xhs_favorite_boards,
        fetch_xhs_favorites,
        fetch_xhs_home_feed,
        fetch_xhs_note_detail,
        fetch_xhs_notes,
        fetch_xhs_search,
        fetch_xhs_self_profile,
    )
    from .youtube_actions import (
        do_youtube_change_profile_name,
        do_youtube_like_comment,
        do_youtube_like_video,
        do_youtube_subscribe,
        do_youtube_warmup,
        do_youtube_watch_video,
        post_youtube_comment,
    )
    from .youtube_fetcher import (
        fetch_youtube_channel_videos,
        fetch_youtube_channels_search,
        fetch_youtube_comments,
        fetch_youtube_home_feed,
        fetch_youtube_managed_channels,
        fetch_youtube_search,
        fetch_youtube_self_profile,
        fetch_youtube_subscriptions,
        fetch_youtube_video_detail,
        switch_youtube_active_channel,
    )

_EXPORT_MODULES: dict[str, str] = {
    # identity
    "Identity": ".identity",
    "generate_identity_fields": ".identity",
    "seed_from_id": ".identity",
    "fingerprint_script": ".identity",
    # manager
    "BrowserManager": ".manager",
    "cookie_string_to_state": ".manager",
    # login
    "interactive_login": ".login",
    "interactive_creator_login": ".login",
    "interactive_xhs_login": ".login",
    "interactive_xhs_creator_login": ".login",
    "interactive_rednote_login": ".login",
    "interactive_rednote_creator_login": ".login",
    "interactive_ks_login": ".login",
    "interactive_ks_creator_login": ".login",
    "interactive_channels_login": ".login",
    "interactive_channels_creator_login": ".login",
    "interactive_tiktok_login": ".login",
    "interactive_bilibili_login": ".login",
    "interactive_bilibili_creator_login": ".login",
    "interactive_instagram_login": ".login",
    "interactive_instagram_creator_login": ".login",
    "interactive_twitter_login": ".login",
    "interactive_twitter_creator_login": ".login",
    "interactive_facebook_login": ".login",
    "interactive_facebook_creator_login": ".login",
    "interactive_youtube_login": ".login",
    "interactive_youtube_creator_login": ".login",
    # fetcher (douyin)
    "fetch_videos": ".fetcher",
    "fetch_douyin_search": ".fetcher",
    "fetch_douyin_home_feed": ".fetcher",
    "fetch_comments": ".fetcher",
    "fetch_creator_comments": ".fetcher",
    "fetch_danmaku": ".fetcher",
    "fetch_creator_danmaku": ".fetcher",
    "fetch_self_profile": ".fetcher",
    "post_comment_browser": ".fetcher",
    # xhs_fetcher
    "fetch_xhs_notes": ".xhs_fetcher",
    "fetch_xhs_search": ".xhs_fetcher",
    "fetch_xhs_home_feed": ".xhs_fetcher",
    "fetch_xhs_note_detail": ".xhs_fetcher",
    "fetch_xhs_comments": ".xhs_fetcher",
    "fetch_xhs_self_profile": ".xhs_fetcher",
    "fetch_xhs_creator_profile": ".xhs_fetcher",
    "fetch_creator_published": ".xhs_fetcher",
    "fetch_xhs_favorite_boards": ".xhs_fetcher",
    "fetch_xhs_favorites": ".xhs_fetcher",
    # rednote_fetcher
    "fetch_rednote_notes": ".rednote_fetcher",
    "fetch_rednote_search": ".rednote_fetcher",
    "fetch_rednote_home_feed": ".rednote_fetcher",
    "fetch_rednote_note_detail": ".rednote_fetcher",
    "fetch_rednote_comments": ".rednote_fetcher",
    "fetch_rednote_self_profile": ".rednote_fetcher",
    "fetch_rednote_creator_published": ".rednote_fetcher",
    "fetch_rednote_favorite_boards": ".rednote_fetcher",
    "fetch_rednote_favorites": ".rednote_fetcher",
    # ks_fetcher
    "fetch_ks_search": ".ks_fetcher",
    "fetch_ks_home_feed": ".ks_fetcher",
    "fetch_ks_videos": ".ks_fetcher",
    "fetch_ks_video_detail": ".ks_fetcher",
    "fetch_ks_comments": ".ks_fetcher",
    "fetch_ks_self_profile": ".ks_fetcher",
    "fetch_ks_creator_profile": ".ks_fetcher",
    "post_ks_comment": ".ks_fetcher",
    # channels_fetcher
    "fetch_channels_works": ".channels_fetcher",
    "fetch_channels_comments": ".channels_fetcher",
    "fetch_channels_self_profile": ".channels_fetcher",
    "post_channels_comment": ".channels_fetcher",
    # tiktok_fetcher
    "fetch_tiktok_home_feed": ".tiktok_fetcher",
    # bili_fetcher
    "fetch_bili_videos": ".bili_fetcher",
    "fetch_bili_search": ".bili_fetcher",
    "fetch_bili_home_feed": ".bili_fetcher",
    "fetch_bili_comments": ".bili_fetcher",
    "fetch_bili_self_profile": ".bili_fetcher",
    "post_bili_comment": ".bili_fetcher",
    # ig_fetcher
    "fetch_ig_posts": ".ig_fetcher",
    "fetch_ig_search": ".ig_fetcher",
    "fetch_ig_home_feed": ".ig_fetcher",
    "fetch_ig_comments": ".ig_fetcher",
    "fetch_ig_self_profile": ".ig_fetcher",
    "post_ig_comment": ".ig_fetcher",
    # twitter_fetcher & twitter_actions
    "fetch_twitter_user_tweets": ".twitter_fetcher",
    "fetch_twitter_search": ".twitter_fetcher",
    "fetch_twitter_home_feed": ".twitter_fetcher",
    "fetch_twitter_tweet_detail": ".twitter_fetcher",
    "fetch_twitter_comments": ".twitter_fetcher",
    "fetch_twitter_self_profile": ".twitter_fetcher",
    "fetch_twitter_users": ".twitter_fetcher",
    "fetch_twitter_follows": ".twitter_fetcher",
    "fetch_twitter_dm_conversations": ".twitter_fetcher",
    "fetch_twitter_dm_history": ".twitter_fetcher",
    "post_twitter_comment": ".twitter_actions",
    "do_twitter_like": ".twitter_actions",
    "do_twitter_retweet": ".twitter_actions",
    "do_twitter_follow": ".twitter_actions",
    "send_twitter_dm": ".twitter_actions",
    # facebook_fetcher & facebook_actions
    "fetch_facebook_user_posts": ".facebook_fetcher",
    "fetch_facebook_search": ".facebook_fetcher",
    "fetch_facebook_home_feed": ".facebook_fetcher",
    "fetch_facebook_entities_search": ".facebook_fetcher",
    "fetch_facebook_post_detail": ".facebook_fetcher",
    "fetch_facebook_comments": ".facebook_fetcher",
    "fetch_facebook_self_profile": ".facebook_fetcher",
    "fetch_facebook_pages": ".facebook_fetcher",
    "fetch_facebook_groups": ".facebook_fetcher",
    "fetch_facebook_follows": ".facebook_fetcher",
    "fetch_facebook_dm_conversations": ".facebook_fetcher",
    "fetch_facebook_dm_history": ".facebook_fetcher",
    "post_facebook_comment": ".facebook_actions",
    "do_facebook_like": ".facebook_actions",
    "do_facebook_share": ".facebook_actions",
    "do_facebook_follow": ".facebook_actions",
    "do_facebook_group_membership": ".facebook_actions",
    "send_facebook_dm": ".facebook_actions",
    # youtube_fetcher & youtube_actions
    "fetch_youtube_channel_videos": ".youtube_fetcher",
    "fetch_youtube_search": ".youtube_fetcher",
    "fetch_youtube_home_feed": ".youtube_fetcher",
    "fetch_youtube_channels_search": ".youtube_fetcher",
    "fetch_youtube_video_detail": ".youtube_fetcher",
    "fetch_youtube_comments": ".youtube_fetcher",
    "fetch_youtube_self_profile": ".youtube_fetcher",
    "fetch_youtube_managed_channels": ".youtube_fetcher",
    "fetch_youtube_subscriptions": ".youtube_fetcher",
    "switch_youtube_active_channel": ".youtube_fetcher",
    "post_youtube_comment": ".youtube_actions",
    "do_youtube_like_video": ".youtube_actions",
    "do_youtube_like_comment": ".youtube_actions",
    "do_youtube_subscribe": ".youtube_actions",
    "do_youtube_watch_video": ".youtube_actions",
    "do_youtube_warmup": ".youtube_actions",
    "do_youtube_change_profile_name": ".youtube_actions",
    # account_hub & douyin_secure_api
    "fetch_account_works": ".account_hub",
    "fetch_douyin_account_works_api": ".account_hub",
    "fetch_follows": ".account_hub",
    "fetch_dm_conversations": ".account_hub",
    "fetch_dm_history": ".account_hub",
    "do_follow": ".account_hub",
    "send_dm": ".account_hub",
    "send_dm_api": ".account_hub",
    "douyin_secure_post_api": ".douyin_secure_api",
    "douyin_secure_search_api": ".douyin_secure_api",
}

__all__ = list(_EXPORT_MODULES.keys())


def __getattr__(name: str) -> Any:
    mod_name = _EXPORT_MODULES.get(name)
    if mod_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod = importlib.import_module(mod_name, __name__)
    val = getattr(mod, name)
    globals()[name] = val
    return val


def __dir__() -> list[str]:
    return sorted(set(globals().keys()) | set(__all__))
