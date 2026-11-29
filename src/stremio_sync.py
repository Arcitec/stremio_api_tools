#!/usr/bin/env python3
"""
Stremio Library & Watch Activity Sync Reference Implementation
==============================================================
Incrementally synchronizes a Stremio profile's `libraryItem` collection to
`<output_dir>/<profile_id>/stremio_data.json`, with batching, rate-limit pauses,
atomic crash-safe checkpoints, and multi-profile support.

Profile Resolution & Sync Flow
------------------------------
Stremio determines which profile's library to access from the `authKey` provided
to datastore RPCs (`datastoreMeta` / `datastoreGet`):
  1. `get_user()` fetches the user/account document for the supplied `authKey` token.
  2. `resolve_profiles()` and `match_profile()` parse `premiumPrefs.userProfiles`
     and select the target profile (defaulting to the profile belonging to the
     supplied `authKey`).
  3. `try_cached_profile_key()` reuses any cached sub-profile `authKey` from
     the profile's `stremio_data.json` while it remains valid; otherwise
     `authenticate_profile()` uses the master account `authKey` to mint a new
     profile-scoped `authKey`.
  4. `sync_to_json()` uses that profile-scoped `authKey` for `datastoreMeta`
     and `datastoreGet`, storing incremental state per `<profile_id>`.
"""

import argparse
import base64
import copy
import json
import math
import os
import threading
import time
import zlib
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

import requests

# WARNING: Batch size is technically not limited on the server-side, but they may
# return errors if their response ends up being too big. The default 500 is safe.
API_BASE = "https://api.strem.io/api"
DEFAULT_OUTPUT_DIR = Path("output")
DEFAULT_BATCH_SIZE = 500
DEFAULT_SLEEP_SECONDS = 1.0
# NOTE: Tuned so dead connections fail fast while large responses have sufficient time.
DEFAULT_RPC_TIMEOUT: tuple[float, float] = (20.0, 120.0)
MAX_WATCHED_BITFIELD_BYTES = 65536

_RPC_SESSION: requests.Session | None = None
_RPC_SESSION_LOCK = threading.Lock()


def _get_rpc_session() -> requests.Session:
    """Return the lazily initialized module-level `requests.Session` singleton."""
    global _RPC_SESSION
    if _RPC_SESSION is None:
        with _RPC_SESSION_LOCK:
            if _RPC_SESSION is None:
                _RPC_SESSION = requests.Session()
    return _RPC_SESSION


class DebugMode(Enum):
    """Controls whether API debug logs redact sensitive fields or write raw responses."""

    SANITIZED = "sanitized"
    DANGEROUS = "dangerous"


@dataclass
class StremioProfile:
    """Represents a Stremio user profile discovered via `getUser`."""

    id: str
    name: str
    has_pin: bool
    main: bool
    auth_key: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class SyncResult:
    """Summary of a `sync_to_json` run."""

    profile: StremioProfile
    output_path: Path
    resumed: bool
    datastore_meta_updated: int
    fetched_this_run: int
    remaining_count: int
    purged_count: int
    library_count: int
    activity_count: int
    account_debug_dir: Path | None = None
    profile_debug_dir: Path | None = None


def save_atomic(path: Path, data: Any) -> None:
    """
    Write JSON data atomically by writing to a sibling `.tmp` file first and
    renaming it over the target path. Prevents corrupted JSON files if the
    process is interrupted with Ctrl-C or loses power mid-write.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    tmp_path.replace(path)


def stremio_rpc(
    method: str,
    payload: dict[str, Any],
    debug_mode: DebugMode | None = None,
    debug_dir: Path | None = None,
    session: requests.Session | None = None,
    timeout: float | tuple[float, float] | None = DEFAULT_RPC_TIMEOUT,
) -> Any:
    """
    Execute a Stremio JSON-over-HTTPS RPC call and unwrap the `result` envelope.

    Uses a shared `requests.Session` singleton by default so sequential RPC calls
    (such as multi-batch `datastoreGet` loops) reuse keep-alive connections.

    `timeout` accepts a float (total socket timeout in seconds), a
    `(connect_timeout, read_timeout)` tuple, or `None` to disable timeouts.

    When both `debug_mode` and `debug_dir` are provided, responses are written
    immediately as each request completes (so logs are preserved even if a
    multi-batch sync is aborted or crashes):
      - `DebugMode.SANITIZED`: `<debug_dir>/api_<unixtime_usec>_<method>.json`
      - `DebugMode.DANGEROUS`: `<debug_dir>/api_<unixtime_usec>_<method>_dangerous.json`
    """
    active_session = session or _get_rpc_session()
    response = active_session.post(
        f"{API_BASE}/{method}",
        json=payload,
        timeout=timeout,
    )
    response.raise_for_status()
    raw_data = response.json()

    if debug_mode is not None and debug_dir is not None:
        unixtime_usec: int = time.time_ns() // 1_000  # Microseconds.
        safe_method = method.replace("/", "_")
        suffix = "_dangerous" if debug_mode == DebugMode.DANGEROUS else ""
        debug_path = debug_dir / f"api_{unixtime_usec}_{safe_method}{suffix}.json"

        if debug_mode == DebugMode.DANGEROUS:
            save_atomic(debug_path, raw_data)
        else:

            def sanitize_user_info(user_info: Any) -> None:
                if not isinstance(user_info, dict):
                    return

                # Map real profile IDs to deterministic placeholders so `_id`,
                # `parent_id`, and `userProfiles` keys remain referentially consistent.
                id_map: dict[str, str] = {}
                premium_prefs = user_info.get("premiumPrefs")
                if isinstance(premium_prefs, dict):
                    raw_profiles = premium_prefs.get("userProfiles")
                    if isinstance(raw_profiles, dict):
                        sanitized_profiles: dict[str, Any] = {}
                        for idx, (profile_id, profile_data) in enumerate(
                            raw_profiles.items()
                        ):
                            placeholder = f"ANONYMOUS_PROFILE_{idx}"
                            id_map[profile_id] = placeholder
                            if (
                                isinstance(profile_data, dict)
                                and "name" in profile_data
                            ):
                                profile_data["name"] = f"Anonymous Profile {idx}"
                            sanitized_profiles[placeholder] = profile_data
                        premium_prefs["userProfiles"] = sanitized_profiles

                if isinstance(user_info.get("_id"), str):
                    user_info["_id"] = id_map.get(user_info["_id"], "ANONYMOUS")
                if isinstance(user_info.get("parent_id"), str):
                    user_info["parent_id"] = id_map.get(
                        user_info["parent_id"], "ANONYMOUS_PARENT"
                    )
                if "email" in user_info:
                    user_info["email"] = "anonymous@example.com"

            # Make a copy so we don't mutate the actual response data.
            sanitized = copy.deepcopy(raw_data)

            # Strip sensitive account identifiers and profile session keys before saving debug logs.
            result = sanitized.get("result")
            if isinstance(result, dict):
                if method == "getUser":
                    sanitize_user_info(result)
                elif method == "premiumPrefs/authenticateProfile":
                    if "authKey" in result:
                        result["authKey"] = "REDACTED"
                    sanitize_user_info(result.get("user"))

            save_atomic(debug_path, sanitized)

    if raw_data.get("error"):
        raise RuntimeError(f"Stremio API error on {method}: {raw_data['error']}")
    return raw_data.get("result")


def get_user(
    auth_key: str,
    debug_mode: DebugMode | None = None,
    debug_dir: Path | None = None,
) -> dict[str, Any]:
    """
    Fetch the Stremio user document for `auth_key` (either the root account
    document for a master token, or the sub-profile document for a scoped token).
    """
    result = stremio_rpc(
        "getUser",
        {"type": "GetUser", "authKey": auth_key},
        debug_mode=debug_mode,
        debug_dir=debug_dir,
    )
    if not isinstance(result, dict):
        raise TypeError(f"Unexpected response from getUser: {result!r}")
    return result


def resolve_profiles(
    user: dict[str, Any],
    account_auth_key: str | None = None,
) -> list[StremioProfile]:
    """
    Parse all profiles from a `getUser` result, sorted with the main profile first.

    Every account token (master or sub-profile) receives the full
    `premiumPrefs.userProfiles` map in `getUser`. When `account_auth_key` is
    provided, the profile matching `user["_id"]` (the main profile for a master
    token, or the active sub-profile for a sub-profile token) gets `auth_key`
    populated immediately.

    Note: Sub-profile tokens can inspect all profiles on the account, but cannot
    switch to other profiles; only a master account token can authenticate
    sub-profiles via `authenticate_profile()`.
    """

    def require_str(
        mapping: dict[str, Any],
        field_name: str,
        *,
        strip: bool = True,
        allow_empty: bool = False,
    ) -> str:
        value = mapping.get(field_name)
        if not isinstance(value, str):
            raise TypeError(f"Unexpected {field_name!r} in getUser: {value!r}")
        result = value.strip() if strip else value
        if not allow_empty and not result:
            raise TypeError(f"Empty {field_name!r} in getUser: {value!r}")
        return result

    def require_dict(mapping: dict[str, Any], field_name: str) -> dict[str, Any]:
        value = mapping.get(field_name)
        if not isinstance(value, dict):
            raise TypeError(f"Unexpected {field_name!r} in getUser: {value!r}")
        return value

    # `_id` is whichever profile the token belongs to. For sub-profile tokens,
    # `parent_id` holds the main account profile ID; for master tokens,
    # `parent_id` is absent and `_id` itself is the main profile.
    user_id = require_str(user, "_id")
    main_profile_id = require_str(user, "parent_id") if "parent_id" in user else user_id

    # Generate a list of available profiles.
    premium_prefs = require_dict(user, "premiumPrefs")
    raw_profiles = require_dict(premium_prefs, "userProfiles")

    if not raw_profiles:
        raise RuntimeError(
            "Stremio getUser response contained an empty 'userProfiles' map."
        )

    profiles: list[StremioProfile] = []
    for profile_id, info in raw_profiles.items():
        if not isinstance(profile_id, str) or not (
            clean_profile_id := profile_id.strip()
        ):
            raise TypeError(f"Unexpected profile ID in 'userProfiles': {profile_id!r}")
        if not isinstance(info, dict):
            raise TypeError(
                f"Unexpected profile entry for {clean_profile_id!r}: {info!r}"
            )

        profile_name = (
            require_str(info, "name", allow_empty=True) if "name" in info else ""
        ) or "Stremio"

        profiles.append(
            StremioProfile(
                id=clean_profile_id,
                name=profile_name,
                has_pin=(info.get("hasPin") is True),
                main=(clean_profile_id == main_profile_id),
                auth_key=(
                    # NOTE: We normalize empty `account_auth_key` strings to None.
                    (account_auth_key or None) if clean_profile_id == user_id else None
                ),
            )
        )

    if not any(p.main for p in profiles):
        raise RuntimeError(
            f"Stremio getUser response did not contain main profile {main_profile_id!r} in 'userProfiles'."
        )
    if not any(p.id == user_id for p in profiles):
        raise RuntimeError(
            f"Stremio getUser response did not contain active profile {user_id!r} in 'userProfiles'."
        )

    # Ensure main profile is always first, while preserving order of the others.
    profiles.sort(key=lambda p: p.main, reverse=True)
    return profiles


def match_profile(
    profiles: list[StremioProfile],
    selector: str | None = None,
) -> StremioProfile:
    """
    Resolve a profile selector (by exact ID first, then case-insensitive display name).
    When `selector` is `None` or blank, defaults to the single profile with
    `auth_key` populated (falling back to `profiles[0]` if none have a key).
    """
    if not profiles:
        raise ValueError("No profiles available to select from.")

    if selector is not None and not isinstance(selector, str):
        raise TypeError(f"Unexpected profile selector type: {selector!r}")

    needle = selector.strip() if selector is not None else ""

    # Auto-detect when no selector provided.
    if not needle:
        has_key = [p for p in profiles if p.auth_key]
        if len(has_key) == 1:
            return has_key[0]
        if len(has_key) > 1:
            ids = ", ".join(f"{p.name!r} ({p.id})" for p in has_key)
            raise ValueError(
                f"Multiple profiles have an auth key set; specify a profile explicitly: {ids}"
            )
        return profiles[0]

    # Search by exact ID first, then case-insensitive display name.
    folded = needle.casefold()
    matches = [p for p in profiles if p.id == needle] or [
        p for p in profiles if p.name.casefold() == folded
    ]

    if not matches:
        available = ", ".join(f"{p.name!r} ({p.id})" for p in profiles)
        raise ValueError(
            f"Profile {selector!r} not found. Available profiles: {available}"
        )
    if len(matches) > 1:
        ids = ", ".join(p.id for p in matches)
        raise ValueError(
            f"Multiple profiles match name {selector!r}; specify profile ID instead: {ids}"
        )

    return matches[0]


def try_cached_profile_key(
    cached_key: Any,
    expected_profile_id: str,
    debug_mode: DebugMode | None = None,
    debug_dir: Path | None = None,
) -> str | None:
    """
    Validate a previously cached sub-profile `authKey` against `getUser` and
    return it if still accepted for `expected_profile_id`.

    Why sub-profile keys must be cached and reused:
    -----------------------------------------------
    Every call to `premiumPrefs/authenticateProfile` mints a brand-new session
    token in Stremio's server database rather than returning an existing one.
    Re-authenticating on every sync run would flood Stremio's backend with
    orphaned tokens and force PIN entry on every execution for PIN-protected
    profiles. Persisting the sub-profile `authKey` in the profile's
    `stremio_data.json` and probing it here lets incremental syncs reuse the
    same session token for as long as it remains valid.

    Returns `None` when `cached_key` is missing, malformed, rejected by Stremio
    (expired/revoked token), or belongs to a different profile ID. Transient
    network errors and 5xx server failures are re-raised rather than treated as
    token expiration, so temporary outages do not trigger redundant logins.
    """
    if not isinstance(cached_key, str) or not (clean_key := cached_key.strip()):
        return None

    try:
        cached_user = get_user(clean_key, debug_mode=debug_mode, debug_dir=debug_dir)
    except requests.HTTPError as exc:
        # Check for HTTP 401 Unauthorized / 403 Forbidden.
        if exc.response is not None and exc.response.status_code in (401, 403):
            return None
        # Re-raise unexpected errors.
        raise
    except (RuntimeError, TypeError):
        # Treat expected parsing/data-related errors as "invalid key".
        return None

    return clean_key if cached_user.get("_id") == expected_profile_id else None


def authenticate_profile(
    account_auth_key: str,
    profile: StremioProfile,
    pin: str | None = None,
    debug_mode: DebugMode | None = None,
    debug_dir: Path | None = None,
) -> None:
    """
    Populate `profile.auth_key` in place with a profile-scoped session token
    to be used for Stremio's `datastore*` API calls.

    Acts as a no-op when `profile.auth_key` is already populated (which happens
    for the main account profile or when the caller supplied an already-scoped
    sub-profile `authKey`). Otherwise, uses the master `account_auth_key`
    to retrieve the target sub-profile's session token.

    Note: Sub-profile tokens cannot switch profiles; attempting to authenticate
    another profile with a sub-profile `account_auth_key` will fail with HTTP 403.
    """
    if profile.auth_key:
        return

    clean_pin = (pin or "").strip()
    if profile.has_pin and not clean_pin:
        raise ValueError(
            f"Profile {profile.name!r} ({profile.id}) requires a PIN "
            "(provide --pin or set STREMIO_PROFILE_PIN)."
        )

    # Retrieving a profile-scoped session key requires a master account key;
    # main profiles must NOT call this endpoint, and sub-profile tokens cannot
    # switch to other profiles (the server rejects that with 403 Forbidden).
    auth_res = stremio_rpc(
        "premiumPrefs/authenticateProfile",
        {
            "type": "AuthenticateProfile",
            "authKey": account_auth_key,
            "profileId": profile.id,
            "pin": clean_pin,
        },
        debug_mode=debug_mode,
        debug_dir=debug_dir,
    )
    if (
        not isinstance(auth_res, dict)
        or not isinstance(auth_res.get("authKey"), str)
        or not auth_res["authKey"]
    ):
        raise RuntimeError(f"Stremio sent no session for profile {profile.id!r}")

    profile.auth_key = auth_res["authKey"]


def decode_watched_bitfield(watched_str: str) -> dict[str, Any]:
    """
    Decode Stremio's series `state.watched` string into raw 0-based bit indices.

    Wire format:
        `<anchor_video_id>:<anchor_length>:<base64_zlib_bitset>`

    Note: `<anchor_video_id>` is a metadata addon episode ID that itself contains
    colons; typically `<series_id>:<season>:<episode>` (e.g. `tt0903747:1:1` or
    `tmdb:12345:2:5`), or `<series_id>:<episode>` for addons without seasons
    (e.g. `kitsu:12345:1`). Because the video ID has a variable number of colons,
    the string MUST be split from the right (`rsplit(":", 2)`).

    Note on `"undefined:1:..."` Strings:
    When a series record is initialized or bulk-flagged without an active episode
    anchor, Stremio can emit `"undefined:1:eJwDAAAAAAE="` (which decompresses to
    a zeroed byte). Those are treated as unanchored/empty bitfields (which means
    `last_video_id: None`).

    Indexing & Anchor Alignment (Important for Mapping to Episodes):
    ----------------------------------------------------------------
    All bit positions in `watched_episode_indices` and all video list indices
    are **0-based** (bit `0` is the first bit; index `0` is the first sorted video).

    `anchor_length` is the number of videos from index `0` up to and including
    `last_video_id` at the time the bitfield was saved:
      - Example: If `last_video_id` was at 0-based index `2` (the 3rd video),
        the slice `[0, 1, 2]` has length `3`, so `anchor_length == 3` and raw
        bit `2` (`anchor_length - 1`) represents `last_video_id`.
      - Episodes watched *after* the anchor in the sorted list still have bits
        set at positions `>= anchor_length`, which is why all decompressed bits
        are scanned rather than stopping at `anchor_length`.

    To resolve `watched_episode_indices` to concrete episodes using a metadata addon:
      1. Query installed Stremio addons (`POST /api/addonCollectionGet`), find the
         active metadata addon supporting `"meta"` for `"series"` whose `idPrefixes`
         matches the series ID, and fetch `<transportUrl>/meta/series/<id>.json`.
      2. Sort `meta.videos` ascending by `(season, episode, released_timestamp_ms)`
         (using `-inf` when a field is missing/null).
      3. Find the anchor's current 0-based index: `at = sorted_video_ids.index(last_video_id)`.
      4. Compute the shift `offset = (anchor_length - 1) - at`. Each raw bit `b`
         maps to `sorted_video_ids[b - offset]`. (For example, if one Season 0
         special was added before the anchor, `at` increases by 1, `offset`
         becomes `-1`, and `b - (-1)` shifts every episode index right by 1 so
         watched marks stay aligned.)
      5. Unanchored "watch-all" edge case: when a user marks an entire series
         watched in bulk without watching a specific anchor episode, Stremio may
         emit `anchor_length == 1` with `watched_episode_indices == []` alongside
         `flagged_watched > 0` on the parent series record.

    Return Value:
    -------------
    Returns a dictionary containing `last_video_id` and `watched_episode_indices`.
    The `anchor_length` key is only emitted when the entire `watched` string (including
    the anchor ID, integer anchor length, and zlib-compressed bitset), is successfully
    parsed and decompressed; if the string is malformed, unanchored (`"undefined"`),
    or fails decompression, `anchor_length` is omitted and `watched_episode_indices`
    defaults to `[]`.
    """
    if not isinstance(watched_str, str) or not watched_str or ":" not in watched_str:
        return {"last_video_id": None, "watched_episode_indices": []}

    parts = watched_str.rsplit(":", 2)
    if len(parts) != 3:
        return {"last_video_id": watched_str, "watched_episode_indices": []}

    last_video_id, anchor_length_str, b64_payload = parts
    if not last_video_id or last_video_id == "undefined":
        return {"last_video_id": None, "watched_episode_indices": []}

    try:
        anchor_length = int(anchor_length_str)
    except ValueError:
        return {"last_video_id": watched_str, "watched_episode_indices": []}

    if anchor_length < 1:
        return {"last_video_id": last_video_id, "watched_episode_indices": []}

    try:
        decompressor = zlib.decompressobj()
        raw_bytes = decompressor.decompress(
            base64.b64decode(b64_payload), MAX_WATCHED_BITFIELD_BYTES
        )
        if decompressor.unconsumed_tail or not decompressor.eof:
            return {"last_video_id": last_video_id, "watched_episode_indices": []}
    except Exception:  # noqa: BLE001
        return {"last_video_id": last_video_id, "watched_episode_indices": []}

    total_bits = len(raw_bytes) * 8
    watched_indices = [
        bit_idx
        for bit_idx in range(total_bits)
        if raw_bytes[bit_idx // 8] & (1 << (bit_idx % 8))
    ]

    return {
        "last_video_id": last_video_id,
        "anchor_length": anchor_length,
        "watched_episode_indices": watched_indices,
    }


def normalize_item(item: dict[str, Any]) -> dict[str, Any]:
    """
    Convert a raw `libraryItem` document from `datastoreGet` into a clean record.

    Important details about `libraryItem` structure:
      - **Library vs. watch-history-only:** Stremio keeps both in `libraryItem`.
        `removed == False` means actively saved in the Library;
        `removed == True` means removed from the Library but retained for watch
        history/progress.
        We normalize this to a clearer `in_library` flag instead.
      - **Addon-scoped IDs (`id`):** Records are keyed by the catalog addon's
        canonical ID (e.g., IMDb `ttX`, `tmdb:X`, or `kitsu:X`). Switching
        catalog addons can produce separate entries for the same title under
        different ID prefixes, each with its own watch state.
      - **Watched episodes bitfield (`series_watched_decoded`):** Included only
        when `type == "series"` and `state.watched` is non-empty. See documentation
        in `decode_watched_bitfield()` for more details about what it means.
    """
    # NOTE: The `or` pattern defends against explicit `null` values in API responses.
    state = item.get("state") or {}
    duration = state.get("duration") or 0
    offset = state.get("timeOffset") or 0
    progress_pct = round((offset / duration) * 100, 1) if duration > 0 else 0.0

    entry: dict[str, Any] = {
        # Media ID (such as IMDb `ttX`, `tmdb:X`, or `kitsu:X`).
        "id": item.get("_id"),
        "name": item.get("name"),
        "type": item.get("type"),
        # NOTE: The raw items may also include a `"temp"` boolean (seen only on
        # non-library entries), likely intended for server-side watch-history
        # garbage collection. In practice, `"temp"` entries persist for years,
        # so the flag is ignored here since its exact purpose is unclear.
        "in_library": not item.get("removed", False),
        "added_at": item.get("_ctime"),  # Creation time (ISO-8601 UTC).
        "modified_at": item.get("_mtime"),  # Modification time (ISO-8601 UTC).
        "last_watched": state.get("lastWatched"),
        "times_watched": state.get("timesWatched", 0),
        "flagged_watched": state.get("flaggedWatched", 0),
        "current_video_id": state.get("video_id"),
        "progress_pct": progress_pct,
    }

    if item.get("type") == "series" and state.get("watched"):
        entry["series_watched_decoded"] = decode_watched_bitfield(state["watched"])

    return entry


def rebuild_views(
    items_by_id: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Derive sorted `library` and `watch_activity` lists from the `items_by_id` map.
    Both lists are sorted newest-first by `last_watched` (with `added_at` as a
    secondary tie-breaker for unwatched or manually batch-marked "watched" items,
    which can happen when marking a whole TV show as watched, or when syncing
    watch status from an external service).
    """

    def sort_newest_first(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return sorted(
            items,
            key=lambda x: (x["last_watched"] or "", x["added_at"] or ""),
            reverse=True,
        )

    all_items = list(items_by_id.values())

    library = sort_newest_first([item for item in all_items if item["in_library"]])
    watch_activity = sort_newest_first(
        [
            item
            for item in all_items
            if item["last_watched"]
            or item["times_watched"] > 0
            or item["flagged_watched"] > 0
            or item["progress_pct"] > 0
        ]
    )

    return library, watch_activity


def load_existing_dump(path: Path) -> dict[str, Any]:
    """Load persisted sync state from disk, or initialize an empty schema."""
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))

    return {
        "sync_progress": {
            "datastore_meta_updated": 0,
            "fetch_items": [],
        },
        "user": {},
        "profile": {},
        "items_by_id": {},
        "library": [],
        "watch_activity": [],
    }


def sync_to_json(
    auth_key: str,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    profile: str | None = None,
    pin: str | None = None,
    debug_mode: DebugMode | None = None,
) -> SyncResult:
    """
    Incrementally synchronize a Stremio profile's `libraryItem` collection to:
        `<output_dir>/<profile_id>/stremio_data.json`

    Sync & Resume State Machine:
    ----------------------------
    Stremio's `datastoreMeta` returns `[item_id, mtime_ms]` tuples for the target
    profile's collection in a single unpaginated call, where `mtime_ms` is a
    server-side Unix epoch timestamp in milliseconds.

    Our `sync_progress` state persists two fields:
      - `datastore_meta_updated`: Highest `mtime_ms` seen in the `datastoreMeta`
        snapshot that initiated the current sync cycle.
      - `fetch_items`: Queue of item IDs still waiting to be fetched via `datastoreGet`.

    1. **Resume Mode (`fetch_items` is non-empty):**
       A previous run was interrupted (e.g., Ctrl-C or rate-limit pause). We skip
       `datastoreMeta`, leave `datastore_meta_updated` untouched, and drain the
       remaining `fetch_items` queue using whatever `batch_size` is configured now.
       Because `fetch_items` stores raw IDs rather than page offsets, changing
       `batch_size` between runs is completely safe.

    2. **Fresh Scan Mode (`fetch_items` is empty):**
       We call `datastoreMeta`, hard-prune any local IDs that disappeared from the
       server, and enqueue all IDs that are either new (`item_id not in items_by_id`)
       or modified after the previous meta-updated (`mtime_ms > prev_meta_updated_ms`).

    CRITICAL INVARIANT (`datastore_meta_updated`):
    `datastore_meta_updated` is ONLY updated at the START of a new sync (immediately
    after `datastoreMeta` returns), NEVER when batches finish. If a sync takes hours
    or days to drain across rate-limited runs, any item from an early batch that gets
    modified on the server mid-sync will therefore have `mtime_ms > datastore_meta_updated`
    and is guaranteed to be picked up on the subsequent sync cycle.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    if sleep_seconds < 0:
        raise ValueError("sleep_seconds cannot be negative")

    output_dir_absolute = output_dir.resolve()
    account_debug_dir = (
        output_dir_absolute / "api_responses" if debug_mode is not None else None
    )

    # 1. Verify caller token via `getUser` and resolve the target profile.
    user = get_user(auth_key, debug_mode=debug_mode, debug_dir=account_debug_dir)
    is_master_auth_key = "parent_id" not in user
    selected_profile = match_profile(
        resolve_profiles(user, account_auth_key=auth_key),
        selector=profile,
    )

    # Each profile maintains an isolated `libraryItem` collection and independent
    # `mtime` timestamps on the server, so sync state is stored per profile ID.
    profile_dir = output_dir_absolute / selected_profile.id
    output_path = profile_dir / "stremio_data.json"
    profile_debug_dir = (
        profile_dir / "api_responses" if debug_mode is not None else None
    )

    dump = load_existing_dump(output_path)
    sync_progress: dict[str, Any] = dump["sync_progress"]
    items_by_id: dict[str, Any] = dump.get("items_by_id", {})

    def save_checkpoint(remaining_fetch_items: list[str]) -> None:
        """Rebuild derived views from `items_by_id` and atomically flush `dump` to disk."""
        library, watch_activity = rebuild_views(items_by_id)
        sync_progress["fetch_items"] = remaining_fetch_items
        dump["items_by_id"] = items_by_id
        dump["library"] = library
        dump["watch_activity"] = watch_activity
        save_atomic(output_path, dump)

    # 2. Reuse a valid cached sub-profile token when available; otherwise mint one.
    #    (If the caller already passed a sub-profile token directly, `is_master_auth_key`
    #    is False and `selected_profile.auth_key` is already populated from step 1.)
    had_cached_key = False
    if not selected_profile.auth_key and is_master_auth_key:
        profile_meta = dump.get("profile")
        cached_key = (
            profile_meta.get("auth_key") if isinstance(profile_meta, dict) else None
        )
        had_cached_key = isinstance(cached_key, str) and bool(cached_key.strip())
        selected_profile.auth_key = try_cached_profile_key(
            cached_key,
            selected_profile.id,
            debug_mode=debug_mode,
            debug_dir=account_debug_dir,
        )

    minted_new_token = False
    if not selected_profile.auth_key:
        authenticate_profile(
            auth_key,
            selected_profile,
            pin=pin,
            debug_mode=debug_mode,
            debug_dir=account_debug_dir,
        )
        minted_new_token = True

    if not selected_profile.auth_key:
        raise RuntimeError(
            f"No session key available for profile {selected_profile.id!r}"
        )
    datastore_auth_key = selected_profile.auth_key

    # NOTE: When `getUser` was performed directly with a sub-profile token (`parent_id`
    # exists in the API response), Stremio's `getUser` response anonymizes the account's
    # `email` field as `profile<profile_id>@stremio.com`.
    dump["user"] = {
        "id": user.get("parent_id") or user.get("_id"),
        "email": user.get("email"),
    }
    dump["profile"] = {
        "id": selected_profile.id,
        "name": selected_profile.name,
        "main": selected_profile.main,
        # NOTE: Never write the master key to disk. It's pointless, since the caller
        # always has to provide it when interacting with that profile. We only need
        # to persist the sub-profile tokens, so that we can use `--profile` to switch
        # on the fly without constantly minting new sub-profile access tokens.
        "auth_key": selected_profile.auth_key if not selected_profile.main else None,
    }
    # Persist newly minted sub-profile tokens immediately so they are never orphaned
    # if `datastoreMeta` or subsequent batches are interrupted before checkpointing.
    if minted_new_token:
        save_atomic(output_path, dump)
        reason = (
            "cached token expired or invalid"
            if had_cached_key
            else "no cached token found"
        )
        print(
            f"Minted new session token for sub-profile {selected_profile.name!r} "
            f"({selected_profile.id}, {reason}) -> cached in '{output_path}'"
        )

    print(
        f"Active profile: {selected_profile.name} "
        f"({selected_profile.id}, main={selected_profile.main})"
    )

    resumed = bool(sync_progress["fetch_items"])
    purged_count = 0

    if resumed:
        # Resume draining the persisted ID queue without touching `datastore_meta_updated`.
        print(
            f"Resuming interrupted sync: {len(sync_progress['fetch_items'])} items "
            f"remaining in queue (meta-updated: {sync_progress['datastore_meta_updated']})"
        )
    else:
        # Start a brand-new sync cycle by fetching the server's complete [id, mtime_ms] index.
        prev_meta_updated_ms: int = sync_progress.get("datastore_meta_updated", 0)
        # `datastore_auth_key` scopes the request to the selected profile's collection.
        meta_entries: list[list[Any]] = (
            stremio_rpc(
                "datastoreMeta",
                {"authKey": datastore_auth_key, "collection": "libraryItem"},
                debug_mode=debug_mode,
                debug_dir=profile_debug_dir,
            )
            or []
        )

        remote_mtimes = {item_id: int(mtime) for item_id, mtime in meta_entries}
        newest_mtime = max(remote_mtimes.values(), default=0)

        print(
            f"Stremio's server database contains {len(remote_mtimes)} unique item IDs (last updated {newest_mtime})"
        )

        # Pruning can ONLY happen right after `datastoreMeta`, because that is the
        # only endpoint that returns the complete authoritative set of server IDs.
        # (Items soft-removed from the user's library stay in `datastoreMeta` with
        # `removed: true`; an ID disappearing completely means it was hard-purged.)
        purged_ids = [
            item_id for item_id in items_by_id if item_id not in remote_mtimes
        ]
        for item_id in purged_ids:
            items_by_id.pop(item_id, None)
        purged_count = len(purged_ids)

        # Determine which item IDs have been added/modified since our last sync.
        changed_ids = [
            item_id
            for item_id, mtime_ms in remote_mtimes.items()
            if item_id not in items_by_id or mtime_ms > prev_meta_updated_ms
        ]

        # IMPORTANT: Never modify `datastore_meta_updated` except right here at the START
        # of a new sync (immediately after the `datastoreMeta` call). Even if draining
        # `fetch_items` is paused or interrupted across days, preserving this snapshot
        # timestamp guarantees the next sync will never miss items modified during the delay.
        if remote_mtimes:
            sync_progress["datastore_meta_updated"] = newest_mtime

        # Persist the pruned state, newly discovered queue, and meta-updated before starting batch 1.
        save_checkpoint(changed_ids)

    # 3. Drain `fetch_items` in chunks of `batch_size`, checkpointing after every batch.
    fetched_this_run = 0
    remaining_ids: list[str] = list(sync_progress["fetch_items"])
    initial_queue_len = len(remaining_ids)

    if remaining_ids:
        total_batches = math.ceil(initial_queue_len / batch_size)
        for batch_num in range(1, total_batches + 1):
            batch = remaining_ids[:batch_size]
            # `datastore_auth_key` scopes the request to the selected profile's collection.
            batch_result = (
                stremio_rpc(
                    "datastoreGet",
                    {
                        "authKey": datastore_auth_key,
                        "collection": "libraryItem",
                        # NOTE: If an item was hard-purged on Stremio's backend
                        # while we request it here, they simply omit that ID
                        # in the response.
                        "ids": batch,
                        # NOTE: It's *possible* to fetch all data in a single call
                        # by setting `all=true, ids=[]`, but that doesn't support
                        # incremental sync, and it may also fail on huge libraries
                        # due to server-side payload limits or timeouts.
                        "all": False,
                    },
                    debug_mode=debug_mode,
                    debug_dir=profile_debug_dir,
                )
                or []
            )
            # NOTE: Stremio's backend very rarely contains duplicate records sharing the exact
            # same `_id`, so `len(batch_result)` (and `fetched_this_run`) can occasionally
            # exceed the number of requested IDs (e.g., 1364 records returned for 1363 IDs).
            fetched_this_run += len(batch_result)

            for raw_item in batch_result:
                normalized = normalize_item(raw_item)
                item_id = normalized["id"]
                # Should never be empty since we query explicit IDs, but guard anyway.
                if not item_id:
                    continue
                existing = items_by_id.get(item_id)

                # When Stremio returns duplicate records for the same `_id` (or when
                # merging updates), keep whichever record has the newest `modified_at`
                # (`_mtime`) so an older duplicate never overwrites a newer entry.
                # We do a simple string comparison, since their ISO-8601 UTC strings
                # compare chronologically when zero-padded.
                if existing is None or (normalized["modified_at"] or "") >= (
                    existing.get("modified_at") or ""
                ):
                    items_by_id[item_id] = normalized

            # Pop completed batch IDs from the front of the queue and checkpoint immediately.
            # NOTE: It's important that we remove all queried items even if they weren't
            # in the response, since that just means Stremio's backend didn't have the data.
            remaining_ids = remaining_ids[len(batch) :]
            save_checkpoint(remaining_ids)

            print(
                f"Checkpoint saved: batch {batch_num}/{total_batches} "
                f"({fetched_this_run}/{initial_queue_len} fetched this run, "
                f"{len(remaining_ids)} remaining)"
            )

            if remaining_ids and sleep_seconds > 0:
                time.sleep(sleep_seconds)

    return SyncResult(
        profile=selected_profile,
        output_path=output_path,
        resumed=resumed,
        datastore_meta_updated=sync_progress["datastore_meta_updated"],
        fetched_this_run=fetched_this_run,
        remaining_count=len(sync_progress["fetch_items"]),
        purged_count=purged_count,
        library_count=len(dump["library"]),
        activity_count=len(dump["watch_activity"]),
        account_debug_dir=account_debug_dir,
        profile_debug_dir=profile_debug_dir,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Incrementally sync Stremio library and watch activity to JSON."
    )
    parser.add_argument(
        "auth_key",
        nargs="?",
        default=os.environ.get("STREMIO_AUTH_KEY"),
        help=(
            "Stremio auth token (or set STREMIO_AUTH_KEY). Provide the master account auth_key "
            "to switch between all available profiles, or a sub-profile auth_key to "
            "sync that single sub-profile directly."
        ),
    )
    parser.add_argument(
        "-p",
        "--profile",
        default=os.environ.get("STREMIO_PROFILE"),
        help=(
            "Profile ID or name to sync (or set STREMIO_PROFILE). Defaults to the profile the provided "
            "auth_key belongs to; requires the master auth_key to select other profiles."
        ),
    )
    parser.add_argument(
        "--pin",
        default=os.environ.get("STREMIO_PROFILE_PIN"),
        help="Optional PIN if the selected sub-profile is PIN-protected (or set STREMIO_PROFILE_PIN).",
    )
    parser.add_argument(
        "--list-profiles",
        action="store_true",
        help=(
            "List all profiles on the account (indicating the main profile and "
            "which profile the provided auth_key belongs to) and exit."
        ),
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=(
            f"Base output directory (default: '{DEFAULT_OUTPUT_DIR}'). "
            "Data is stored under <output_dir>/<profile_id>/stremio_data.json."
        ),
    )
    parser.add_argument(
        "-b",
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Number of items to fetch per datastoreGet call (default: {DEFAULT_BATCH_SIZE}).",
    )
    parser.add_argument(
        "-s",
        "--sleep",
        type=float,
        default=DEFAULT_SLEEP_SECONDS,
        help=f"Seconds to pause between batches (default: {DEFAULT_SLEEP_SECONDS}).",
    )
    parser.add_argument(
        "-d",
        "--debug",
        action="store_true",
        help=(
            "Write anonymized API responses to 'api_responses/' directories "
            "('<output_dir>/api_responses/' for account auth, and "
            "'<output_dir>/<profile_id>/api_responses/' for library sync calls)."
        ),
    )
    parser.add_argument(
        "--debug-dangerous",
        action="store_true",
        help=(
            "Enable debug logging (same as --debug) but write unredacted raw API "
            "responses (saved with a '_dangerous' filename suffix), which includes "
            "account IDs, profile names, emails, and session auth keys."
        ),
    )

    args = parser.parse_args()

    if not args.auth_key:
        parser.error(
            "auth_key is required (provide it as an argument or set STREMIO_AUTH_KEY)."
        )

    debug_mode: DebugMode | None = None
    if args.debug_dangerous:
        debug_mode = DebugMode.DANGEROUS
    elif args.debug:
        debug_mode = DebugMode.SANITIZED

    try:
        if args.list_profiles:
            account_debug_dir = (
                args.output_dir.resolve() / "api_responses"
                if debug_mode is not None
                else None
            )
            user = get_user(
                args.auth_key,
                debug_mode=debug_mode,
                debug_dir=account_debug_dir,
            )
            profiles = resolve_profiles(user, account_auth_key=args.auth_key)
            account_id = user.get("parent_id") or user.get("_id")
            print(f"Account ID: {account_id} ({user.get('email')})")
            for prof in profiles:
                role = "master profile" if prof.main else "sub-profile"
                pin_note = ", PIN protected" if prof.has_pin else ""
                current_note = ", current auth_key" if prof.auth_key else ""
                print(f"  - {prof.name} [{prof.id}] ({role}{pin_note}{current_note})")
            raise SystemExit(0)

        stats = sync_to_json(
            args.auth_key,
            output_dir=args.output_dir,
            batch_size=args.batch_size,
            sleep_seconds=args.sleep,
            profile=args.profile,
            pin=args.pin,
            debug_mode=debug_mode,
        )
    except KeyboardInterrupt:
        print(
            "\nInterrupted! Progress saved to checkpoint; re-run to resume remaining items."
        )
        raise SystemExit(130) from None

    prof = stats.profile
    print(f"\nProfile                       : {prof.name} ({prof.id})")
    print(f"Output file                   : {stats.output_path}")
    print(f"Resumed interrupted sync      : {stats.resumed}")
    print(f"datastoreMeta last updated    : {stats.datastore_meta_updated}")
    print(f"Fetched this run              : {stats.fetched_this_run}")
    print(f"Remaining in queue            : {stats.remaining_count}")
    print(f"Purged items                  : {stats.purged_count}")
    print(f"Total library items           : {stats.library_count}")
    print(f"Total watch activity          : {stats.activity_count}")
    if stats.account_debug_dir:
        print(f"Account debug logs directory  : {stats.account_debug_dir}")
    if stats.profile_debug_dir:
        print(f"Profile debug logs directory  : {stats.profile_debug_dir}")
