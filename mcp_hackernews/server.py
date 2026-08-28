# SPDX-FileCopyrightText: 2026 Peter Lemenkov <lemenkov@gmail.com>
# SPDX-License-Identifier: Apache-2.0

"""MCP server for Hacker News -- a topic watcher.

Algolia HN Search is used for discovery/search; the official Firebase API for
live items and comment trees. Only watch config and per-watch watermarks are
persisted (SQLite); raw API responses are never cached -- a watermark is a
bookmark, not a cache.

Read/write discipline: every tool sets all four MCP annotations and a read/write
tag. hn_check_new is a pure read (never advances the watermark); advancing is the
separate, explicit hn_mark_seen.
"""

import argparse
import asyncio
import logging
import os
import sqlite3
import sys
import time
from contextlib import closing
from typing import Any, Literal

import httpx
from fastmcp import FastMCP

ALGOLIA_BASE = "https://hn.algolia.com/api/v1"
FIREBASE_BASE = "https://hacker-news.firebaseio.com/v0"
USER_AGENT = "mcp-hackernews"
HTTP_TIMEOUT = 15.0
MAX_THREAD_NODES = 200

STORY_FEEDS = {
    "top": "topstories",
    "new": "newstories",
    "best": "beststories",
    "ask": "askstories",
    "show": "showstories",
    "job": "jobstories",
}

mcp = FastMCP("Hacker News")

# Module-level session state
_client: httpx.AsyncClient | None = None


def _db_path() -> str:
    """Path to the watch store (override with $HN_MCP_DB)."""
    return os.environ.get("HN_MCP_DB", "/var/lib/mcp-hackernews/watches.db")


async def _get_client() -> httpx.AsyncClient:
    """Lazily create a shared async HTTP client."""
    global _client
    if _client is None:
        _client = httpx.AsyncClient(
            timeout=HTTP_TIMEOUT, headers={"User-Agent": USER_AGENT}
        )
    return _client


async def _algolia(endpoint: str, params: dict[str, Any]) -> dict:
    """GET an Algolia HN search endpoint ('search' or 'search_by_date').

    Typo tolerance is disabled by default so short/common queries match precisely
    (otherwise a 4-char term like 'rust' fuzzy-matches 'just'/'must', and 'hat'
    matches 'that'). Callers may override by setting typoTolerance themselves.
    """
    params.setdefault("typoTolerance", "false")
    c = await _get_client()
    r = await c.get(f"{ALGOLIA_BASE}/{endpoint}", params=params)
    r.raise_for_status()
    return r.json()


async def _firebase(path: str) -> Any:
    """GET a Firebase HN API path, e.g. 'item/123' or 'topstories'."""
    c = await _get_client()
    r = await c.get(f"{FIREBASE_BASE}/{path}.json")
    r.raise_for_status()
    return r.json()


def _numeric_filters(
    min_points: int | None, min_comments: int | None, since_ts: int | None
) -> list[str]:
    """Build Algolia numericFilters from optional constraints."""
    nf: list[str] = []
    if since_ts is not None:
        nf.append(f"created_at_i>{since_ts}")
    if min_points is not None:
        nf.append(f"points>={min_points}")
    if min_comments is not None:
        nf.append(f"num_comments>={min_comments}")
    return nf


def _trim_hit(h: dict) -> dict:
    """Keep the fields worth showing from an Algolia hit."""
    oid = h.get("objectID")
    return {
        "id": oid,
        "title": h.get("title") or h.get("story_title"),
        "url": h.get("url"),
        "author": h.get("author"),
        "points": h.get("points"),
        "num_comments": h.get("num_comments"),
        "created_at_i": h.get("created_at_i"),
        "text": h.get("story_text") or h.get("comment_text"),
        "hn_url": f"https://news.ycombinator.com/item?id={oid}",
    }


async def _expand_thread(root_id: int, max_depth: int, max_nodes: int) -> dict | None:
    """Breadth-aware recursive expansion of a comment tree, capped at max_nodes."""
    root = await _firebase(f"item/{root_id}")
    if root is None:
        return None
    budget = {"n": 0}

    async def build(item: dict, depth: int) -> dict:
        kids = item.get("kids") or []
        children: list[dict] = []
        if depth < max_depth and kids and budget["n"] < max_nodes:
            take = kids[: max(0, max_nodes - budget["n"])]
            budget["n"] += len(take)
            fetched = await asyncio.gather(*[_firebase(f"item/{k}") for k in take])
            for kid in fetched:
                if kid and not kid.get("deleted") and not kid.get("dead"):
                    children.append(await build(kid, depth + 1))
        return {
            "id": item.get("id"),
            "by": item.get("by"),
            "time": item.get("time"),
            "text": item.get("text"),
            "title": item.get("title"),
            "url": item.get("url"),
            "type": item.get("type"),
            "score": item.get("score"),
            "children": children,
        }

    return await build(root, 0)


# --- watch store: only config + watermark are persisted, never raw responses ---
def _init_db() -> None:
    """Create the watches table (and parent dir) if absent."""
    path = _db_path()
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with closing(sqlite3.connect(path)) as cx:
        cx.execute(
            """
            CREATE TABLE IF NOT EXISTS watches (
                name         TEXT PRIMARY KEY,
                query        TEXT NOT NULL DEFAULT '',
                tags         TEXT NOT NULL DEFAULT 'story',
                min_points   INTEGER NOT NULL DEFAULT 0,
                last_seen_ts INTEGER NOT NULL DEFAULT 0,
                created_at   INTEGER NOT NULL,
                updated_at   INTEGER NOT NULL
            )
            """
        )
        cx.commit()


def _connect() -> sqlite3.Connection:
    """Open a row-dict connection to the watch store."""
    cx = sqlite3.connect(_db_path())
    cx.row_factory = sqlite3.Row
    return cx


def _watch_get(name: str) -> dict:
    """Return one watch as a dict, or raise KeyError if absent."""
    with closing(_connect()) as cx:
        row = cx.execute("SELECT * FROM watches WHERE name = ?", (name,)).fetchone()
    if row is None:
        raise KeyError(name)
    return dict(row)


def _watch_list() -> list[dict]:
    """Return all watches ordered by name."""
    with closing(_connect()) as cx:
        rows = cx.execute("SELECT * FROM watches ORDER BY name").fetchall()
    return [dict(r) for r in rows]


def _watch_upsert(name: str, query: str, tags: str, min_points: int) -> dict:
    """Insert or update a watch config (idempotent on name). Preserves watermark."""
    ts = int(time.time())
    with closing(_connect()) as cx:
        exists = (
            cx.execute("SELECT 1 FROM watches WHERE name = ?", (name,)).fetchone()
            is not None
        )
        if exists:
            cx.execute(
                "UPDATE watches SET query = ?, tags = ?, min_points = ?, updated_at = ? WHERE name = ?",
                (query, tags, min_points, ts, name),
            )
        else:
            cx.execute(
                "INSERT INTO watches (name, query, tags, min_points, last_seen_ts, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, 0, ?, ?)",
                (name, query, tags, min_points, ts, ts),
            )
        cx.commit()
        row = cx.execute("SELECT * FROM watches WHERE name = ?", (name,)).fetchone()
    return dict(row)


def _watch_mark(name: str, up_to_ts: int) -> dict:
    """Advance a watch watermark. Raises KeyError if the watch is absent."""
    with closing(_connect()) as cx:
        if (
            cx.execute("SELECT 1 FROM watches WHERE name = ?", (name,)).fetchone()
            is None
        ):
            raise KeyError(name)
        cx.execute(
            "UPDATE watches SET last_seen_ts = ?, updated_at = ? WHERE name = ?",
            (up_to_ts, int(time.time()), name),
        )
        cx.commit()
        row = cx.execute("SELECT * FROM watches WHERE name = ?", (name,)).fetchone()
    return dict(row)


def _watch_delete(name: str) -> bool:
    """Delete a watch. Returns True if a row was removed."""
    with closing(_connect()) as cx:
        cur = cx.execute("DELETE FROM watches WHERE name = ?", (name,))
        cx.commit()
        return cur.rowcount > 0


# --------------------------------------------------------------------------- #
# Read tools (external)
# --------------------------------------------------------------------------- #
@mcp.tool(
    tags={"read"},
    annotations={
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def hn_search(
    query: str = "",
    tags: str = "story",
    min_points: int | None = None,
    min_comments: int | None = None,
    since_ts: int | None = None,
    sort: Literal["relevance", "date"] = "relevance",
    limit: int = 20,
    page: int = 0,
) -> dict:
    """Search Hacker News via the Algolia API with tag/points/date filters.

    Args:
        query: Full-text query (empty returns everything matching the filters)
        tags: Algolia tags, comma = AND, (a,b) = OR. story, comment, poll, show_hn,
            ask_hn, front_page, author_<user>, story_<id> (comments of a story)
        min_points: Only items with at least this many points
        min_comments: Only items with at least this many comments
        since_ts: Only items created after this Unix epoch (seconds)
        sort: 'relevance' (default) or 'date' (newest first)
        limit: Max hits to return (1-100)
        page: 0-based page index
    """
    nf = _numeric_filters(min_points, min_comments, since_ts)
    params: dict[str, Any] = {"hitsPerPage": limit, "page": page}
    if query:
        params["query"] = query
    if tags:
        params["tags"] = tags
    if nf:
        params["numericFilters"] = ",".join(nf)
    endpoint = "search_by_date" if sort == "date" else "search"
    data = await _algolia(endpoint, params)
    return {
        "nbHits": data.get("nbHits"),
        "page": data.get("page"),
        "nbPages": data.get("nbPages"),
        "hits": [_trim_hit(h) for h in data.get("hits", [])],
    }


@mcp.tool(
    tags={"read"},
    annotations={
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def hn_get_item(item_id: int) -> dict:
    """Fetch a single live item (story, comment, poll, or job) by id.

    Args:
        item_id: HN item id
    """
    item = await _firebase(f"item/{item_id}")
    if item is None:
        return {"error": f"item {item_id} not found"}
    return item


@mcp.tool(
    tags={"read"},
    annotations={
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def hn_get_thread(
    item_id: int, max_depth: int = 4, max_comments: int = 80
) -> dict:
    """Expand a story's comment tree (depth- and count-capped) for summarisation.

    Args:
        item_id: HN story id whose comment tree to expand
        max_depth: Max reply depth to expand (1-10)
        max_comments: Safety cap on total comments fetched (<= 200)
    """
    max_comments = min(max_comments, MAX_THREAD_NODES)
    tree = await _expand_thread(item_id, max_depth, max_comments)
    if tree is None:
        return {"error": f"story {item_id} not found"}
    return tree


@mcp.tool(
    tags={"read"},
    annotations={
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def hn_get_stories(
    feed: Literal["top", "new", "best", "ask", "show", "job"] = "top",
    limit: int = 20,
    offset: int = 0,
) -> dict:
    """List items from a curated Firebase feed.

    Args:
        feed: One of top, new, best, ask, show, job
        limit: Max stories to return (1-100)
        offset: Number of stories to skip for pagination
    """
    ids = await _firebase(STORY_FEEDS[feed]) or []
    window = ids[offset : offset + limit]
    items = await asyncio.gather(*[_firebase(f"item/{i}") for i in window])
    items = [it for it in items if it]
    return {
        "feed": feed,
        "total": len(ids),
        "offset": offset,
        "count": len(items),
        "has_more": offset + len(window) < len(ids),
        "items": items,
    }


@mcp.tool(
    tags={"read"},
    annotations={
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def hn_get_user(username: str) -> dict:
    """Fetch an HN user's profile (karma, account age, about, submissions).

    Args:
        username: HN username (case-sensitive)
    """
    user = await _firebase(f"user/{username}")
    if user is None:
        return {"error": f"user '{username}' not found"}
    return user


# --------------------------------------------------------------------------- #
# Read tools (local watch registry)
# --------------------------------------------------------------------------- #
@mcp.tool(
    tags={"read"},
    annotations={
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def hn_list_watches() -> dict:
    """List all saved topic watches and their watermarks (no upstream calls)."""
    watches = await asyncio.to_thread(_watch_list)
    return {"count": len(watches), "watches": watches}


@mcp.tool(
    tags={"read"},
    annotations={
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def hn_check_new(name: str, limit: int = 30) -> dict:
    """Return items matching a watch created since its watermark. Does NOT advance it.

    A pure read: call it as often as you like to peek. When you have processed the
    results, call hn_mark_seen to advance the watermark.

    Args:
        name: Watch name to check
        limit: Max new items to return (1-100)
    """
    watch = await asyncio.to_thread(_watch_get, name)
    nf = _numeric_filters(watch["min_points"] or None, None, watch["last_seen_ts"])
    params: dict[str, Any] = {"hitsPerPage": limit, "page": 0}
    if watch["query"]:
        params["query"] = watch["query"]
    if watch["tags"]:
        params["tags"] = watch["tags"]
    if nf:
        params["numericFilters"] = ",".join(nf)
    # Match the topic in the headline only: a watch should fire on stories that are
    # *about* the topic, not ones that merely mention it in a comment or link.
    params["restrictSearchableAttributes"] = "title"
    data = await _algolia("search_by_date", params)
    hits = [_trim_hit(h) for h in data.get("hits", [])]
    newest_ts = max(
        (h["created_at_i"] for h in hits if h["created_at_i"]),
        default=watch["last_seen_ts"],
    )
    return {
        "watch": name,
        "since_ts": watch["last_seen_ts"],
        "new_count": len(hits),
        "newest_ts": newest_ts,
        "hits": hits,
    }


# --------------------------------------------------------------------------- #
# Write tools (local watch registry)
# --------------------------------------------------------------------------- #
@mcp.tool(
    tags={"write"},
    annotations={
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def hn_watch_topic(
    name: str, query: str = "", tags: str = "story", min_points: int = 0
) -> dict:
    """Create or update (upsert, keyed by name) a saved topic watch.

    Idempotent: re-running with the same name updates its config and preserves the
    watermark.

    Args:
        name: Unique watch name, e.g. 'rust' or 'postgres'
        query: Full-text query for this watch
        tags: Algolia tags (see hn_search)
        min_points: Ignore items below this score when checking
    """
    watch = await asyncio.to_thread(_watch_upsert, name, query, tags, min_points)
    return {"saved": watch}


@mcp.tool(
    tags={"write"},
    annotations={
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def hn_mark_seen(name: str, up_to_ts: int | None = None) -> dict:
    """Advance a watch's watermark so future hn_check_new calls only return newer items.

    Idempotent: setting the same timestamp twice yields the same state.

    Args:
        name: Watch name to advance
        up_to_ts: Watermark to set (Unix epoch seconds). Defaults to now. Best practice:
            pass the created_at of the newest item you actually processed.
    """
    ts = up_to_ts if up_to_ts is not None else int(time.time())
    watch = await asyncio.to_thread(_watch_mark, name, ts)
    return {"updated": watch}


@mcp.tool(
    tags={"write"},
    annotations={
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def hn_delete_watch(name: str) -> dict:
    """Delete a saved watch. Destructive but idempotent (deleting twice is harmless).

    Args:
        name: Watch name to delete
    """
    removed = await asyncio.to_thread(_watch_delete, name)
    return {"name": name, "deleted": removed}


def main() -> None:
    parser = argparse.ArgumentParser(description="MCP server for Hacker News")
    parser.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8800")))
    parser.add_argument(
        "--transport",
        choices=["stdio", "streamable-http"],
        default=os.environ.get("MCP_TRANSPORT", "streamable-http"),
    )
    args = parser.parse_args()

    # Set up logging
    try:
        from systemd.journal import JournalHandler

        handler: logging.Handler = JournalHandler(SYSLOG_IDENTIFIER="mcp-hackernews")
    except ImportError:
        handler = logging.StreamHandler(sys.stderr)

    logging.basicConfig(handlers=[handler], level=logging.INFO)

    _init_db()

    if args.transport == "streamable-http":
        mcp.run(
            transport="streamable-http",
            host=args.host,
            port=args.port,
        )
    else:
        mcp.run(transport=args.transport)


if __name__ == "__main__":
    main()
