"""Pure-path glob matching with the same semantics :func:`expand_globs` uses on disk.

``expand_globs`` asks the filesystem, which cannot answer questions about files that no
longer exist (a deleted input still affects a task). :func:`covers` answers "would this
pattern pick up this file?" from the path alone:

* ``*``, ``?`` and ``[...]`` match within one path segment; dotfiles are not special
  (``pathlib`` matches them too);
* ``**`` as a whole segment matches zero or more segments;
* a pattern that matches a directory covers every file beneath it.
"""

from __future__ import annotations

import re
from functools import lru_cache


def _segment_regex(seg: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(seg):
        c = seg[i]
        if c == "*":
            out.append("[^/]*")
        elif c == "?":
            out.append("[^/]")
        elif c == "[":
            j = seg.find("]", i + 2 if seg[i + 1 : i + 2] in ("!", "]") else i + 1)
            if j == -1:
                out.append(re.escape(c))
            else:
                body = seg[i + 1 : j]
                if body.startswith("!"):
                    body = "^" + body[1:]
                out.append("[" + body.replace("\\", "\\\\") + "]")
                i = j
        else:
            out.append(re.escape(c))
        i += 1
    return "".join(out)


@lru_cache(maxsize=1024)
def _compile(pattern: str) -> re.Pattern[str]:
    segs = [s for s in pattern.strip("/").split("/") if s not in ("", ".")]
    parts: list[str] = []
    for k, seg in enumerate(segs):
        last = k == len(segs) - 1
        if seg == "**":
            # Zero or more whole segments, each followed by a slash (or the end).
            parts.append("(?:[^/]+/)*" if not last else "(?:[^/]+/)*[^/]+")
        else:
            parts.append(_segment_regex(seg) + ("" if last else "/"))
    # A match may stop at a directory: everything under it is covered too.
    return re.compile("".join(parts) + "(?:/.*)?")


def covers(pattern: str, path: str) -> bool:
    """True if glob ``pattern`` (relative to the project root) covers file ``path``."""
    return _compile(pattern).fullmatch(path.strip("/")) is not None


def covers_any(patterns: tuple[str, ...] | list[str], path: str) -> bool:
    return any(covers(p, path) for p in patterns)
