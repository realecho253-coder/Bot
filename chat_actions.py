"""Plain-language requests the owner can make in the home channel or DMs: upload an attachment, show assets.

Pure parsing only (no Discord, Roblox or Gemini calls), so it is cheap, predictable and easy to test.
An upload only happens when the message clearly asks for one.
"""

import re
from dataclasses import dataclass, field

MAX_NAME = 50
MAX_FILES = 3
MAX_SHOWN = 5

_QUOTED = re.compile(r"[\"“”']([^\"“”']{1,80})[\"“”']")
_NAMED = re.compile(
    r"\b(?:called|named|name\s+it|name\s+is|name\s*:|titled)\s+(.+?)(?=$|[.,!?;\n]|\s+(?:as|and|with|for|in|to|please|then)\b)",
    re.IGNORECASE,
)
_UPLOAD_VERB = re.compile(r"\bupload(?:ing)?\b", re.IGNORECASE)
_MAKE_VERB = re.compile(r"\b(?:make|turn|add|save|put|post|send)\b", re.IGNORECASE)
_DECAL = re.compile(r"\bdecals?\b", re.IGNORECASE)
_IMAGE = re.compile(r"\b(?:images?|pictures?|pics?)\b", re.IGNORECASE)
_OPEN = re.compile(r"\bopen[\s-]*use\b|\bpublic\b|\bopen\b", re.IGNORECASE)
_SHOW_VERB = re.compile(r"\b(?:show|display|see|view|list|pull\s+up|bring\s+up|get|give|let\s+me\s+see)\b", re.IGNORECASE)
_ASSET_NOUN = re.compile(r"\b(?:assets?|decals?|images?|pictures?|pics?|library|uploads)\b", re.IGNORECASE)
_ID = re.compile(r"(?<!\d)\d{6,20}(?!\d)")
_COUNT = re.compile(r"\b(?:last|latest|recent|newest|past)\s+(\d{1,2})\b|\b(\d{1,2})\s+(?:latest|recent|newest|last)\b", re.IGNORECASE)
_FIRST_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5}
_WORD_COUNT = re.compile(r"\b(?:last|latest|recent|newest)\s+(one|two|three|four|five)\b", re.IGNORECASE)


def clean_name(text: str | None, fallback: str = "Image") -> str:
    """A display name Roblox will accept: no control characters, collapsed spaces, at most 50 characters."""
    value = re.sub(r"[\x00-\x1f\x7f]", " ", text or "")
    value = re.sub(r"\s+", " ", value).strip(" .,-_\"'")
    value = value[:MAX_NAME].strip()
    return value or fallback


@dataclass
class UploadRequest:
    kind: str                # "Decal" or "Image"
    access: str              # "Private" or "Open Use"
    name: str | None         # None -> use each file's own name
    kind_guessed: bool = False


@dataclass
class ShowRequest:
    asset_ids: list[str] = field(default_factory=list)
    name: str | None = None
    kind: str | None = None  # "Decal", "Image" or None for both
    count: int = MAX_SHOWN


def wants_upload(text: str) -> bool:
    """True only when the message clearly asks for an upload (not just a mention of decals)."""
    if _UPLOAD_VERB.search(text):
        return True
    return bool(_MAKE_VERB.search(text) and (_DECAL.search(text) or _IMAGE.search(text)))


def parse_upload(text: str) -> UploadRequest | None:
    text = text or ""
    if not wants_upload(text):
        return None
    decal, image = bool(_DECAL.search(text)), bool(_IMAGE.search(text))
    if decal and not image:
        kind, guessed = "Decal", False
    elif image and not decal:
        kind, guessed = "Image", False
    elif decal and image:
        kind, guessed = ("Decal" if _DECAL.search(text).start() < _IMAGE.search(text).start() else "Image"), False
    else:
        kind, guessed = "Decal", True
    access = "Open Use" if _OPEN.search(text) else "Private"
    quoted = _QUOTED.search(text)
    named = _NAMED.search(text)
    raw = quoted.group(1) if quoted else (named.group(1) if named else None)
    return UploadRequest(kind=kind, access=access, name=clean_name(raw, "") if raw else None, kind_guessed=guessed)


def wants_show(text: str, has_attachments: bool = False) -> bool:
    return not has_attachments and bool(_SHOW_VERB.search(text) and _ASSET_NOUN.search(text))


def parse_show(text: str, has_attachments: bool = False) -> ShowRequest | None:
    text = text or ""
    if not wants_show(text, has_attachments):
        return None
    request = ShowRequest()
    seen = set()
    for found in _ID.findall(text):
        if found not in seen:
            seen.add(found)
            request.asset_ids.append(found)
    request.asset_ids = request.asset_ids[:MAX_SHOWN]
    decal, image = bool(_DECAL.search(text)), bool(_IMAGE.search(text))
    if decal and not image:
        request.kind = "Decal"
    elif image and not decal:
        request.kind = "Image"
    quoted = _QUOTED.search(text)
    named = _NAMED.search(text)
    raw = quoted.group(1) if quoted else (named.group(1) if named else None)
    if raw:
        request.name = clean_name(raw, "") or None
    count = _COUNT.search(text)
    words = _WORD_COUNT.search(text)
    if count:
        request.count = int(count.group(1) or count.group(2))
    elif words:
        request.count = _FIRST_WORDS[words.group(1).lower()]
    request.count = max(1, min(request.count, MAX_SHOWN))
    return request


def is_image_attachment(filename: str, content_type: str | None) -> bool:
    kind = (content_type or "").split(";")[0].strip().lower()
    return kind in ("image/png", "image/jpeg", "image/jpg") or filename.lower().endswith((".png", ".jpg", ".jpeg"))


def numbered_names(base: str | None, filenames: list[str]) -> list[str]:
    """One display name per file: the given name (numbered if several files) or each file's own name."""
    out = []
    for index, filename in enumerate(filenames, 1):
        if base:
            label = base if len(filenames) == 1 else f"{base} {index}"
        else:
            label = filename.rsplit(".", 1)[0]
        out.append(clean_name(label))
    return out
