# ==================== IMPORTS & CONFIG ====================
import asyncio
import sys

if sys.version_info >= (3, 10):
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        asyncio.set_event_loop(asyncio.new_event_loop())

import os
import re
import time
import logging
import subprocess
import shutil
import inspect
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Optional, Any
from dotenv import load_dotenv
from PIL import Image
import motor.motor_asyncio
from bson import ObjectId
from bson.errors import InvalidId
from pyrogram import Client, filters, __version__, idle
from pyrogram.types import Message, InlineKeyboardButton, InlineKeyboardMarkup

try:
    import tgcrypto
    print("✅ TgCrypto loaded — accelerated encryption enabled")
except ImportError:
    tgcrypto = None
    print("⚠️ TgCrypto NOT installed — falling back to slower pure-Python encryption. Run: pip install tgcrypto")

load_dotenv()


class Config:
    API_ID = int(os.getenv("API_ID", "0"))
    API_HASH = os.getenv("API_HASH", "")
    BOT_TOKEN = os.getenv("BOT_TOKEN", "")
    ADMIN = [int(a) for a in os.getenv("ADMIN", "0").split(",") if a.strip()]
    DB_URL = os.getenv("DB_URL", "")
    DB_NAME = os.getenv("DB_NAME", "BatchAutoRenameBot")
    BOT_UPTIME = time.time()
    MAX_FILE_SIZE = 2 * 1024 * 1024 * 1024
    MAX_COVER_SIZE = 10 * 1024 * 1024  # Telegram's photo-style upload cap for `cover`


os.makedirs("downloads", exist_ok=True)
os.makedirs("temp", exist_ok=True)

app = Client(
    "batch_autorename_bot",
    api_id=Config.API_ID,
    api_hash=Config.API_HASH,
    bot_token=Config.BOT_TOKEN,
    workers=10,
    sleep_threshold=10,
    in_memory=True,
)

# Feature-detect whether the installed Pyrogram build supports the `cover` kwarg
# on send_video (Bot API 8.3+). Stock Pyrogram does not have this yet — forks
# like PyroTGFork/Pyrofork do. We check once at import time instead of guessing,
# so the bot degrades gracefully (falls back to no cover) instead of crashing.
SEND_VIDEO_SUPPORTS_COVER = "cover" in inspect.signature(app.send_video).parameters
if not SEND_VIDEO_SUPPORTS_COVER:
    print(
        "⚠️ Installed Pyrogram build has no `cover` parameter on send_video(). "
        "Cover images will be saved per-batch but won't be attached until you "
        "install a fork that supports it (e.g. pip install pyrofork)."
    )

# ==================== IN-MEMORY STATE ====================
conversation_state: Dict[int, dict] = {}
sequence_sessions: Dict[int, dict] = {}
DEFAULT_SEQ_MODE = 1

# Single global FIFO queue. Jobs are processed one at a time, in order,
# by queue_worker(). A "job" is either one file (normal send) or a whole
# sorted sequence (list of files added together via /esequence).
file_queue: "asyncio.Queue" = asyncio.Queue()

# ==================== QUALITY / FILENAME PARSING ====================
QUALITY_ORDER = ["144p", "240p", "360p", "480p", "720p", "1080p", "4K"]
QUALITY_INDEX = {q: i for i, q in enumerate(QUALITY_ORDER)}

QUALITY_MAP = {
    "144p": "144p",
    "240p": "240p",
    "360p": "360p",
    "480p": "480p", "sd": "480p",
    "720p": "720p", "hd": "720p",
    "1080p": "1080p", "fhd": "1080p", "full hd": "1080p",
    "2160p": "4K", "4k": "4K", "uhd": "4K",
}


def quality_label(q_int: int) -> str:
    if 0 <= q_int < len(QUALITY_ORDER):
        return QUALITY_ORDER[q_int]
    return "HD"


def detect_quality(file_name: str) -> int:
    fname_lower = file_name.lower()
    for key in sorted(QUALITY_MAP, key=lambda k: len(k), reverse=True):
        if key in fname_lower:
            label = QUALITY_MAP[key]
            return QUALITY_INDEX[label]
    return -1  # unknown


def extract_file_info(file_name: str) -> Tuple[int, int, int]:
    """Returns (season, episode, quality_index). 0 = not found for season/episode. quality_index -1 = not found."""
    season = 0
    episode = 0

    m = re.search(r'\[S(\d{1,2})[\s\-]+(\d{1,3})\]', file_name, re.IGNORECASE)
    if m:
        season, episode = int(m.group(1)), int(m.group(2))
    else:
        m = re.search(r'\bS(\d{1,2})[\s_\-]*E(?:P)?(\d{1,3})\b', file_name, re.IGNORECASE)
        if m:
            season, episode = int(m.group(1)), int(m.group(2))
        else:
            m = re.search(r'\bS(\d{1,2})[_\-](\d{1,3})\b', file_name, re.IGNORECASE)
            if m:
                season, episode = int(m.group(1)), int(m.group(2))

    if season == 0:
        for pat in (r'\[S(\d{1,2})\]', r'Season\s*(\d{1,2})', r'Saison\s*(\d{1,2})', r'\bS(\d{1,2})\b'):
            m = re.search(pat, file_name, re.IGNORECASE)
            if m:
                season = int(m.group(1))
                break

    if season == 0 and re.search(r'\[SO\]', file_name, re.IGNORECASE):
        season = 1

    if episode == 0:
        for pat in (
            r'\[(\d{1,3})\s*[-–]',
            r'\[E(?:P)?(\d{1,3})\s*[-–]',
            r'\[E(?:P)?(\d{1,3})\]',
            r'Episode\s*(\d{1,3})',
            r'\bE(?:P)?(\d{1,3})\b',
            r'\s-\s(\d{1,3})(?=\s|\[|\(|$)',
            r'\[(\d{1,3})\]',
        ):
            m = re.search(pat, file_name, re.IGNORECASE)
            if m:
                episode = int(m.group(1))
                break

    quality = detect_quality(file_name)
    return season, episode, quality


def normalize_for_match(s: str) -> str:
    """Normalizes separators so 'Black Torch' matches 'Black.Torch' / 'Black_Torch' / 'Black-Torch'."""
    s = s.lower()
    s = re.sub(r'[._\-]+', ' ', s)
    s = re.sub(r'\s+', ' ', s)
    return s.strip()


def humanbytes(size):
    if not size:
        return "0 B"
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if size < 1024.0:
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} PB"


def TimeFormatter(milliseconds: int) -> str:
    seconds, milliseconds = divmod(int(milliseconds), 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    tmp = ((str(days) + "d, ") if days else "") + \
          ((str(hours) + "h, ") if hours else "") + \
          ((str(minutes) + "m, ") if minutes else "") + \
          ((str(seconds) + "s, ") if seconds else "")
    return tmp[:-2] or "0s"


def get_msg_fname(msg: Message) -> str:
    if msg.document:
        return msg.document.file_name or "file"
    if msg.video:
        return msg.video.file_name or "video.mp4"
    if msg.audio:
        return msg.audio.file_name or "audio.mp3"
    return "file"


# ==================== DATABASE ====================
class Database:
    def __init__(self):
        self.client = motor.motor_asyncio.AsyncIOMotorClient(Config.DB_URL)
        self.db = self.client[Config.DB_NAME]
        self.batches = self.db.batches
        self.users = self.db.users

    async def init_db(self):
        pass

    # ---------- Users ----------
    async def add_user(self, user_id: int):
        await self.users.update_one(
            {"_id": int(user_id)},
            {"$setOnInsert": {"_id": int(user_id), "sequence_mode": DEFAULT_SEQ_MODE,
                               "join_date": datetime.now().isoformat()}},
            upsert=True,
        )

    async def get_sequence_mode(self, user_id: int) -> int:
        doc = await self.users.find_one({"_id": int(user_id)})
        return doc.get("sequence_mode", DEFAULT_SEQ_MODE) if doc else DEFAULT_SEQ_MODE

    async def set_sequence_mode(self, user_id: int, mode: int):
        await self.users.update_one({"_id": int(user_id)}, {"$set": {"sequence_mode": mode}}, upsert=True)

    # ---------- Batches ----------
    def _default_batch(self, name: str) -> dict:
        return {
            "name": name,
            "thumbnail": None,
            "cover": None,
            "metadata": {
                "enabled": True,
                "title": "Encoded by @AnimeMultiDub",
                "author": "@AnimeMultiDub",
                "artist": "@AnimeMultiDub",
                "audio": "By @AnimeMultiDub",
                "subtitle": "By @AnimeMultiDub",
                "video": "Encoded By @AnimeMultiDub",
            },
            "autorename_format": None,
            "autocaption_format": None,
            "mediatype": "document",
            "anime_names": [],
            "created_at": datetime.now().isoformat(),
        }

    async def create_batch(self, name: str) -> str:
        doc = self._default_batch(name)
        result = await self.batches.insert_one(doc)
        return str(result.inserted_id)

    async def get_batch(self, batch_id: str) -> Optional[dict]:
        try:
            oid = ObjectId(batch_id)
        except (InvalidId, TypeError):
            return None
        return await self.batches.find_one({"_id": oid})

    async def list_batches(self) -> List[dict]:
        return await self.batches.find({}).to_list(length=200)

    async def delete_batch(self, batch_id: str):
        try:
            oid = ObjectId(batch_id)
        except (InvalidId, TypeError):
            return
        await self.batches.delete_one({"_id": oid})

    async def update_batch_field(self, batch_id: str, field: str, value: Any):
        try:
            oid = ObjectId(batch_id)
        except (InvalidId, TypeError):
            return
        await self.batches.update_one({"_id": oid}, {"$set": {field: value}})

    async def name_exists(self, name: str) -> bool:
        doc = await self.batches.find_one({"name": {"$regex": f"^{re.escape(name)}$", "$options": "i"}})
        return bool(doc)

    async def find_batch_for_filename(self, file_name: str) -> Optional[dict]:
        """
        Matches a file to a batch by checking whether any of the batch's Anime Names
        appears inside the filename. Both sides are normalized (dots/underscores/dashes
        collapsed to single spaces, case-insensitive), so 'Black Torch' correctly matches
        filenames like 'Black.Torch...' or 'black_torch...'. When multiple batches could
        match, the one with the longest matching name wins (most specific match).
        """
        batches = await self.list_batches()
        fname_norm = normalize_for_match(file_name)
        best = None
        best_len = -1
        for b in batches:
            for name in b.get("anime_names", []):
                name_norm = normalize_for_match(name)
                if name_norm and name_norm in fname_norm and len(name_norm) > best_len:
                    best = b
                    best_len = len(name_norm)
        return best


db = Database()


# ==================== FORMAT HELPERS ====================
def apply_per_file_format(template: str, base_name: str, season: int, episode: int,
                           quality_idx: int, file_size: int, duration: int) -> str:
    replacements = {
        "{season}": f"{season:02d}" if season else "00",
        "{episode}": f"{episode:02d}" if episode else "00",
        "{quality}": quality_label(quality_idx) if quality_idx >= 0 else "HD",
        "{filename}": base_name,
        "{filesize}": humanbytes(file_size),
        "{duration}": str(timedelta(seconds=duration)) if duration else "00:00:00",
    }
    out = template
    for k, v in replacements.items():
        out = out.replace(k, v)
    return out


def sanitize_filename(name: str) -> str:
    return re.sub(r'[<>:"/\\|?*]', '', name).strip()


# ==================== KEYBOARDS ====================
def kb_batches_list(batches: List[dict]) -> InlineKeyboardMarkup:
    rows = []
    for b in batches:
        rows.append([InlineKeyboardButton(f"📁 {b['name']}", callback_data=f"batch_open_{b['_id']}")])
    rows.append([InlineKeyboardButton("➕ New Batch (use /new_batch)", callback_data="noop")])
    return InlineKeyboardMarkup(rows)


def kb_batch_actions(batch_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✏️ Edit", callback_data=f"batch_edit_{batch_id}"),
         InlineKeyboardButton("🗑️ Delete", callback_data=f"batch_delconfirm_{batch_id}")],
        [InlineKeyboardButton("⬅️ Back to list", callback_data="batch_list")],
    ])


def kb_batch_edit_menu(batch_id: str) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton("🖼️ Thumbnail", callback_data=f"f_thumbnail_{batch_id}"),
         InlineKeyboardButton("🎬 Cover", callback_data=f"f_cover_{batch_id}")],
        [InlineKeyboardButton("🏷️ Metadata", callback_data=f"f_metadata_{batch_id}")],
        [InlineKeyboardButton("✏️ Autorename Format", callback_data=f"f_autorename_{batch_id}")],
        [InlineKeyboardButton("💬 Autocaption Format", callback_data=f"f_autocaption_{batch_id}")],
        [InlineKeyboardButton("🎞️ Mediatype", callback_data=f"f_mediatype_{batch_id}")],
        [InlineKeyboardButton("🔤 Anime Names", callback_data=f"f_animenames_{batch_id}")],
        [InlineKeyboardButton("⬅️ Back", callback_data="batch_list")],
    ]
    return InlineKeyboardMarkup(rows)


def kb_back_field(batch_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data=f"batch_edit_{batch_id}")]])


def kb_metadata_menu(batch_id: str, enabled: bool) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("Title", callback_data=f"meta_title_{batch_id}"),
         InlineKeyboardButton("Author", callback_data=f"meta_author_{batch_id}")],
        [InlineKeyboardButton("Artist", callback_data=f"meta_artist_{batch_id}"),
         InlineKeyboardButton("Audio", callback_data=f"meta_audio_{batch_id}")],
        [InlineKeyboardButton("Subtitle", callback_data=f"meta_subtitle_{batch_id}"),
         InlineKeyboardButton("Video", callback_data=f"meta_video_{batch_id}")],
        [InlineKeyboardButton("Set All Fields", callback_data=f"meta_all_{batch_id}")],
        [InlineKeyboardButton(f"{'❌ Disable' if enabled else '✅ Enable'} Metadata",
                               callback_data=f"meta_toggle_{batch_id}")],
        [InlineKeyboardButton("⬅️ Back", callback_data=f"batch_edit_{batch_id}")],
    ])


def kb_mediatype(batch_id: str, current: str) -> InlineKeyboardMarkup:
    def lbl(t):
        return f"{'✅ ' if current == t else ''}{t.capitalize()}"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(lbl("document"), callback_data=f"mt_document_{batch_id}"),
         InlineKeyboardButton(lbl("video"), callback_data=f"mt_video_{batch_id}"),
         InlineKeyboardButton(lbl("audio"), callback_data=f"mt_audio_{batch_id}")],
        [InlineKeyboardButton("⬅️ Back", callback_data=f"batch_edit_{batch_id}")],
    ])


def kb_sequence_sort(user_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("1️⃣ Season → Quality → Episode", callback_data=f"seqsort_1_{user_id}")],
        [InlineKeyboardButton("2️⃣ Season → Episode → Quality", callback_data=f"seqsort_2_{user_id}")],
        [InlineKeyboardButton("3️⃣ Quality → Season → Episode", callback_data=f"seqsort_3_{user_id}")],
        [InlineKeyboardButton("❌ Cancel", callback_data="seq_cancel")],
    ])


def kb_queue_confirm(user_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🚀 Add to Queue", callback_data=f"seq_enqueue_{user_id}"),
         InlineKeyboardButton("❌ Cancel", callback_data="seq_cancel")],
    ])


# ==================== FILE PROCESSING HELPERS ====================
async def cleanup_files(*paths):
    """
    Safely deletes any number of files/dirs. No-ops for None/nonexistent paths.
    This is the single choke point all cleanup goes through, so it's safe to call
    it repeatedly on the same path (e.g. once mid-pipeline, once again in a
    failure handler) without raising.
    """
    for path in paths:
        try:
            if path and os.path.exists(path):
                if os.path.isfile(path):
                    os.remove(path)
                elif os.path.isdir(path):
                    shutil.rmtree(path)
        except Exception as e:
            print(f"Error removing {path}: {e}")


async def cleanup_stale_directories():
    """
    Startup sweep: wipes anything left behind in downloads/ and temp/ from a
    previous crashed/killed run, so orphaned files don't accumulate silently
    across restarts.
    """
    for folder in ("downloads", "temp"):
        try:
            if not os.path.isdir(folder):
                continue
            entries = os.listdir(folder)
            for entry in entries:
                await cleanup_files(os.path.join(folder, entry))
            if entries:
                print(f"🧹 Startup sweep: cleared {len(entries)} leftover file(s) from {folder}/")
        except Exception as e:
            print(f"Startup sweep error in {folder}/: {e}")


async def process_thumbnail(thumb_path):
    if not thumb_path or not os.path.exists(thumb_path):
        return None
    try:
        with Image.open(thumb_path) as img:
            if img.mode != "RGB":
                img = img.convert("RGB")
            img.thumbnail((320, 320))
            img.save(thumb_path, "JPEG", quality=85)
        return thumb_path
    except Exception as e:
        print(f"Thumbnail processing error: {e}")
        await cleanup_files(thumb_path)
        return None


async def process_cover(cover_path):
    """
    Unlike process_thumbnail, this does NOT force-resize to 320x320 or
    recompress at low quality — the whole point of `cover` is that it's a
    full-size poster image, not a squashed 200KB thumb. We only convert to
    RGB JPEG (Telegram expects a photo-like format) and enforce Telegram's
    ~10MB upload ceiling for photo-style attachments.
    """
    if not cover_path or not os.path.exists(cover_path):
        return None
    try:
        if os.path.getsize(cover_path) > Config.MAX_COVER_SIZE:
            print(f"Cover image too large ({humanbytes(os.path.getsize(cover_path))}), skipping cover.")
            await cleanup_files(cover_path)
            return None
        with Image.open(cover_path) as img:
            if img.mode != "RGB":
                img = img.convert("RGB")
            img.save(cover_path, "JPEG", quality=95)
        return cover_path
    except Exception as e:
        print(f"Cover processing error: {e}")
        await cleanup_files(cover_path)
        return None


async def progress_for_pyrogram(current, total, action_text, status_msg, start_time):
    """Updates status_msg roughly every ~3 seconds with a progress bar. No-ops if status_msg is None."""
    if not status_msg:
        return
    now = time.time()
    diff = now - start_time
    if diff > 0 and round(diff % 3) != 0 and current != total:
        return
    try:
        percentage = (current * 100 / total) if total else 0
        speed = current / diff if diff > 0 else 0
        eta = TimeFormatter(((total - current) / speed) * 1000) if speed > 0 else "0s"
        filled = int(percentage // 5)
        bar = "█" * filled + "░" * (20 - filled)
        await status_msg.edit_text(
            f"{action_text}\n\n"
            f"`{bar}` {percentage:.1f}%\n"
            f"» {humanbytes(current)} / {humanbytes(total)}\n"
            f"» Speed: {humanbytes(speed)}/s | ETA: {eta}"
        )
    except Exception:
        pass


async def add_metadata(input_path: str, output_path: str, meta: dict) -> str:
    ffmpeg_path = None
    for path in ["ffmpeg", "/usr/bin/ffmpeg", "/usr/local/bin/ffmpeg", "/bin/ffmpeg"]:
        if shutil.which(path):
            ffmpeg_path = path
            break
    if not ffmpeg_path:
        shutil.copy2(input_path, output_path)
        return output_path

    def esc(t):
        return (t or "").replace('"', '\\"').replace("'", "\\'")

    cmd = [
        ffmpeg_path, "-i", input_path, "-map", "0",
        "-c:v", "copy", "-c:a", "copy", "-c:s", "copy",
        "-metadata", f'title={esc(meta.get("title"))}',
        "-metadata", f'artist={esc(meta.get("artist"))}',
        "-metadata", f'author={esc(meta.get("author"))}',
        "-metadata:s:v", f'title={esc(meta.get("video"))}',
        "-metadata:s:a", f'title={esc(meta.get("audio"))}',
        "-metadata:s:s", f'title={esc(meta.get("subtitle"))}',
        "-y", output_path,
    ]
    try:
        process = await asyncio.wait_for(
            asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE),
            timeout=180,
        )
        await process.communicate()
        if process.returncode != 0 or not os.path.exists(output_path) or os.path.getsize(output_path) == 0:
            shutil.copy2(input_path, output_path)
    except asyncio.TimeoutError:
        shutil.copy2(input_path, output_path)
    return output_path


async def download_and_prepare_file(message: Message, batch: dict, season: int, episode: int,
                                     quality_idx: int, status_msg=None, file_label: str = "") -> Optional[dict]:
    """
    Downloads, tags metadata, and attaches a thumbnail (and, for videos, a
    cover) for one file.

    Cleanup guarantee: every path this call writes to disk (download, metadata
    copy, thumbnail, cover) is tracked in `created_paths`. If ANYTHING fails at
    any stage — download exception, incomplete download, unexpected error — every
    tracked path is deleted BEFORE this function returns None. The caller
    (process_job) awaits this call directly inside its per-file loop, so no
    file's temp artifacts can survive into the next iteration.
    """
    if message.document:
        file_name = message.document.file_name or "file"
        file_size = message.document.file_size
        media_type = "document"
        duration = 0
    elif message.video:
        file_name = message.video.file_name or "video.mp4"
        file_size = message.video.file_size
        media_type = "video"
        duration = message.video.duration or 0
    elif message.audio:
        file_name = message.audio.file_name or "audio.mp3"
        file_size = message.audio.file_size
        media_type = "audio"
        duration = message.audio.duration or 0
    else:
        return None

    if file_size and file_size > Config.MAX_FILE_SIZE:
        if status_msg:
            try:
                await status_msg.edit_text(
                    f"❌ `{file_name[:50]}` is {humanbytes(file_size)}, which exceeds the "
                    f"{humanbytes(Config.MAX_FILE_SIZE)} limit. Skipped."
                )
            except Exception:
                pass
        return None

    base_name = os.path.splitext(file_name)[0]
    original_ext = os.path.splitext(file_name)[1] or (".mp4" if media_type == "video" else ".mp3")

    mediapref = batch.get("mediatype", "document")
    send_as = mediapref if mediapref in ("document", "video", "audio") else "document"
    display_ext = original_ext

    rename_fmt = batch.get("autorename_format") or "{filename} S{season}E{episode} {quality}"
    new_filename = apply_per_file_format(rename_fmt, base_name, season, episode, quality_idx, file_size, duration)
    new_filename = sanitize_filename(new_filename)
    final_filename = new_filename + display_ext

    download_path = f"downloads/{message.chat.id}_{message.id}_{int(time.time())}{original_ext}"

    # Track every path created for THIS file so any failure path can wipe all of them.
    created_paths: List[str] = [download_path]

    try:
        # ---------- DOWNLOAD ----------
        start_time = time.time()
        try:
            file_path = await message.download(
                file_name=download_path,
                progress=progress_for_pyrogram,
                progress_args=(f"📥 Downloading {file_label}".strip(), status_msg, start_time),
            )
        except Exception as e:
            print(f"Download failed for `{file_name}`: {e}")
            raise  # handled by the outer except below, which cleans up created_paths

        if not file_path or not os.path.exists(file_path):
            print(f"Download incomplete for `{file_name}` (no file on disk after download() returned)")
            raise RuntimeError("download_incomplete")

        # ---------- METADATA ----------
        output_path = file_path
        meta = batch.get("metadata", {})
        if meta.get("enabled", True):
            if status_msg:
                try:
                    await status_msg.edit_text(f"⚙️ Adding metadata {file_label}\n`{file_name[:50]}`".strip())
                except Exception:
                    pass
            metadata_path = f"temp/{message.chat.id}_{message.id}_meta{original_ext}"
            created_paths.append(metadata_path)
            try:
                output_path = await add_metadata(file_path, metadata_path, meta)
                if output_path != file_path:
                    await cleanup_files(file_path)
            except Exception as e:
                print(f"Metadata error for `{file_name}`: {e}")
                output_path = file_path

        if output_path not in created_paths:
            created_paths.append(output_path)

        # ---------- THUMBNAIL ----------
        thumb_path = None
        thumb_file_id = batch.get("thumbnail")
        if thumb_file_id:
            candidate_thumb_path = f"temp/{message.chat.id}_{message.id}_thumb.jpg"
            created_paths.append(candidate_thumb_path)
            try:
                await app.download_media(thumb_file_id, file_name=candidate_thumb_path)
                thumb_path = await process_thumbnail(candidate_thumb_path)
            except Exception as e:
                print(f"Thumbnail error for `{file_name}`: {e}")
                await cleanup_files(candidate_thumb_path)
                thumb_path = None

        # ---------- COVER (video poster image, only meaningful when sending as video) ----------
        cover_path = None
        cover_file_id = batch.get("cover")
        if cover_file_id and send_as == "video":
            candidate_cover_path = f"temp/{message.chat.id}_{message.id}_cover.jpg"
            created_paths.append(candidate_cover_path)
            try:
                await app.download_media(cover_file_id, file_name=candidate_cover_path)
                cover_path = await process_cover(candidate_cover_path)
            except Exception as e:
                print(f"Cover error for `{file_name}`: {e}")
                await cleanup_files(candidate_cover_path)
                cover_path = None

        # ---------- CAPTION ----------
        caption_fmt = batch.get("autocaption_format") or "{filename}"
        caption = apply_per_file_format(caption_fmt, base_name, season, episode, quality_idx, file_size, duration)

        return {
            "output_path": output_path,
            "download_path": download_path,
            "final_filename": final_filename,
            "thumb_path": thumb_path,
            "cover_path": cover_path,
            "send_as": send_as,
            "caption": caption,
            "duration": duration,
        }

    except Exception as e:
        # Catch-all: download failure, incomplete download, or any unexpected error
        # anywhere above. Wipe every file created for THIS message right now —
        # this completes (is awaited) before process_job's loop advances to the
        # next file, so nothing lingers on disk.
        print(f"download_and_prepare_file aborted for `{file_name}`: {e}")
        await cleanup_files(*created_paths)
        return None


async def send_prepared_file(target_chat_id, prepared: dict, status_msg=None, file_label: str = "") -> Optional[Message]:
    send_as = prepared["send_as"]
    start_time = time.time()
    common = dict(
        chat_id=target_chat_id,
        caption=prepared["caption"][:1024] if prepared["caption"] else None,
        thumb=prepared["thumb_path"],
        file_name=prepared["final_filename"],
        progress=progress_for_pyrogram,
        progress_args=(f"📤 Uploading {file_label}".strip(), status_msg, start_time),
    )
    try:
        if send_as == "video":
            video_kwargs = dict(common)
            # Only pass `cover` if we actually have one AND the installed Pyrogram
            # build supports it — otherwise send_video() would raise TypeError
            # on an unexpected keyword argument.
            if prepared.get("cover_path") and SEND_VIDEO_SUPPORTS_COVER:
                video_kwargs["cover"] = prepared["cover_path"]
            return await app.send_video(video=prepared["output_path"], duration=prepared["duration"], **video_kwargs)
        elif send_as == "audio":
            return await app.send_audio(audio=prepared["output_path"], duration=prepared["duration"], **common)
        else:
            return await app.send_document(document=prepared["output_path"], **common)
    except Exception as e:
        print(f"Send failed as {send_as}, falling back to document: {e}")
        try:
            return await app.send_document(
                document=prepared["output_path"],
                chat_id=target_chat_id,
                caption=prepared["caption"][:1024] if prepared["caption"] else None,
                thumb=prepared["thumb_path"],
                file_name=prepared["final_filename"],
            )
        except Exception as e2:
            print(f"Fallback document send also failed: {e2}")
            return None


# ==================== QUEUE WORKER ====================
async def process_job(job: dict):
    """
    job = {
        "batch_id": str,
        "files": [{"message": Message, "season": int, "episode": int, "quality": int}, ...],
        "requested_by": int,
        "chat_id": int,
    }
    Downloads, renames, tags metadata, applies thumbnail/cover, and sends each
    file straight back into chat_id — no channel posting involved.

    Files are processed strictly one at a time in this loop. download_and_prepare_file
    guarantees its own full cleanup on failure (see its docstring), and the `finally`
    block below guarantees cleanup on success (after send) too — so by the time the
    loop reaches `continue`/the next iteration, this file's temp footprint is zero
    either way.
    """
    batch = await db.get_batch(job["batch_id"])
    requested_by = job.get("requested_by")
    target_chat_id = job.get("chat_id", requested_by)

    if not batch:
        if requested_by:
            try:
                await app.send_message(requested_by, "❌ This batch no longer exists (it may have been deleted). Job skipped.")
            except Exception:
                pass
        return

    files = job["files"]
    total = len(files)
    status_msg = None
    if requested_by:
        try:
            status_msg = await app.send_message(
                requested_by, f"🔄 **Processing batch `{batch['name']}`** — {total} file(s)..."
            )
        except Exception:
            status_msg = None

    completed = 0
    failed = 0
    for idx, f in enumerate(files, 1):
        message = f["message"]
        label = f"({idx}/{total})" if total > 1 else ""
        fname = get_msg_fname(message)
        prepared = None
        try:
            if status_msg:
                try:
                    await status_msg.edit_text(f"🔄 **File {idx}/{total}**\n`{fname[:50]}`\n\n📥 Downloading...")
                except Exception:
                    pass

            # If this fails at any point (download or after), download_and_prepare_file
            # has already cleaned up all of THIS file's temp artifacts before returning.
            prepared = await download_and_prepare_file(
                message, batch, f["season"], f["episode"], f["quality"],
                status_msg=status_msg, file_label=label,
            )

            if prepared:
                if status_msg:
                    try:
                        await status_msg.edit_text(
                            f"🔄 **File {idx}/{total}**\n`{prepared['final_filename'][:50]}`\n\n📤 Uploading..."
                        )
                    except Exception:
                        pass
                sent = await send_prepared_file(target_chat_id, prepared, status_msg=status_msg, file_label=label)
                if sent:
                    completed += 1
                else:
                    failed += 1
            else:
                failed += 1
                if requested_by:
                    try:
                        await app.send_message(requested_by, f"❌ Failed to process `{fname[:50]}`. Temp files cleaned up.")
                    except Exception:
                        pass
        except Exception as e:
            failed += 1
            print(f"Error processing file in job: {e}")
        finally:
            # Belt-and-suspenders: if `prepared` came back non-None (download succeeded)
            # this cleans up download/output/thumb/cover after the send attempt, whether
            # the send succeeded or failed. This ALWAYS completes before the loop moves on.
            if prepared:
                await cleanup_files(
                    prepared.get("download_path"),
                    prepared.get("output_path"),
                    prepared.get("thumb_path"),
                    prepared.get("cover_path"),
                )

    if status_msg:
        try:
            await status_msg.delete()
        except Exception:
            pass
    if requested_by:
        summary = f"✅ **Batch `{batch['name']}` done!** {completed} file(s) sent"
        if failed:
            summary += f", {failed} failed"
        summary += "."
        try:
            await app.send_message(requested_by, summary)
        except Exception:
            pass


async def queue_worker():
    print("👷 Queue Worker: Started")
    while True:
        job = await file_queue.get()
        try:
            await process_job(job)
        except Exception as e:
            print(f"⚠️ Job processing error: {e}")
        file_queue.task_done()


# ==================== COMMAND HANDLERS ====================
NON_INPUT_COMMANDS = ["start", "help", "new_batch", "edit_batch", "ssequence", "esequence", "sequence_mode", "cancel"]


@app.on_message(filters.command("start") & filters.private)
async def start_cmd(client, message: Message):
    await db.add_user(message.from_user.id)
    await message.reply_text(
        "**👋 Welcome to the Anime Auto-Rename Bot!**\n\n"
        "Set up a **batch** once per anime — thumbnail, cover, autorename format, caption format, metadata, and "
        "output type — and I'll remember it. Next time, just send a file: I auto-detect which anime/batch it "
        "belongs to by matching its filename against the Anime Names you saved, then rename it, apply the "
        "thumbnail/cover/metadata/caption, and send it straight back to you.\n\n"
        "**Batch management (configure once per anime):**\n"
        "• /new_batch — create a new batch\n"
        "• /edit_batch — edit or delete an existing batch\n\n"
        "**Sequence mode (multiple files, sorted order):**\n"
        "• /ssequence — start collecting files\n"
        "• /esequence — finish, choose sort mode, review order, then add to queue\n"
        "• /sequence_mode [1|2|3] — view/set your default sort mode\n\n"
        "Just send a file directly (outside sequence mode) any time and I'll auto-identify its batch and queue it.\n\n"
        "Use /cancel any time to abort whatever I'm currently asking you for."
    )


@app.on_message(filters.command("help") & filters.private)
async def help_cmd(client, message: Message):
    await start_cmd(client, message)


@app.on_message(filters.command("cancel") & filters.private)
async def cancel_cmd(client, message: Message):
    uid = message.from_user.id
    had_state = uid in conversation_state
    conversation_state.pop(uid, None)
    if uid in sequence_sessions:
        sequence_sessions.pop(uid, None)
        had_state = True
    await message.reply_text("✅ Cancelled." if had_state else "Nothing to cancel.")


@app.on_message(filters.command("new_batch") & filters.private)
async def new_batch_cmd(client, message: Message):
    conversation_state[message.from_user.id] = {"action": "new_batch_name"}
    await message.reply_text(
        "**📁 New Batch**\n\nSend me the name for this batch (e.g. the anime's name).\nUse /cancel to abort."
    )


@app.on_message(filters.command("edit_batch") & filters.private)
async def edit_batch_cmd(client, message: Message):
    batches = await db.list_batches()
    if not batches:
        await message.reply_text("📭 No batches yet. Use /new_batch to create one.")
        return
    await message.reply_text("**📁 Your Batches**\n\nTap a batch to edit or delete it:", reply_markup=kb_batches_list(batches))


@app.on_message(filters.command("sequence_mode") & filters.private)
async def sequence_mode_cmd(client, message: Message):
    uid = message.from_user.id
    await db.add_user(uid)
    MODES = {1: "Season → Quality → Episode", 2: "Season → Episode → Quality", 3: "Quality → Season → Episode"}
    if len(message.command) == 1:
        current = await db.get_sequence_mode(uid)
        await message.reply_text(
            f"🔄 **Current Sequence Mode:** `{current}` — {MODES[current]}\n\n"
            "**Available modes:**\n• 1: Season → Quality → Episode\n• 2: Season → Episode → Quality\n"
            "• 3: Quality → Season → Episode\n\nUse `/sequence_mode [1|2|3]` to change."
        )
        return
    try:
        mode = int(message.command[1])
        assert mode in (1, 2, 3)
    except (ValueError, AssertionError):
        await message.reply_text("❌ Use 1, 2, or 3.")
        return
    await db.set_sequence_mode(uid, mode)
    await message.reply_text(f"✅ Sequence mode set to **{mode}** — {MODES[mode]}")


@app.on_message(filters.command("ssequence") & filters.private)
async def ssequence_cmd(client, message: Message):
    uid = message.from_user.id
    if uid in sequence_sessions and sequence_sessions[uid].get("active"):
        await message.reply_text("⚠️ You're already collecting files for a sequence. Use /esequence to finish, or /cancel to abort.")
        return
    sequence_sessions[uid] = {"active": True, "batch_id": None, "files": []}
    await message.reply_text(
        "🔄 **Sequence mode started!**\n\nSend me all the files for this batch of episodes. "
        "They'll be saved (not processed) until you run /esequence.\n\nUse /cancel to abort."
    )


@app.on_message(filters.command("esequence") & filters.private)
async def esequence_cmd(client, message: Message):
    uid = message.from_user.id
    session = sequence_sessions.get(uid)
    if not session or not session.get("active"):
        await message.reply_text("❌ You're not in sequence mode. Start with /ssequence first.")
        return
    session["active"] = False
    files = session["files"]
    if not files:
        sequence_sessions.pop(uid, None)
        await message.reply_text("⚠️ No files were saved. Sequence cancelled.")
        return
    await message.reply_text(f"📁 **{len(files)} file(s) saved.**\n\nChoose a sort mode:", reply_markup=kb_sequence_sort(uid))


# ==================== SEQUENCE SORT HELPERS ====================
def sort_key_for_mode(finfo: Tuple[int, int, int], mode: int):
    season, episode, quality = finfo
    q = quality if quality >= 0 else 0
    if mode == 1:
        return (season, q, episode)
    elif mode == 2:
        return (season, episode, q)
    else:
        return (q, season, episode)


def generate_sort_summary(sorted_entries: List[dict], mode: int) -> str:
    if not sorted_entries:
        return "No files."
    lines = []
    label = {1: "Season › Quality › Episode", 2: "Season › Episode › Quality", 3: "Quality › Season › Episode"}[mode]
    lines.append(f"🔀 **Sorted: {label}**\n")
    for e in sorted_entries:
        s, ep, q = e["season"], e["episode"], e["quality"]
        qlabel = quality_label(q) if q >= 0 else "HD"
        lines.append(f"• S{s:02d}E{ep:02d} - {qlabel} - `{get_msg_fname(e['message'])[:40]}`")
    return "\n".join(lines)


# ==================== FILE HANDLER ====================
@app.on_message(filters.private & (filters.document | filters.video | filters.audio))
async def file_handler(client, message: Message):
    uid = message.from_user.id
    await db.add_user(uid)
    file_name = get_msg_fname(message)

    # Case A: user is in an active sequence-collection session
    session = sequence_sessions.get(uid)
    if session and session.get("active"):
        batch = await db.find_batch_for_filename(file_name)
        if not batch:
            await message.reply_text(f"❌ Can't identify a batch for `{file_name[:60]}` — not added to sequence.")
            return
        if session["batch_id"] is None:
            session["batch_id"] = str(batch["_id"])
        elif session["batch_id"] != str(batch["_id"]):
            await message.reply_text(
                f"⚠️ `{file_name[:60]}` belongs to a different batch than the rest of this sequence — skipped.\n"
                "A sequence session can only contain files from one batch."
            )
            return
        session["files"].append(message)
        await message.reply_text(f"📥 Saved for sequencing ({len(session['files'])} file(s) so far).")
        return

    # Case B: normal single-file auto-identify & queue
    batch = await db.find_batch_for_filename(file_name)
    if not batch:
        await message.reply_text(
            f"❌ **Can't identify this file.**\n\n`{file_name[:80]}`\n\n"
            "No batch's Anime Names matched this filename.\n\n"
            "_Tip: check /edit_batch → the batch → 🔤 Anime Names is set, and that the name is actually "
            "a substring of your filename (dots/underscores/dashes are treated as spaces automatically)._"
        )
        return

    season, episode, quality = extract_file_info(file_name)
    job = {
        "batch_id": str(batch["_id"]),
        "files": [{"message": message, "season": season, "episode": episode, "quality": quality}],
        "requested_by": uid,
        "chat_id": message.chat.id,
    }
    await file_queue.put(job)
    await message.reply_text(
        f"✅ **Identified as batch `{batch['name']}`.**\n"
        f"Detected: S{season:02d}E{episode:02d} - {quality_label(quality) if quality >= 0 else 'HD'}\n\n"
        f"📥 Queued for processing (jobs ahead: {file_queue.qsize() - 1})."
    )


# ==================== CONVERSATION INPUT HANDLER (text/photo) ====================
@app.on_message(filters.private & (filters.text | filters.photo) & ~filters.command(NON_INPUT_COMMANDS))
async def conversation_input_handler(client, message: Message):
    uid = message.from_user.id
    state = conversation_state.get(uid)
    if not state:
        return

    action = state.get("action")

    if action == "new_batch_name":
        if not message.text:
            await message.reply_text("❌ Please send a text name for the batch.")
            return
        name = message.text.strip()
        if not name:
            await message.reply_text("❌ Batch name can't be empty.")
            return
        if await db.name_exists(name):
            await message.reply_text("❌ A batch with that name already exists. Choose a different name, or /cancel.")
            return
        batch_id = await db.create_batch(name)
        conversation_state.pop(uid, None)
        await message.reply_text(
            f"✅ **Batch `{name}` created!**\n\nNow configure it:",
            reply_markup=kb_batch_edit_menu(batch_id),
        )
        return

    if action == "edit_field":
        batch_id = state["batch_id"]
        field = state["field"]
        batch = await db.get_batch(batch_id)
        if not batch:
            conversation_state.pop(uid, None)
            await message.reply_text("❌ This batch no longer exists.")
            return

        if field == "thumbnail":
            if not message.photo:
                await message.reply_text("❌ Please send a **photo** to use as the thumbnail, or /cancel.")
                return
            file_id = message.photo.file_id
            await db.update_batch_field(batch_id, "thumbnail", file_id)
            conversation_state.pop(uid, None)
            await message.reply_text("✅ Thumbnail updated!", reply_markup=kb_back_field(batch_id))
            return

        if field == "cover":
            if not message.photo:
                await message.reply_text("❌ Please send a **photo** to use as the cover, or /cancel.")
                return
            file_id = message.photo.file_id
            await db.update_batch_field(batch_id, "cover", file_id)
            conversation_state.pop(uid, None)
            note = "" if SEND_VIDEO_SUPPORTS_COVER else (
                "\n\n⚠️ Your current Pyrogram build doesn't support attaching `cover` yet — "
                "it's saved and will be used automatically once you install a build that does "
                "(e.g. `pip install pyrofork`)."
            )
            await message.reply_text(
                f"✅ Cover updated! It'll be attached when files from this batch are sent as **video**.{note}",
                reply_markup=kb_back_field(batch_id),
            )
            return

        if field in ("autorename", "autocaption", "animenames"):
            if not message.text:
                await message.reply_text("❌ Please send this as text, or /cancel.")
                return
            text = message.text.strip()

            if field == "autorename":
                await db.update_batch_field(batch_id, "autorename_format", text)
                conversation_state.pop(uid, None)
                await message.reply_text(f"✅ Autorename format set:\n`{text}`", reply_markup=kb_back_field(batch_id))
                return

            if field == "autocaption":
                await db.update_batch_field(batch_id, "autocaption_format", text)
                conversation_state.pop(uid, None)
                await message.reply_text(f"✅ Autocaption format set:\n`{text}`", reply_markup=kb_back_field(batch_id))
                return

            if field == "animenames":
                names = [n.strip() for n in re.split(r'[,\n]', text) if n.strip()]
                if not names:
                    await message.reply_text("❌ No valid names found. Try again, or /cancel.")
                    return
                await db.update_batch_field(batch_id, "anime_names", names)
                conversation_state.pop(uid, None)
                await message.reply_text(
                    f"✅ Anime Names set to: `{', '.join(names)}`\n\n"
                    "_Matching ignores case and treats dots/underscores/dashes as spaces, "
                    "so this will match filenames using any of those separator styles._",
                    reply_markup=kb_back_field(batch_id),
                )
                return
        return

    if action == "edit_metadata_field":
        batch_id = state["batch_id"]
        field = state["field"]
        if not message.text:
            await message.reply_text("❌ Please send this as text, or /cancel.")
            return
        text = message.text.strip()
        if field == "all":
            for f in ("title", "author", "artist", "audio", "subtitle", "video"):
                await db.update_batch_field(batch_id, f"metadata.{f}", text)
            conversation_state.pop(uid, None)
            await message.reply_text(f"✅ All metadata fields set to: `{text}`", reply_markup=kb_back_field(batch_id))
            return
        else:
            await db.update_batch_field(batch_id, f"metadata.{field}", text)
            conversation_state.pop(uid, None)
            await message.reply_text(f"✅ Metadata `{field}` set to: `{text}`", reply_markup=kb_back_field(batch_id))
            return


# ==================== CALLBACK QUERY HANDLER ====================
FIELD_PROMPTS = {
    "autorename": "✏️ **Autorename Format**\n\nSend the format string. Available variables:\n"
                  "`{filename}` `{season}` `{episode}` `{quality}` `{filesize}` `{duration}`\n\n"
                  "Example: `JujutsuKaisen S{season} - E{episode} [Dual] {quality} @AnimeMultiDub`",
    "autocaption": "💬 **Autocaption Format**\n\nSame variables as autorename. Send the new caption format.",
    "animenames": "🔤 **Anime Names**\n\nSend one or more names used to identify files for this batch "
                  "(comma or newline separated). A file is matched if any of these names appears in its filename "
                  "(matching ignores case and treats dots/underscores/dashes as spaces).",
}


async def show_batch_info(cq, batch_id: str):
    batch = await db.get_batch(batch_id)
    if not batch:
        await cq.message.edit_text("❌ This batch no longer exists.")
        return
    meta = batch.get("metadata", {})
    lines = [
        f"**📁 Batch: {batch['name']}**\n",
        f"🖼️ Thumbnail: {'✅ Set' if batch.get('thumbnail') else '❌ Not set'}",
        f"🎬 Cover: {'✅ Set' if batch.get('cover') else '❌ Not set'}"
        + ("" if SEND_VIDEO_SUPPORTS_COVER else " _(Pyrogram build has no cover support yet)_"),
        f"🏷️ Metadata: {'✅ Enabled' if meta.get('enabled', True) else '❌ Disabled'}",
        f"✏️ Autorename: `{batch.get('autorename_format') or 'Not set (using default)'}`",
        f"💬 Autocaption: `{batch.get('autocaption_format') or 'Not set (using default)'}`",
        f"🎞️ Mediatype: `{batch.get('mediatype', 'document')}`",
        f"🔤 Anime Names: `{', '.join(batch.get('anime_names', [])) or 'Not set'}`",
    ]
    await cq.message.edit_text("\n".join(lines), reply_markup=kb_batch_actions(batch_id))


@app.on_callback_query()
async def callback_handler(client, cq):
    try:
        data = cq.data
        uid = cq.from_user.id

        if data == "noop":
            await cq.answer()
            return

        if data == "batch_list":
            batches = await db.list_batches()
            if not batches:
                await cq.message.edit_text("📭 No batches yet. Use /new_batch to create one.")
            else:
                await cq.message.edit_text("**📁 Your Batches**\n\nTap a batch to edit or delete it:", reply_markup=kb_batches_list(batches))
            await cq.answer()
            return

        if data.startswith("batch_open_"):
            batch_id = data[len("batch_open_"):]
            await show_batch_info(cq, batch_id)
            await cq.answer()
            return

        if data.startswith("batch_edit_"):
            batch_id = data[len("batch_edit_"):]
            batch = await db.get_batch(batch_id)
            if not batch:
                await cq.message.edit_text("❌ This batch no longer exists.")
                await cq.answer()
                return
            await cq.message.edit_text(f"**✏️ Editing: {batch['name']}**\n\nChoose a field:", reply_markup=kb_batch_edit_menu(batch_id))
            await cq.answer()
            return

        if data.startswith("batch_delconfirm_"):
            batch_id = data[len("batch_delconfirm_"):]
            buttons = InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, delete", callback_data=f"batch_delyes_{batch_id}"),
                 InlineKeyboardButton("❌ No", callback_data=f"batch_open_{batch_id}")],
            ])
            await cq.message.edit_text("⚠️ **Are you sure you want to delete this batch?** This cannot be undone.", reply_markup=buttons)
            await cq.answer()
            return

        if data.startswith("batch_delyes_"):
            batch_id = data[len("batch_delyes_"):]
            await db.delete_batch(batch_id)
            await cq.message.edit_text("🗑️ Batch deleted.")
            await cq.answer("Deleted")
            return

        if data.startswith("f_"):
            rest = data[len("f_"):]
            field, batch_id = rest.split("_", 1)
            batch = await db.get_batch(batch_id)
            if not batch:
                await cq.message.edit_text("❌ This batch no longer exists.")
                await cq.answer()
                return

            if field == "thumbnail":
                conversation_state[uid] = {"action": "edit_field", "field": "thumbnail", "batch_id": batch_id}
                await cq.message.edit_text("🖼️ **Send a photo** to use as this batch's thumbnail.\nUse /cancel to abort.",
                                            reply_markup=kb_back_field(batch_id))
            elif field == "cover":
                conversation_state[uid] = {"action": "edit_field", "field": "cover", "batch_id": batch_id}
                cover_note = "" if SEND_VIDEO_SUPPORTS_COVER else (
                    "\n\n⚠️ Note: your installed Pyrogram build doesn't support sending `cover` yet. "
                    "You can still set one now — it'll just wait until you upgrade."
                )
                await cq.message.edit_text(
                    "🎬 **Send a photo** to use as this batch's cover.\n\n"
                    "This is the large poster image shown before a video plays (only applies when this "
                    "batch's Mediatype is set to `video`). It isn't compressed down to 200KB like the "
                    "thumbnail — send your best-quality artwork." + cover_note + "\n\nUse /cancel to abort.",
                    reply_markup=kb_back_field(batch_id),
                )
            elif field == "metadata":
                meta = batch.get("metadata", {})
                await cq.message.edit_text("🏷️ **Metadata Settings**\n\nChoose a field to edit:",
                                            reply_markup=kb_metadata_menu(batch_id, meta.get("enabled", True)))
            elif field in ("autorename", "autocaption", "animenames"):
                conversation_state[uid] = {"action": "edit_field", "field": field, "batch_id": batch_id}
                await cq.message.edit_text(FIELD_PROMPTS[field] + "\n\nUse /cancel to abort.", reply_markup=kb_back_field(batch_id))
            elif field == "mediatype":
                await cq.message.edit_text("🎞️ **Choose output media type:**", reply_markup=kb_mediatype(batch_id, batch.get("mediatype", "document")))
            await cq.answer()
            return

        if data.startswith("meta_"):
            rest = data[len("meta_"):]
            field, batch_id = rest.split("_", 1)
            batch = await db.get_batch(batch_id)
            if not batch:
                await cq.message.edit_text("❌ This batch no longer exists.")
                await cq.answer()
                return
            if field == "toggle":
                meta = batch.get("metadata", {})
                new_val = not meta.get("enabled", True)
                await db.update_batch_field(batch_id, "metadata.enabled", new_val)
                meta["enabled"] = new_val
                await cq.message.edit_text("🏷️ **Metadata Settings**\n\nChoose a field to edit:",
                                            reply_markup=kb_metadata_menu(batch_id, new_val))
                await cq.answer(f"Metadata {'enabled' if new_val else 'disabled'}")
                return
            conversation_state[uid] = {"action": "edit_metadata_field", "field": field, "batch_id": batch_id}
            label = "all fields" if field == "all" else field
            await cq.message.edit_text(f"🏷️ Send the new value for **{label}**.\nUse /cancel to abort.", reply_markup=kb_back_field(batch_id))
            await cq.answer()
            return

        if data.startswith("mt_"):
            rest = data[len("mt_"):]
            media_type, batch_id = rest.split("_", 1)
            await db.update_batch_field(batch_id, "mediatype", media_type)
            await cq.message.edit_text(f"🎞️ **Mediatype updated!**\nCurrent: `{media_type}`", reply_markup=kb_mediatype(batch_id, media_type))
            await cq.answer(f"Set to {media_type}")
            return

        if data.startswith("seqsort_"):
            rest = data[len("seqsort_"):]
            mode_str, session_uid_str = rest.split("_", 1)
            mode = int(mode_str)
            session_uid = int(session_uid_str)
            if uid != session_uid:
                await cq.answer("This isn't for you.", show_alert=True)
                return
            session = sequence_sessions.get(session_uid)
            if not session or not session.get("files"):
                await cq.answer("No files found.", show_alert=True)
                return

            await cq.message.edit_text("🔀 **Sorting files...**")

            entries = []
            for msg in session["files"]:
                s, e, q = extract_file_info(get_msg_fname(msg))
                entries.append({"message": msg, "season": s, "episode": e, "quality": q})
            entries.sort(key=lambda x: sort_key_for_mode((x["season"], x["episode"], x["quality"]), mode))
            session["sorted_entries"] = entries
            session["mode"] = mode

            for e in entries:
                try:
                    await e["message"].copy(chat_id=session_uid)
                    await asyncio.sleep(0.3)
                except Exception as ex:
                    print(f"Failed to forward file during sort preview: {ex}")

            summary = generate_sort_summary(entries, mode)
            await client.send_message(session_uid, f"📁 **{len(entries)} file(s) sorted.**\n\n{summary}",
                                       reply_markup=kb_queue_confirm(session_uid))
            await cq.answer("Sorted!")
            return

        if data.startswith("seq_enqueue_"):
            session_uid = int(data[len("seq_enqueue_"):])
            if uid != session_uid:
                await cq.answer("This isn't for you.", show_alert=True)
                return
            session = sequence_sessions.get(session_uid)
            if not session or "sorted_entries" not in session:
                await cq.answer("No sorted files to enqueue.", show_alert=True)
                return
            entries = session["sorted_entries"]
            job = {
                "batch_id": session["batch_id"],
                "files": [{"message": e["message"], "season": e["season"], "episode": e["episode"], "quality": e["quality"]} for e in entries],
                "requested_by": session_uid,
                "chat_id": session_uid,
            }
            await file_queue.put(job)
            sequence_sessions.pop(session_uid, None)
            await cq.message.edit_text(f"✅ **{len(entries)} file(s) added to the queue in sorted order!**", reply_markup=None)
            await cq.answer("Queued!")
            return

        if data == "seq_cancel":
            sequence_sessions.pop(uid, None)
            await cq.message.edit_text("❌ Sequence cancelled.")
            await cq.answer("Cancelled")
            return

        await cq.answer()
    except Exception as e:
        print(f"Error in callback handler: {e}")
        try:
            await cq.answer("Something went wrong.", show_alert=True)
        except Exception:
            pass


# ==================== MAIN ====================
async def main():
    await cleanup_stale_directories()
    await app.start()
    await db.init_db()
    asyncio.create_task(queue_worker())
    me = await app.get_me()
    print(f"✅ Bot started as @{me.username}")
    print(f"✅ Bot ID: {me.id}")
    print("✅ Batch Auto-Rename Bot is ready. Channel posting removed — files are sent back to the requester.")
    await idle()
    await app.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    try:
        subprocess.run(["ffmpeg", "-version"], capture_output=True, text=True, check=True)
        print("✅ FFmpeg is installed and working")
    except Exception:
        print("⚠️ WARNING: FFmpeg not found! Metadata embedding will not work.")

    print("\n" + "=" * 60)
    print("🚀 Starting Batch Auto-Rename Bot...")
    print("=" * 60)
    print(f"👑 Admins (informational only, not enforced): {Config.ADMIN}")
    print(f"📦 Max File Size: {humanbytes(Config.MAX_FILE_SIZE)}")
    print("📁 Commands: /new_batch /edit_batch")
    print("🔄 Sequence: /ssequence /esequence /sequence_mode [1|2|3]")
    print("🤖 Bot is running. Press Ctrl+C to stop.")
    print("=" * 60 + "\n")
    try:
        app.run(main())
    except KeyboardInterrupt:
        print("\n👋 Bot stopped by user")
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()
