import asyncio
import os
import base64
import secrets
import string
import re
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor
from dotenv import load_dotenv
import pymongo
from pyrogram import Client, filters
from pyrogram.types import (
    InlineKeyboardMarkup, InlineKeyboardButton, 
    ForceReply, ReplyKeyboardMarkup, KeyboardButton
)
from pyrogram.errors import FloodWait, RPCError
import logging
import signal

load_dotenv()

try:
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
except ImportError:
    pass

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def _env_int(name: str, default: int = 0) -> int:
    try:
        return int(os.getenv(name, str(default)).strip() or default)
    except ValueError:
        return default

# ==================== BOT CONFIGURATION ====================
API_ID = _env_int("API_ID", 0)
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
ADMIN_ID = _env_int("ADMIN_ID", 0)
CHANNEL_ID = _env_int("CHANNEL_ID", 0)
BOT_USERNAME = os.getenv("BOT_USERNAME", "").lstrip("@")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "dating_bot")

# Performance settings
MAX_WORKERS = 16
BULK_OPERATION_SIZE = 50
RATE_LIMIT_DELAY = 0.1

os.makedirs("user_media", exist_ok=True)

# ==================== DATABASE SETUP ====================
mongo = pymongo.MongoClient(
    MONGO_URI,
    maxPoolSize=50,
    connectTimeoutMS=30000,
    socketTimeoutMS=30000,
    serverSelectionTimeoutMS=30000
)
db = mongo[MONGO_DB]
users = db.users
temp = db.temp
posts = db.posts
admin_logs = db.admin_logs
user_stats = db.user_stats

# Thread pool for blocking operations
executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)

# ==================== UTILITY FUNCTIONS ====================
def get_utc_now():
    """Get current UTC datetime with timezone awareness"""
    return datetime.now(timezone.utc)

def generate_unique_id(length=8):
    """Generate unique ID with better randomness"""
    chars = string.ascii_uppercase + string.digits
    return ''.join(secrets.choice(chars) for _ in range(length))

def sanitize_input(text, max_length=1000):
    """Sanitize user input to prevent spam and malicious content"""
    if not text or not isinstance(text, str):
        return ""
    
    # Remove excessive whitespace and limit length
    text = text.strip()[:max_length]
    
    spam_patterns = [
        r'(.)\1{10,}',  # Repeated characters
    ]
    
    for pattern in spam_patterns:
        text = re.sub(pattern, r'\1\1\1', text)
    
    return text.strip()

def is_spam_content(text):
    """Basic spam detection"""
    if not text:
        return False
    
    spam_indicators = [
        len(text) > 2000,
        text.count('http') > 3,
        len(text) >= 12 and len(set(text.lower())) < 5,
        text.upper() == text and len(text) > 40 and any(c.isalpha() for c in text),
    ]
    
    return any(spam_indicators)

# Rate limiting storage
user_last_action = {}
RATE_LIMIT_SECONDS = 2

def check_rate_limit(user_id):
    """Simple rate limiting check with periodic pruning."""
    now = get_utc_now().timestamp()
    if len(user_last_action) > 5000:
        cutoff = now - (RATE_LIMIT_SECONDS * 10)
        for uid, ts in list(user_last_action.items()):
            if ts < cutoff:
                user_last_action.pop(uid, None)
    last_time = user_last_action.get(user_id, 0)
    if now - last_time < RATE_LIMIT_SECONDS:
        return False
    user_last_action[user_id] = now
    return True


def ensure_indexes():
    """Create MongoDB indexes and TTL on temp sessions."""
    try:
        users.create_index("user_id", unique=True)
        users.create_index("unique_code", unique=True, sparse=True)
        posts.create_index([("user_id", pymongo.ASCENDING), ("date", pymongo.DESCENDING)])
        temp.create_index("created_at", expireAfterSeconds=86400)
        logger.info("MongoDB indexes ensured.")
    except Exception as e:
        logger.warning(f"Index setup skipped: {e}")

AGE_RANGES = [
    ("18-22", 18, 22),
    ("23-27", 23, 27),
    ("28-35", 28, 35),
    ("36-45", 36, 45),
    ("Any", None, None),
]

# ==================== PERFORMANCE-OPTIMIZED DB OPERATIONS ====================
async def run_blocking(fn, *args, **kwargs):
    """Optimized blocking operation runner with error handling and retry logic"""
    max_retries = 3
    for attempt in range(max_retries):
        try:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(executor, lambda: fn(*args, **kwargs))
        except (pymongo.errors.ConnectionFailure, pymongo.errors.ServerSelectionTimeoutError) as e:
            if attempt < max_retries - 1:
                logger.warning(f"DB connection error (attempt {attempt + 1}): {e}, retrying...")
                await asyncio.sleep(0.5 * (2 ** attempt))
                continue
            logger.error(f"DB operation failed after {max_retries} attempts: {e}")
            raise
        except Exception as e:
            logger.error(f"Blocking operation error: {e}")
            raise

async def get_user(uid):
    """Get user with connection pooling"""
    return await run_blocking(users.find_one, {"user_id": uid})

async def get_user_by_code(code):
    """Get user by code with connection pooling"""
    return await run_blocking(users.find_one, {"unique_code": code})

async def upsert_user(uid, doc):
    """Optimized upsert operation"""
    doc["user_id"] = uid
    doc["last_seen"] = get_utc_now()
    return await run_blocking(users.update_one, {"user_id": uid}, {"$set": doc}, True)

async def save_user_partial(uid, patch):
    """Partial update with timestamp"""
    patch["last_seen"] = get_utc_now()
    return await run_blocking(users.update_one, {"user_id": uid}, {"$set": patch}, True)

async def find_users_list(query, limit=200):
    """Optimized user listing"""
    return await run_blocking(lambda: list(users.find(query).limit(limit)))

async def temp_get(uid):
    """Get temp data with TTL"""
    return await run_blocking(temp.find_one, {"user_id": uid})

async def temp_set(uid, data):
    """Set temp data with TTL"""
    data["user_id"] = uid
    data["created_at"] = get_utc_now()
    return await run_blocking(temp.update_one, {"user_id": uid}, {"$set": data}, True)

async def temp_del(uid):
    """Delete temp data"""
    return await run_blocking(temp.delete_one, {"user_id": uid})

async def save_post_record(uid, msg_id):
    """Save post record"""
    return await run_blocking(posts.insert_one, {
        "user_id": uid, 
        "msg_id": msg_id, 
        "date": get_utc_now()
    })

async def save_admin_log(action, user_id, details):
    """Save admin log"""
    log = {
        "action": action,
        "user_id": user_id,
        "details": details,
        "timestamp": get_utc_now()
    }
    return await run_blocking(admin_logs.insert_one, log)

async def update_user_stats(uid, field):
    """Update user statistics"""
    return await run_blocking(user_stats.update_one, 
                            {"user_id": uid}, 
                            {"$inc": {field: 1}, "$set": {"last_active": get_utc_now()}}, 
                            True)

# ==================== OPTIMIZED KEYBOARDS ====================
def get_main_keyboard():
    """Optimized main keyboard"""
    return ReplyKeyboardMarkup([
        [KeyboardButton("👤 My Profile"), KeyboardButton("🔍 Find People")],
        [KeyboardButton("📝 Create Post"), KeyboardButton("ℹ️ Help")]
    ], resize_keyboard=True, placeholder="Choose an option...")

def get_profile_keyboard():
    """Optimized profile keyboard"""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✏️ Edit Profile", callback_data="cb_edit_profile")],
        [InlineKeyboardButton("📝 Create Post", callback_data="cb_create_post")],
        [InlineKeyboardButton("🔗 Share Profile", callback_data="cb_share_profile")],
        [InlineKeyboardButton("❌ Delete Profile", callback_data="cb_delete_profile")]
    ])

def get_search_gender_keyboard():
    """Optimized search gender keyboard"""
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("👨 Male", callback_data="search_gen_Male"),
            InlineKeyboardButton("👩 Female", callback_data="search_gen_Female")
        ],
        [
            InlineKeyboardButton("⚧ Other", callback_data="search_gen_Other"),
            InlineKeyboardButton("🌈 Any", callback_data="search_gen_Any")
        ]
    ])

def get_age_range_keyboard():
    """Optimized age range keyboard"""
    buttons = []
    for label, a, b in AGE_RANGES:
        emoji = "🎯" if label == "Any" else "🔢"
        buttons.append(InlineKeyboardButton(f"{emoji} {label}", callback_data=f"search_age_{label}"))
    return InlineKeyboardMarkup([buttons[i:i+2] for i in range(0, len(buttons), 2)])

def get_edit_profile_keyboard():
    """Optimized edit profile keyboard"""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🖼️ Change Photo", callback_data="edit_photo")],
        [InlineKeyboardButton("⚧ Change Gender", callback_data="edit_gender")],
        [InlineKeyboardButton("🔢 Change Age", callback_data="edit_age")],
        [InlineKeyboardButton("🏙️ Change City", callback_data="edit_city")],
        [InlineKeyboardButton("🎯 Change Looking For", callback_data="edit_looking")],
        [InlineKeyboardButton("📝 Change Bio", callback_data="edit_bio")],
        [InlineKeyboardButton("🔙 Back to Profile", callback_data="back_to_profile")]
    ])

def get_search_description_keyboard():
    """Optimized search description keyboard"""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⏩ Skip Description", callback_data="search_skip_desc")]
    ])

# ==================== BOT APPLICATION ====================
class DatingBot:
    def __init__(self):
        self.app = None
        self.is_running = False
        
    async def save_media_base64(self, file_id, media_type, user_id):
        """Optimized media saving with error handling - NOW INSTANCE METHOD"""
        try:
            file_path = await self.app.download_media(file_id, file_name=f"temp_{file_id}")
            with open(file_path, "rb") as f:
                media_data = base64.b64encode(f.read()).decode('utf-8')
            
            filename = f"user_media/{user_id}_{file_id}_{media_type}.txt"
            with open(filename, "w") as f:
                f.write(media_data)
            
            os.remove(file_path)
            return filename
        except Exception as e:
            logger.error(f"Error saving media: {e}")
            return None
        
    async def initialize(self):
        """Initialize the bot application"""
        self.app = Client(
            "dating_bot", 
            api_id=API_ID, 
            api_hash=API_HASH, 
            bot_token=BOT_TOKEN,
            workers=100,
            sleep_threshold=60,
        )
        await self.setup_handlers()
        
    async def setup_handlers(self):
        """Setup all message and callback handlers"""
        
        @self.app.on_message(filters.command("start") & filters.private)
        async def start_cmd(client, message):
            uid = message.from_user.id
            
            # Check if user is banned
            user_doc = await get_user(uid)
            if user_doc and user_doc.get("banned"):
                ban_reason = user_doc.get("ban_reason", "No reason provided")
                await message.reply_text(f"🚫 **You are banned from using this bot.**\n\nReason: {ban_reason}")
                return
            
            # Save user basic info
            user_info = {
                "user_id": uid,
                "first_name": message.from_user.first_name or "",
                "last_name": message.from_user.last_name or "",
                "username": message.from_user.username or "",
                "joined_date": get_utc_now(),
                "last_seen": get_utc_now()
            }
            
            await save_user_partial(uid, user_info)
            await update_user_stats(uid, "start_count")

            if len(message.command) > 1 and message.command[1].startswith("profile_"):
                code = message.command[1].split("_", 1)[1]
                target = await get_user_by_code(code)
                if target:
                    await self.show_profile_view(uid, target)
                    return
                else:
                    await message.reply_text("❌ Profile not found.")
                    return

            welcome_text = (
                "🌟 **Welcome to Anonymous Dating Bot!** 🌟\n\n"
                "• join the Safe and respectful community\n\n"
                "💫 **Find meaningful connections and your crush without revealing your identity!**"
            )
            
            await message.reply_text(welcome_text, reply_markup=get_main_keyboard())
            await save_admin_log("user_started", uid, {"first_name": message.from_user.first_name})

        @self.app.on_message(filters.private & filters.text & ~filters.command(
            ["start", "profile", "search", "post", "stopanon", "broadcast", "stats", "ban", "unban"]
        ))
        async def handle_main_keyboard(client, message):
            uid = message.from_user.id
            
            # Check if user is banned
            user_doc = await get_user(uid)
            if user_doc and user_doc.get("banned"):
                return  # Silently ignore banned users
                
            text = message.text.strip()
            
            if text == "👤 My Profile":
                await self.profile_button(client, message)
            elif text == "🔍 Find People":
                await self.search_button(client, message)
            elif text == "📝 Create Post":
                await self.post_button(client, message)
            elif text == "ℹ️ Help":
                await self.help_button(client, message)
            else:
                await self.private_router(client, message)

        @self.app.on_message(filters.command("stopanon") & filters.private)
        async def stopanon_cmd(client, message):
            uid = message.from_user.id
            t = await temp_get(uid) or {}
            
            if t.get("in_anon"):
                await temp_del(uid)
                await message.reply_text(
                    "✅ **Anonymous chat ended.**\n\n"
                    "You can start a new chat anytime by finding someone through 'Find People'.",
                    reply_markup=get_main_keyboard()
                )
                await save_admin_log("anon_chat_ended", uid, {})
            else:
                await message.reply_text("❌ You're not in an anonymous chat session.")

        @self.app.on_message(filters.private & ~filters.command(
            ["start", "profile", "search", "post", "stopanon", "broadcast", "stats", "ban", "unban"]
        ))
        async def private_router(client, message):
            uid = message.from_user.id
            
            # Check if user is banned
            user_doc = await get_user(uid)
            if user_doc and user_doc.get("banned"):
                return  # Silently ignore banned users
                
            t = await temp_get(uid) or {}

            await update_user_stats(uid, "messages_sent")

            if t.get("creating_profile"):
                await self.handle_profile_creation(client, message, uid, t)
                return

            if t.get("editing_profile"):
                await self.handle_profile_editing(client, message, uid, t)
                return

            if t.get("waiting_post"):
                await self.handle_post_creation(client, message, uid)
                return

            if t.get("search_step") == "description":
                await self.handle_search_description(client, message, uid, t)
                return

            if t.get("in_anon") and t.get("anon_target"):
                await self.handle_anonymous_message(client, message, uid, t)
                return

            await message.reply_text(
                "💫 **Anonymous Dating Bot**\n\n"
                "Use the buttons below to explore features! 🌟",
                reply_markup=get_main_keyboard()
            )

        # Add all other handlers here...
        await self.setup_callback_handlers()
        await self.setup_admin_handlers()
        
    async def setup_callback_handlers(self):
        """Setup callback query handlers"""
        
        @self.app.on_callback_query(filters.regex("^prof_gen_"))
        async def prof_gen_cb(client, cb):
            uid = cb.from_user.id
            try:
                gen = cb.data.split("_", 2)[2]
                if gen not in ["Male", "Female", "Other"]:
                    await cb.answer("Invalid gender selection.", show_alert=True)
                    return
                    
                t = await temp_get(uid) or {}
                if t.get("editing_profile") and t.get("edit_field") == "gender":
                    user_doc = await get_user(uid)
                    if user_doc and user_doc.get("profile"):
                        user_doc["profile"]["gender"] = gen
                        await save_user_partial(uid, {"profile": user_doc["profile"]})
                    await temp_del(uid)
                    await cb.message.edit_text(f"✅ Gender updated to {gen}!")
                    await cb.answer("Gender updated")
                    return
                if not t.get("creating_profile"):
                    await cb.answer("No profile creation in progress.", show_alert=True)
                    return
                    
                # Update temp data with gender and next step
                t.update({"gender": gen, "step": "age"})
                await temp_set(uid, t)
                
                await cb.message.edit_text("Step 3: Send your age (as a number, e.g. 25):")
                await cb.answer()
                
            except Exception as e:
                logger.error(f"Error in prof_gen_cb: {e}")
                await cb.answer("An error occurred. Please try again.", show_alert=True)

        @self.app.on_callback_query(filters.regex("^cb_"))
        async def profile_buttons_cb(client, cb):
            uid = cb.from_user.id
            action = cb.data
            
            try:
                if action == "cb_edit_profile":
                    user_doc = await get_user(uid)
                    if not user_doc or not user_doc.get("profile"):
                        await cb.answer("Please create a profile first!", show_alert=True)
                        return
                    await cb.message.edit_reply_markup(reply_markup=get_edit_profile_keyboard())
                    await cb.answer("Choose what to edit:")
                    
                elif action == "cb_create_post":
                    user_doc = await get_user(uid)
                    if not user_doc or not user_doc.get("profile"):
                        await cb.answer("Please create a profile first!", show_alert=True)
                        return
                    await temp_set(uid, {"waiting_post": True})
                    await cb.message.reply_text(
                        "📝 **Create Anonymous Post**\n\nSend your post text:",
                        reply_markup=ForceReply()
                    )
                    await cb.answer()
                    
                elif action == "cb_share_profile":
                    user_doc = await get_user(uid)
                    if not user_doc or not user_doc.get("unique_code"):
                        await cb.answer("Profile not found or no unique code.", show_alert=True)
                        return
                        
                    code = user_doc["unique_code"]
                    share_text = (
                        f"🔗 Profile Link:\n"
                        f"`t.me/{BOT_USERNAME}?start=profile_{code}`\n\n"
                        f"💫 Connect with me anonymously! 😊"
                    )
                    await cb.message.reply_text(share_text)
                    await cb.answer()
                    
                elif action == "cb_delete_profile":
                    user_doc = await get_user(uid)
                    if not user_doc or not user_doc.get("profile"):
                        await cb.answer("No profile to delete.", show_alert=True)
                        return
                        
                    kb = InlineKeyboardMarkup([
                        [InlineKeyboardButton("✅ Yes, Delete", callback_data="confirm_delete")],
                        [InlineKeyboardButton("❌ Cancel", callback_data="cancel_delete")]
                    ])
                    await cb.message.edit_text(
                        "⚠️ **Delete Profile Confirmation**\n\n"
                        "This will permanently delete your profile and all data. "
                        "This action cannot be undone!\n\n"
                        "Are you sure you want to delete your profile?",
                        reply_markup=kb
                    )
                    await cb.answer()
                    
            except Exception as e:
                logger.error(f"Error in profile_buttons_cb: {e}")
                await cb.answer("An error occurred. Please try again.", show_alert=True)

        # Add other callback handlers...
        await self.setup_search_callbacks()
        await self.setup_edit_callbacks()
        await self.setup_misc_callbacks()
        
    async def setup_search_callbacks(self):
        """Setup search-related callbacks"""
        
        @self.app.on_callback_query(filters.regex("^search_gen_"))
        async def search_gen_cb(client, cb):
            uid = cb.from_user.id
            gen = cb.data.split("_", 2)[2]
            if gen == "Any":
                gen = None
            await temp_set(uid, {"search_gender": gen, "search_step": "age"})
            gender_text = "Any gender" if gen is None else gen
            await cb.message.edit_text(
                f"Selected: **{gender_text}**\n\n"
                "Now choose age range:",
                reply_markup=get_age_range_keyboard()
            )
            await cb.answer()

        @self.app.on_callback_query(filters.regex("^search_age_"))
        async def search_age_cb(client, cb):
            uid = cb.from_user.id
            label = cb.data.split("_", 2)[2]
            for lab, a, b in AGE_RANGES:
                if lab == label:
                    min_age = a
                    max_age = b
                    break
            else:
                min_age = max_age = None
            await temp_set(uid, {"min_age": min_age, "max_age": max_age, "search_step": "description"})
            
            search_text = (
                "🎯 **Final Step: Describe Your Ideal Match**\n\n"
                "Send keywords or description to find better matches.\n"
                "Examples:\n"
                "• `friendly, music, travel`\n"
                "• `serious relationship, family oriented`\n"
                "• `casual dating, adventure`\n\n"
                "We'll search in bios and preferences!"
            )
            
            await cb.message.edit_text(search_text, reply_markup=get_search_description_keyboard())
            await cb.answer()

        @self.app.on_callback_query(filters.regex("^search_skip_desc$"))
        async def search_skip_desc_cb(client, cb):
            uid = cb.from_user.id
            t = await temp_get(uid) or {}
            
            gender = t.get("search_gender")
            min_age = t.get("min_age")
            max_age = t.get("max_age")

            query = {"banned": {"$ne": True}}
            if gender:
                query["profile.gender"] = gender
            if min_age is not None and max_age is not None:
                query["profile.age"] = {"$gte": min_age, "$lte": max_age}

            candidates = await find_users_list(query, limit=200)
            filtered = [u for u in candidates if u.get("profile") and u["user_id"] != uid]
            
            if not filtered:
                await cb.message.edit_text("❌ No matches found with your current filters.")
                await temp_del(uid)
                await cb.answer()
                return

            ids = [u["user_id"] for u in filtered]
            await temp_set(uid, {"search_results": ids, "search_index": 0, "search_step": None})
            await update_user_stats(uid, "searches_performed")
            await cb.answer("Showing all matches without description filter...")
            await self.send_search_result(uid)

        @self.app.on_callback_query(filters.regex("^sr_"))
        async def search_result_nav(client, cb):
            uid = cb.from_user.id
            t = await temp_get(uid) or {}
            if not t.get("search_results"):
                await cb.answer("Search session expired.", show_alert=True)
                return
                
            cmd = cb.data.split("_", 1)[1]
            idx = t.get("search_index", 0)
            results = t.get("search_results", [])
            
            if cmd == "prev":
                idx = max(0, idx-1)
            elif cmd == "next":
                idx = min(len(results)-1, idx+1)
            elif cmd == "close":
                await temp_del(uid)
                try:
                    await cb.message.delete()
                except:
                    pass
                await cb.answer("Search closed")
                return
                
            # save and show
            await temp_set(uid, {"search_results": results, "search_index": idx})
            await cb.answer()
            await self.send_search_result(uid)

    async def setup_edit_callbacks(self):
        """Setup edit profile callbacks"""
        
        @self.app.on_callback_query(filters.regex("^edit_"))
        async def edit_profile_cb(client, cb):
            uid = cb.from_user.id
            field = cb.data.replace("edit_", "")
            
            field_prompts = {
                "photo": "Send your new profile photo:",
                "gender": "Select your new gender:",
                "age": "Send your new age (number):",
                "city": "Send your new city:",
                "looking": "What are you looking for?",
                "bio": "Send your new bio:"
            }
            
            if field == "gender":
                await temp_set(uid, {"editing_profile": True, "edit_field": "gender"})
                kb = InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("👨 Male", callback_data="prof_gen_Male"),
                        InlineKeyboardButton("👩 Female", callback_data="prof_gen_Female"),
                        InlineKeyboardButton("⚧ Other", callback_data="prof_gen_Other"),
                    ]
                ])
                await cb.message.edit_text("Select your new gender:", reply_markup=kb)
            else:
                mapped_field = "looking_for" if field == "looking" else field
                await temp_set(uid, {"editing_profile": True, "edit_field": mapped_field})
                prompt = field_prompts.get(field, f"Send your new {field}:")
                await cb.message.reply_text(prompt, reply_markup=ForceReply())
            
            await cb.answer()

        @self.app.on_callback_query(filters.regex("^back_to_profile$"))
        async def back_to_profile_cb(client, cb):
            uid = cb.from_user.id
            user_doc = await get_user(uid)
            if user_doc and user_doc.get("profile"):
                await self.show_profile(uid, user_doc)
            await cb.answer()

        @self.app.on_callback_query(filters.regex("^confirm_delete$"))
        async def confirm_delete_cb(client, cb):
            uid = cb.from_user.id
            await run_blocking(
                users.update_one,
                {"user_id": uid},
                {"$unset": {"profile": "", "unique_code": ""}},
            )
            await save_admin_log("profile_deleted", uid, {})
            await cb.message.edit_text("✅ **Profile deleted successfully!**")
            await cb.message.reply_text(
                "You can create a new profile anytime using the buttons below.",
                reply_markup=get_main_keyboard()
            )
            await cb.answer()

        @self.app.on_callback_query(filters.regex("^cancel_delete$"))
        async def cancel_delete_cb(client, cb):
            uid = cb.from_user.id
            user_doc = await get_user(uid)
            if user_doc and user_doc.get("profile"):
                await self.show_profile(uid, user_doc)
            await cb.answer()

    async def setup_misc_callbacks(self):
        """Setup miscellaneous callbacks"""
        
        @self.app.on_callback_query(filters.regex("^anon_start_"))
        async def anon_start_cb(client, cb):
            uid = cb.from_user.id
            sender_user = await get_user(uid)
            if sender_user and sender_user.get("banned"):
                await cb.answer("You are banned from using this bot.", show_alert=True)
                return

            target_id_str = cb.data.split("_", 2)[2]
            try:
                target_id = int(target_id_str)
            except ValueError:
                await cb.answer("Invalid target.", show_alert=True)
                return

            if target_id == uid:
                await cb.answer("You cannot start an anonymous chat with yourself.", show_alert=True)
                return

            target_user = await get_user(target_id)
            if not target_user or target_user.get("banned"):
                await cb.answer("User is not available.", show_alert=True)
                return

            target_code = target_user.get("unique_code", "????")
            sender_code = sender_user.get("unique_code", "????") if sender_user else "????"

            try:
                new_text = (cb.message.caption or cb.message.text or "") + f"\n\n🔒 **Anonymous chat started!**\n• With user: `{target_code}`\n• Your code: `{sender_code}`\n\n💬 Send messages here to chat anonymously.\nUse /stopanon to end chat."
                try:
                    await cb.message.edit_caption(caption=new_text, reply_markup=None)
                except Exception:
                    await cb.message.edit_text(new_text, reply_markup=None)
            except Exception:
                pass

            await temp_set(uid, {"in_anon": True, "anon_target": target_id})
            await save_admin_log("anon_chat_started", uid, {"target": target_id, "target_code": target_code})
            await cb.answer(f"Anonymous chat started with user {target_code}! Send messages here.")

        @self.app.on_callback_query(filters.regex("^view_posts_"))
        async def view_posts_cb(client, cb):
            uid = cb.from_user.id
            target_id_str = cb.data.split("_", 2)[2]
            
            try:
                target_id = int(target_id_str)
            except:
                await cb.answer("Invalid user.", show_alert=True)
                return
                
            # Get user posts from database
            user_posts = await run_blocking(lambda: list(posts.find({"user_id": target_id}).sort("date", -1).limit(10)))
            
            if not user_posts:
                await cb.answer("This user hasn't created any posts yet.", show_alert=True)
                return
                
            target_user = await get_user(target_id)
            target_code = target_user.get("unique_code", "????") if target_user else "????"
            
            posts_text = f"📝 **Posts by {target_code}**\n\n"
            
            for i, post in enumerate(user_posts, 1):
                try:
                    # Try to get the post content from channel
                    channel_post = await client.get_messages(CHANNEL_ID, post["msg_id"])
                    post_content = channel_post.caption or channel_post.text or "No content"
                    # Extract just the message part (remove the code and gender)
                    if "•" in post_content:
                        post_content = post_content.split("•", 1)[1].split("\n\n", 1)[-1]
                    
                    posts_text += f"**{i}. ** {post_content[:100]}...\n\n"
                except Exception:
                    posts_text += f"**{i}. ** [Post not available]\n\n"
            
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("💬 Start Chat", callback_data=f"anon_start_{target_id}")],
                [InlineKeyboardButton("🔙 Back", callback_data="close_view")]
            ])
            
            if cb.message.photo or cb.message.caption:
                await cb.message.edit_caption(posts_text, reply_markup=kb)
            else:
                await cb.message.edit_text(posts_text, reply_markup=kb)
            await cb.answer()

        @self.app.on_callback_query(filters.regex("^close_view$"))
        async def close_view_cb(client, cb):
            try:
                await cb.message.delete()
            except Exception:
                pass
            await cb.answer()

    async def setup_admin_handlers(self):
        """Setup admin command handlers"""
        
        @self.app.on_message(filters.command("ban") & filters.user(ADMIN_ID))
        async def ban_cmd(client, message):
            try:
                if len(message.command) < 2:
                    await message.reply_text("Usage: /ban <user_id> [reason]")
                    return
                
                user_id_str = message.command[1]
                if not user_id_str.isdigit():
                    await message.reply_text("❌ Invalid user ID. Must be a number.")
                    return
                    
                user_id = int(user_id_str)
                reason = " ".join(message.command[2:]) if len(message.command) > 2 else "No reason provided"
                reason = sanitize_input(reason, max_length=200)
                
                # Check if user exists
                user_doc = await get_user(user_id)
                if not user_doc:
                    await message.reply_text("❌ User not found.")
                    return
                
                # Ban user by setting banned flag
                await save_user_partial(user_id, {"banned": True, "ban_reason": reason, "banned_at": get_utc_now()})
                await save_admin_log("user_banned", message.from_user.id, {"target_user": user_id, "reason": reason})
                
                await message.reply_text(f"✅ User {user_id} has been banned.\nReason: {reason}")
                
            except Exception as e:
                logger.error(f"Error in ban command: {e}")
                await message.reply_text("❌ An error occurred while banning the user.")

        @self.app.on_message(filters.command("unban") & filters.user(ADMIN_ID))
        async def unban_cmd(client, message):
            try:
                if len(message.command) < 2:
                    await message.reply_text("Usage: /unban <user_id>")
                    return
                
                user_id_str = message.command[1]
                if not user_id_str.isdigit():
                    await message.reply_text("❌ Invalid user ID. Must be a number.")
                    return
                    
                user_id = int(user_id_str)
                
                # Check if user exists
                user_doc = await get_user(user_id)
                if not user_doc:
                    await message.reply_text("❌ User not found.")
                    return
                
                if not user_doc.get("banned"):
                    await message.reply_text("❌ User is not banned.")
                    return
                
                # Unban user
                await save_user_partial(user_id, {"banned": False, "ban_reason": None, "unbanned_at": get_utc_now()})
                await save_admin_log("user_unbanned", message.from_user.id, {"target_user": user_id})
                
                await message.reply_text(f"✅ User {user_id} has been unbanned.")
                
            except Exception as e:
                logger.error(f"Error in unban command: {e}")
                await message.reply_text("❌ An error occurred while unbanning the user.")
        
        @self.app.on_message(filters.command("broadcast") & filters.user(ADMIN_ID))
        async def broadcast_cmd(client, message):
            try:
                if len(message.command) < 2:
                    await message.reply_text("Usage: /broadcast <message>")
                    return
                    
                broadcast_text = message.text.split(" ", 1)[1]
                broadcast_text = sanitize_input(broadcast_text, max_length=2000)
                
                if not broadcast_text:
                    await message.reply_text("❌ Broadcast message cannot be empty.")
                    return
                
                all_ids = await run_blocking(
                    lambda: [u["user_id"] for u in users.find({"banned": {"$ne": True}}, {"user_id": 1})]
                )
                
                if not all_ids:
                    await message.reply_text("❌ No users found to broadcast to.")
                    return
                
                success = 0
                failed = 0
                sem = asyncio.Semaphore(10)
                status_msg = await message.reply_text(f"📡 Broadcasting to {len(all_ids)} users...")
                
                async def send_to_user(target_uid):
                    nonlocal success, failed
                    async with sem:
                        for attempt in range(2):
                            try:
                                await self.app.send_message(target_uid, f"📢 **Admin Broadcast**\n\n{broadcast_text}")
                                success += 1
                                return
                            except FloodWait as fw:
                                if attempt == 0:
                                    await asyncio.sleep(fw.value)
                                    continue
                                failed += 1
                            except Exception as e:
                                failed += 1
                                logger.warning(f"Failed to send broadcast to {target_uid}: {e}")
                                return
                
                batch_size = BULK_OPERATION_SIZE
                for i in range(0, len(all_ids), batch_size):
                    batch = all_ids[i:i + batch_size]
                    await asyncio.gather(*(send_to_user(u_id) for u_id in batch), return_exceptions=True)
                    await asyncio.sleep(1)
                    if i % (batch_size * 5) == 0:
                        try:
                            await status_msg.edit_text(f"📡 Broadcasting... {i + len(batch)}/{len(all_ids)} processed")
                        except Exception:
                            pass
                
                await status_msg.edit_text(f"📊 **Broadcast Complete**\n✅ Success: {success}\n❌ Failed: {failed}")
                await save_admin_log("broadcast_sent", message.from_user.id, {"success": success, "failed": failed, "total": len(all_ids)})
                
            except Exception as e:
                logger.error(f"Error in broadcast command: {e}")
                await message.reply_text("❌ An error occurred during broadcast.")

        @self.app.on_message(filters.command("stats") & filters.user(ADMIN_ID))
        async def stats_cmd(client, message):
            try:
                total_users = await run_blocking(users.count_documents, {})
                total_profiles = await run_blocking(users.count_documents, {"profile": {"$exists": True}})
                total_posts = await run_blocking(posts.count_documents, {})
                banned_users = await run_blocking(users.count_documents, {"banned": True})
                
                # Get recent activity (last 24 hours)
                yesterday = datetime.now(timezone.utc) - timedelta(days=1)
                recent_users = await run_blocking(users.count_documents, {"last_seen": {"$gte": yesterday}})
                
                stats_text = (
                    "📊 **Bot Statistics**\n\n"
                    f"👥 Total Users: {total_users}\n"
                    f"👤 Profiles Created: {total_profiles}\n"
                    f"📝 Total Posts: {total_posts}\n"
                    f"🚫 Banned Users: {banned_users}\n"
                    f"🟢 Active (24h): {recent_users}\n"
                    f"🕒 Server Time: {get_utc_now().strftime('%Y-%m-%d %H:%M:%S UTC')}"
                )
                
                await message.reply_text(stats_text)
                
            except Exception as e:
                logger.error(f"Error in stats command: {e}")
                await message.reply_text("❌ An error occurred while fetching statistics.")

    # ==================== BOT METHODS ====================
    async def profile_button(self, client, message):
        uid = message.from_user.id
        user_doc = await get_user(uid)
        
        if user_doc and user_doc.get("profile"):
            await self.show_profile(uid, user_doc)
        else:
            await self.start_profile_creation(uid)

    async def search_button(self, client, message):
        uid = message.from_user.id
        user_doc = await get_user(uid)
        if not user_doc or not user_doc.get("profile"):
            await message.reply_text("❌ Please create your profile first using the '👤 My Profile' button!")
            return
            
        await message.reply_text("🔍 **Let's find your perfect match!**\n\nChoose gender preference:", 
                               reply_markup=get_search_gender_keyboard())

    async def post_button(self, client, message):
        uid = message.from_user.id
        user_doc = await get_user(uid)
        
        if not user_doc or not user_doc.get("profile"):
            await message.reply_text("❌ Please create your profile first using the '👤 My Profile' button!")
            return
            
        await temp_set(uid, {"waiting_post": True})
        await message.reply_text(
            "📝 **Create Anonymous Post**\n\n"
            "Send your post text (this will be posted anonymously in our channel):",
            reply_markup=ForceReply()
        )

    async def help_button(self, client, message):
        help_text = (
            "🆘 **How to Use This Bot**\n\n"
            "👤 **My Profile** - Create/view your anonymous profile\n"
            "🔍 **Find People** - Discover peoples with the same interest\n"
            "📝 **Create Post** - post  about your crush and let she he/she reach you \n\n"
            "💬 **Anonymous Chat Features:**\n"
            "• Browse profiles using 'Find People'\n"
            "• Click 'Start Chat' on any profile\n"
            "• Send messages anonymously\n"
            "• Use /stopanon to end session\n\n"
            "⚙️ **Commands:**\n"
            "/stopanon - End anonymous chat\n"
        )
        await message.reply_text(help_text)

    async def start_profile_creation(self, uid):
        await temp_set(uid, {"creating_profile": True, "step": "photo"})
        await self.app.send_message(
            uid,
            "🎭 **Let's Create Your Anonymous Profile!**\n\n"
            "Step 1: Send a profile photo (or type 'skip' to continue without photo):",
            reply_markup=ForceReply()
        )

    async def show_profile(self, uid, user_doc):
        p = user_doc.get("profile", {})
        photo = p.get("photo")
        code = await self.ensure_unique_code_for_user(user_doc)
        
        text = (
            f"👤 **           Profile**\n\n"
            f"🆔 **Code:** `{code}`\n"
            f"⚧ **Gender:** {p.get('gender','—')}\n"
            f"🔢 **Age:** {p.get('age','—')}\n"
            f"🏙️ **City:** {p.get('city','—')}\n"
            f"🎯 **Looking for:** {p.get('looking_for','—')}\n\n"
            f"📝 **Bio:**\n{p.get('bio','No bio yet')}\n\n"
            f"🔗 **Share your profile:**\n"
            f"`t.me/{BOT_USERNAME}?start=profile_{code}`"
        )
        
        if photo:
            await self.app.send_photo(uid, photo, caption=text, reply_markup=get_profile_keyboard())
        else:
            await self.app.send_message(uid, text, reply_markup=get_profile_keyboard())

    async def show_profile_view(self, uid, user_doc):
        p = user_doc.get("profile", {})
        photo = p.get("photo")
        code = user_doc.get("unique_code", "????")
        
        text = (
            f"👤 **             Profile**\n\n"
            f"🆔 **Code:** `{code}`\n"
            f"⚧ **Gender:** {p.get('gender','—')}\n"
            f"🔢 **Age:** {p.get('age','—')}\n"
            f"🏙️ **City:** {p.get('city','—')}\n"
            f"🎯 **Looking for:** {p.get('looking_for','—')}\n\n"
            f"📝 **Bio:**\n{p.get('bio','No bio')}"
        )
        
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("💬 Start Anonymous Chat", callback_data=f"anon_start_{user_doc['user_id']}")],
            [InlineKeyboardButton("📝 View Posts", callback_data=f"view_posts_{user_doc['user_id']}")],
            [InlineKeyboardButton("🔙 Back", callback_data="close_view")]
        ])
        
        if photo:
            await self.app.send_photo(uid, photo, caption=text, reply_markup=kb)
        else:
            await self.app.send_message(uid, text, reply_markup=kb)

    async def ensure_unique_code_for_user(self, u_doc):
        if "unique_code" not in u_doc or not u_doc["unique_code"]:
            code = generate_unique_id()
            while await get_user_by_code(code):
                code = generate_unique_id()
            u_doc["unique_code"] = code
            await save_user_partial(u_doc["user_id"], {"unique_code": code})
        return u_doc["unique_code"]

    async def private_router(self, client, message):
        """Handle messages that don't match any specific command"""
        uid = message.from_user.id
        user_doc = await get_user(uid)
        if user_doc and user_doc.get("banned"):
            return
        t = await temp_get(uid) or {}

        await update_user_stats(uid, "messages_sent")

        if t.get("creating_profile"):
            await self.handle_profile_creation(client, message, uid, t)
            return

        if t.get("editing_profile"):
            await self.handle_profile_editing(client, message, uid, t)
            return

        if t.get("waiting_post"):
            await self.handle_post_creation(client, message, uid)
            return

        if t.get("search_step") == "description":
            await self.handle_search_description(client, message, uid, t)
            return

        if t.get("in_anon") and t.get("anon_target"):
            await self.handle_anonymous_message(client, message, uid, t)
            return

        await message.reply_text(
            "💫 **Anonymous Dating Bot**\n\n"
            "Use the buttons below to explore features! 🌟",
            reply_markup=get_main_keyboard()
        )

    async def handle_profile_creation(self, client, message, uid, t):
        # Rate limiting check
        if not check_rate_limit(uid):
            await message.reply_text("⏳ Please wait a moment before sending another message.")
            return
            
        step = t.get("step")
        
        if step == "photo":
            if message.photo:
                photo_id = message.photo.file_id
                # Use self.save_media_base64 instead of global function
                await self.save_media_base64(photo_id, "profile_photo", uid)
            else:
                text = sanitize_input(message.text or "").lower()
                if text in ("skip", "s", "⏩ skip"):
                    photo_id = None
                else:
                    await message.reply_text("Please send a photo or type 'skip' to continue without photo.")
                    return
            await temp_set(uid, {"photo": photo_id, "step": "gender"})
            kb = InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("👨 Male", callback_data="prof_gen_Male"),
                    InlineKeyboardButton("👩 Female", callback_data="prof_gen_Female"),
                    InlineKeyboardButton("⚧ Other", callback_data="prof_gen_Other"),
                ]
            ])
            await message.reply_text("Step 2: Select your gender:", reply_markup=kb)
            return

        elif step == "age":
            text = sanitize_input(message.text or "")
            if not text.isdigit():
                await message.reply_text("Please send your age as a number (e.g. 25):")
                return
            age = int(text)
            if age < 18 or age > 100:
                await message.reply_text("Please enter a valid age between 18 and 100:")
                return
            await temp_set(uid, {"age": age, "step": "city"})
            await message.reply_text("Step 3: Which city are you from? (type 'skip' to leave empty)", 
                                   reply_markup=ForceReply())
            return

        elif step == "city":
            city = sanitize_input(message.text or "", max_length=50)
            if city.lower() in ("skip", "s", "⏩ skip"):
                city = ""
            elif len(city) > 50:
                await message.reply_text("City name is too long. Please enter a shorter name or type 'skip':")
                return
            await temp_set(uid, {"city": city, "step": "looking_for"})
            await message.reply_text("Step 4: What are you looking for? (e.g. friendship, dating, relationship, family, mate) or 'skip'", 
                                   reply_markup=ForceReply())
            return

        elif step == "looking_for":
            looking_for = sanitize_input(message.text or "", max_length=100)
            if looking_for.lower() in ("skip", "s", "⏩ skip"):
                looking_for = ""
            elif is_spam_content(looking_for):
                await message.reply_text("Please enter appropriate content or type 'skip':")
                return
            await temp_set(uid, {"looking_for": looking_for, "step": "bio"})
            await message.reply_text("Step 5: Write a short bio about yourself (or 'skip'):", 
                                   reply_markup=ForceReply())
            return

        elif step == "bio":
            bio = sanitize_input(message.text or "", max_length=500)
            if bio.lower() in ("skip", "s", "⏩ skip"):
                bio = ""
            elif is_spam_content(bio):
                await message.reply_text("Please enter appropriate content or type 'skip':")
                return
                
            # Validate we have all required data
            if not t.get("gender"):
                await message.reply_text("❌ Profile creation error. Please start over with /start")
                await temp_del(uid)
                return
                
            existing_user = await get_user(uid) or {"user_id": uid}
            profile = {
                "photo": t.get("photo"),
                "gender": t.get("gender"),
                "age": t.get("age"),
                "city": t.get("city", ""),
                "looking_for": t.get("looking_for", ""),
                "bio": bio,
                "created_at": get_utc_now()
            }
            existing_user["profile"] = profile
            if "unique_code" not in existing_user:
                code = generate_unique_id()
                while await get_user_by_code(code):
                    code = generate_unique_id()
                existing_user["unique_code"] = code
            
            await save_user_partial(uid, existing_user)
            await temp_del(uid)
            await update_user_stats(uid, "profile_created")
            await save_admin_log("profile_created", uid, {"code": existing_user["unique_code"]})
            
            await message.reply_text("🎉 **Profile Created Successfully!**")
            await self.show_profile(uid, existing_user)
            return

    async def handle_profile_editing(self, client, message, uid, t):
        edit_field = t.get("edit_field")
        
        if edit_field == "photo":
            if message.photo:
                photo_id = message.photo.file_id
                # Use self.save_media_base64 instead of global function
                await self.save_media_base64(photo_id, "profile_photo_edit", uid)
                user_doc = await get_user(uid)
                if user_doc and user_doc.get("profile"):
                    user_doc["profile"]["photo"] = photo_id
                    await save_user_partial(uid, user_doc)
                    await message.reply_text("✅ Profile photo updated!", reply_markup=get_main_keyboard())
                await temp_del(uid)
            else:
                await message.reply_text("Please send a photo.")
            return

        elif edit_field == "age":
            if message.text and message.text.strip().isdigit():
                age = int(message.text.strip())
                if 18 <= age <= 100:
                    user_doc = await get_user(uid)
                    if user_doc and user_doc.get("profile"):
                        user_doc["profile"]["age"] = age
                        await save_user_partial(uid, user_doc)
                        await message.reply_text("✅ Age updated!", reply_markup=get_main_keyboard())
                    await temp_del(uid)
                else:
                    await message.reply_text("Please enter a valid age (18-100):")
            else:
                await message.reply_text("Please send your age as a number:")
            return

        elif edit_field in ["city", "looking", "looking_for", "bio"]:
            target_field = "looking_for" if edit_field == "looking" else edit_field
            new_value = sanitize_input(message.text or "", max_length=500 if target_field == "bio" else 120)
            if not new_value or is_spam_content(new_value):
                await message.reply_text("Please enter valid text:")
                return
            user_doc = await get_user(uid)
            if user_doc and user_doc.get("profile"):
                user_doc["profile"][target_field] = new_value
                await save_user_partial(uid, {"profile": user_doc["profile"]})
                await message.reply_text(f"✅ {target_field.replace('_', ' ').title()} updated!", 
                                      reply_markup=get_main_keyboard())
            await temp_del(uid)
            return

    async def handle_post_creation(self, client, message, uid):
        # Rate limiting check
        if not check_rate_limit(uid):
            await message.reply_text("⏳ Please wait a moment before creating another post.")
            return
            
        text = sanitize_input(message.text or "", max_length=1000)
        if not text:
            await message.reply_text("Please write something about your crush.")
            return
            
        if is_spam_content(text):
            await message.reply_text("❌ Please write appropriate content for your post.")
            await temp_del(uid)
            return
        
        user = await get_user(uid)
        if not user or not user.get("profile"):
            await message.reply_text("❌ Please create a profile first!")
            await temp_del(uid)
            return
        
        p = user["profile"]
        code = user.get("unique_code")
        if not code:
            code = generate_unique_id()
            while await get_user_by_code(code):
                code = generate_unique_id()
            await save_user_partial(uid, {"unique_code": code})
        
        caption = f"🆔 {code} • ⚧ {p.get('gender','?')}\n\n{text}"
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("👀 View Profile & Chat", 
                               url=f"t.me/{BOT_USERNAME}?start=profile_{code}")
        ]])
        
        try:
            # Enhanced error handling for Telegram API
            sent = await client.send_message(CHANNEL_ID, caption, reply_markup=kb)
            
            await save_post_record(uid, sent.id)
            await update_user_stats(uid, "posts_created")
            await save_admin_log("post_created", uid, {"post_id": sent.id})
            
            ch_str = str(CHANNEL_ID)
            if ch_str.startswith("-100") and len(ch_str) > 4:
                link = f"https://t.me/c/{ch_str[4:]}/{sent.id}"
            else:
                link = f"Post ID: {sent.id}"
            
            await message.reply_text(f"✅ **Post Published Successfully!**\n\n🔗 {link}")
            
        except FloodWait as e:
            await message.reply_text(f"⏳ Rate limited by Telegram. Please try again in {e.value} seconds.")
            logger.warning(f"FloodWait in post creation: {e.value} seconds")
            
        except RPCError as e:
            await message.reply_text("❌ Failed to publish post due to Telegram API error. Please try again later.")
            logger.error(f"Telegram API error in post creation: {e}")
            
        except Exception as e:
            await message.reply_text("❌ An unexpected error occurred. Please try again.")
            logger.error(f"Unexpected error in post creation: {e}")
            
        finally:
            await temp_del(uid)

    async def handle_search_description(self, client, message, uid, t):
        # Rate limiting check
        if not check_rate_limit(uid):
            await message.reply_text("⏳ Please wait a moment before searching again.")
            return
            
        desc = sanitize_input(message.text or "", max_length=200)
        
        if desc.lower() in ("skip", "s", "⏩ skip description"):
            desc = ""
        elif is_spam_content(desc):
            await message.reply_text("Please enter appropriate search terms or type 'skip':")
            return
        
        gender = t.get("search_gender")
        min_age = t.get("min_age")
        max_age = t.get("max_age")

        # Build MongoDB query with proper validation
        query = {"profile": {"$exists": True}, "user_id": {"$ne": uid}, "banned": {"$ne": True}}
        
        if gender and gender != "Any":
            query["profile.gender"] = gender
        if min_age is not None and max_age is not None:
            query["profile.age"] = {"$gte": min_age, "$lte": max_age}

        try:
            candidates = await find_users_list(query, limit=200)
        except Exception as e:
            logger.error(f"Search query error: {e}")
            await message.reply_text("❌ Search error. Please try again.")
            await temp_del(uid)
            return

        if desc:
            # Improved keyword matching with better regex
            keywords = []
            for k in desc.split(","):
                k = k.strip().lower()
                if k and len(k) >= 2:  # Minimum keyword length
                    # Escape special regex characters
                    k = re.escape(k)
                    keywords.append(k)
            
            def matches(profile):
                if not keywords:
                    return True
                    
                text_blob = " ".join([
                    profile.get("bio", "") or "", 
                    profile.get("looking_for", "") or "",
                    profile.get("city", "") or ""
                ]).lower()
                
                # Use regex for better matching
                for kw in keywords:
                    try:
                        if re.search(kw, text_blob):
                            return True
                    except re.error:
                        # Fallback to simple string matching if regex fails
                        if kw.replace('\\', '') in text_blob:
                            return True
                return False

            filtered = [u for u in candidates if u.get("profile") and matches(u["profile"])]
        else:
            filtered = [u for u in candidates if u.get("profile")]
        
        if not filtered:
            await message.reply_text("❌ No matches found. Try different keywords or filters.")
            await temp_del(uid)
            return

        ids = [u["user_id"] for u in filtered]
        await temp_set(uid, {"search_results": ids, "search_index": 0, "search_step": None})
        await update_user_stats(uid, "searches_performed")
        await self.send_search_result(uid)

    async def handle_anonymous_message(self, client, message, uid, t):
        # Rate limiting check
        if not check_rate_limit(uid):
            await message.reply_text("⏳ Please wait a moment before sending another message.")
            return
            
        target_id = t.get("anon_target")
        if not target_id:
            await message.reply_text("❌ Anonymous chat session expired. Use /stopanon to end.")
            await temp_del(uid)
            return
            
        # Check if target user exists and is not banned
        target_user = await get_user(target_id)
        if not target_user:
            await message.reply_text("❌ Target user not found. Chat ended.")
            await temp_del(uid)
            return
            
        if target_user.get("banned"):
            await message.reply_text("❌ Cannot send message to this user. Chat ended.")
            await temp_del(uid)
            return
            
        target_code = target_user.get("unique_code", "????")
        
        sender_user = await get_user(uid)
        sender_code = sender_user.get("unique_code", "????") if sender_user else "????"
        
        # Sanitize message content
        if message.text:
            text_content = sanitize_input(message.text, max_length=1000)
            if is_spam_content(text_content):
                await message.reply_text("❌ Please send appropriate content.")
                return
        
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("💬 Reply Anonymously", callback_data=f"anon_start_{uid}")],
            [InlineKeyboardButton(f"👤 View Profile ({sender_code})", 
                               url=f"https://t.me/{BOT_USERNAME}?start=profile_{sender_code}")]
        ])
        
        try:
            if message.text:
                header = f"💌 **Anonymous message from user** `{sender_code}`\n\n"
                await client.send_message(target_id, f"{header}{text_content}", reply_markup=kb)
                await save_admin_log("anon_message", uid, {
                    "target": target_id,
                    "sender_code": sender_code,
                    "type": "text",
                })
            else:
                header = f"💌 **Anonymous media from user** `{sender_code}`"
                await message.copy(target_id)
                await client.send_message(target_id, header, reply_markup=kb)
                await save_admin_log("anon_message", uid, {
                    "target": target_id,
                    "sender_code": sender_code,
                    "type": "media",
                })
            
            await update_user_stats(uid, "anon_messages_sent")
            await message.reply_text("✅ **Message sent anonymously!**")
            
        except FloodWait as e:
            await message.reply_text(f"⏳ Rate limited. Please try again in {e.value} seconds.")
            
        except RPCError as e:
            await message.reply_text("❌ Couldn't deliver message. User might have blocked the bot.")
            logger.error(f"RPCError in anonymous message: {e}")
            
        except Exception as e:
            await message.reply_text("❌ Failed to send message. Please try again.")
            logger.error(f"Error in anonymous message: {e}")

    async def send_search_result(self, uid):
        t = await temp_get(uid) or {}
        results = t.get("search_results", [])
        if not results:
            await self.app.send_message(uid, "No results found.")
            await temp_del(uid)
            return
            
        idx = t.get("search_index", 0)
        idx = max(0, min(idx, len(results)-1))
        target_uid = results[idx]
        
        target = await get_user(target_uid)
        if not target or not target.get("profile"):
            results.pop(idx)
            await temp_set(uid, {"search_results": results, "search_index": idx})
            if not results:
                await self.app.send_message(uid, "No more matches.")
                await temp_del(uid)
                return
            return await self.send_search_result(uid)

        p = target["profile"]
        code = target.get("unique_code", "????")
        
        text = (
            f"🔍 **Search Result** ({idx+1}/{len(results)})\n\n"
            f"🆔 `{code}`\n"
            f"⚧ **Gender:** {p.get('gender','?')}\n"
            f"🔢 **Age:** {p.get('age','?')}\n"
            f"🏙️ **City:** {p.get('city','?')}\n"
            f"🎯 **Looking for:** {p.get('looking_for','—')}\n\n"
            f"📝 **Bio:**\n{p.get('bio','No bio')}"
        )
        
        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("⬅️ Prev", callback_data="sr_prev"),
                InlineKeyboardButton(f"{idx+1}/{len(results)}", callback_data="sr_cur"),
                InlineKeyboardButton("Next ➡️", callback_data="sr_next"),
            ],
            [InlineKeyboardButton("👤 View Profile", url=f"t.me/{BOT_USERNAME}?start=profile_{code}")],
            [InlineKeyboardButton("💬 Start Chat", callback_data=f"anon_start_{target_uid}")],
            [InlineKeyboardButton("❌ Close Search", callback_data="sr_close")],
        ])
        
        prev_msg_id = t.get("search_msg_id")
        if prev_msg_id:
            try:
                await self.app.delete_messages(uid, prev_msg_id)
            except:
                pass
        
        msg = await self.app.send_message(uid, text, reply_markup=kb)
        await temp_set(uid, {"search_results": results, "search_index": idx, "search_msg_id": msg.id})

    async def run(self):
        """Run the bot with proper event loop handling"""
        try:
            await self.initialize()
            await self.app.start()
            
            bot_info = await self.app.get_me()
            logger.info(f"🤖 Bot started successfully: @{bot_info.username}")
            logger.info("🌟 Ready to handle 50k+ users concurrently!")
            
            self.is_running = True
            
            # Setup signal handlers for graceful shutdown
            def signal_handler(signum, frame):
                logger.info(f"Received signal {signum}, shutting down gracefully...")
                self.is_running = False
            
            signal.signal(signal.SIGINT, signal_handler)
            signal.signal(signal.SIGTERM, signal_handler)
            
            # Keep the bot running
            while self.is_running:
                await asyncio.sleep(1)
                
        except Exception as e:
            logger.error(f"Bot crashed: {e}")
        finally:
            await self.shutdown()

    async def shutdown(self):
        """Shutdown the bot gracefully"""
        logger.info("🛑 Shutting down bot gracefully...")
        
        if self.app:
            await self.app.stop()
        
        executor.shutdown(wait=True)
        mongo.close()
        
        logger.info("✅ Bot shutdown complete")

# ==================== MAIN EXECUTION ====================
async def main():
    """Main entry point"""
    if not API_ID or not API_HASH or not BOT_TOKEN:
        raise SystemExit("Missing API_ID, API_HASH, or BOT_TOKEN in .env")
    await run_blocking(ensure_indexes)
    bot = DatingBot()
    await bot.run()

if __name__ == "__main__":
    # Run the bot with proper event loop handling
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot stopped by user")
    except Exception as e:
        logger.error(f"Bot execution failed: {e}")