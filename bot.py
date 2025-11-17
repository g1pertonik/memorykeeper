import aiosqlite
import asyncio
import logging
from datetime import datetime
from aiogram import Bot, Dispatcher, Router, F
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton, ReplyKeyboardRemove, InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.filters import Command
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types.callback_query import CallbackQuery
from contextlib import asynccontextmanager
import time

# ==================== НАСТРОЙКИ ====================
BOT_TOKEN = "8416258641:AAHe43bkSs6QlT5lyC-XYaKs7eefqpJmxfg"  # ⚠️ ЗАМЕНИ НА СВОЙ ТОКЕН!

# Конфигурация для масштабирования
MAX_CONCURRENT_OPERATIONS = 50
REMINDER_BATCH_SIZE = 100

# Тексты сообщений
WELCOME_MESSAGE = """
🌟 Добро пожаловать в Memory Keeper!

Я твой личный помощник для ведения дневника. Вот что я умею:

📝 /note - Быстрая заметка
📖 /day - Подробная запись за день
😊 /mood - Отметить настроение
📊 /moodstats - Статистика настроения
📚 /history - История записей
⏰ /remind - Настроить напоминания

Начни с команды /day чтобы записать свои мысли!
"""

MOOD_OPTIONS = {
    "1": "😢 Плохо",
    "2": "😐 Нормально", 
    "3": "😊 Хорошо",
    "4": "🤩 Отлично"
}

REMINDER_TIMES = ["09:00", "12:00", "15:00", "18:00", "21:00"]

# ==================== АСИНХРОННАЯ БАЗА ДАННЫХ ====================
class AsyncDatabase:
    def __init__(self, db_name="memory_keeper.db"):
        self.db_name = db_name
        self._connection_pool = None
        self._semaphore = asyncio.Semaphore(MAX_CONCURRENT_OPERATIONS)
    
    @asynccontextmanager
    async def get_connection(self):
        """Асинхронный контекстный менеджер для соединений с ограничением параллелизма"""
        async with self._semaphore:
            if self._connection_pool is None:
                self._connection_pool = await aiosqlite.connect(
                    self.db_name,
                    check_same_thread=False,
                    timeout=30.0
                )
                # Оптимизации для высокой нагрузки
                await self._connection_pool.execute("PRAGMA journal_mode=WAL")
                await self._connection_pool.execute("PRAGMA synchronous=NORMAL")
                await self._connection_pool.execute("PRAGMA cache_size=-64000")
                await self._connection_pool.execute("PRAGMA busy_timeout=5000")
            
            conn = self._connection_pool
            try:
                yield conn
            except Exception:
                await conn.rollback()
                raise
            else:
                await conn.commit()
    
    async def init_db(self):
        """Асинхронная инициализация БД с индексами"""
        async with self.get_connection() as conn:
            # Таблица пользователей
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    registered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            # Таблица заметок
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS notes (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    content TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            ''')
            
            # Таблица дневных записей
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS diary_entries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    events TEXT,
                    emotions TEXT,
                    day_rating INTEGER,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            ''')
            
            # Таблица настроения
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS moods (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    mood_value INTEGER,
                    notes TEXT,
                    created_at DATE DEFAULT CURRENT_DATE,
                    FOREIGN KEY (user_id) REFERENCES users (user_id),
                    UNIQUE(user_id, created_at)
                )
            ''')
            
            # Таблица напоминаний
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS reminders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    reminder_time TEXT NOT NULL,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id),
                    UNIQUE(user_id, reminder_time)
                )
            ''')
            
            # Создаем индексы для производительности
            indexes = [
                'CREATE INDEX IF NOT EXISTS idx_notes_user_id ON notes(user_id)',
                'CREATE INDEX IF NOT EXISTS idx_notes_created_at ON notes(created_at DESC)',
                'CREATE INDEX IF NOT EXISTS idx_diary_user_id ON diary_entries(user_id)',
                'CREATE INDEX IF NOT EXISTS idx_diary_created_at ON diary_entries(created_at DESC)',
                'CREATE INDEX IF NOT EXISTS idx_moods_user_date ON moods(user_id, created_at DESC)',
                'CREATE INDEX IF NOT EXISTS idx_reminders_active ON reminders(is_active, reminder_time)',
                'CREATE INDEX IF NOT EXISTS idx_reminders_user ON reminders(user_id)'
            ]
            
            for index_sql in indexes:
                await conn.execute(index_sql)
            
        logging.info("✅ Асинхронная база данных инициализирована с оптимизациями")
    
    async def add_user(self, user_id, username, first_name):
        """Асинхронное добавление пользователя"""
        async with self.get_connection() as conn:
            await conn.execute('''
                INSERT OR IGNORE INTO users (user_id, username, first_name)
                VALUES (?, ?, ?)
            ''', (user_id, username, first_name))
    
    async def add_note(self, user_id, content):
        """Асинхронное добавление заметки"""
        async with self.get_connection() as conn:
            cursor = await conn.execute('''
                INSERT INTO notes (user_id, content)
                VALUES (?, ?)
            ''', (user_id, content))
            return cursor.lastrowid
    
    async def add_diary_entry(self, user_id, events, emotions, day_rating):
        """Асинхронное добавление дневной записи"""
        async with self.get_connection() as conn:
            cursor = await conn.execute('''
                INSERT INTO diary_entries (user_id, events, emotions, day_rating)
                VALUES (?, ?, ?, ?)
            ''', (user_id, events, emotions, day_rating))
            return cursor.lastrowid
    
    async def add_mood(self, user_id, mood_value, notes=None):
        """Асинхронное добавление настроения"""
        async with self.get_connection() as conn:
            await conn.execute('''
                INSERT OR REPLACE INTO moods (user_id, mood_value, notes, created_at)
                VALUES (?, ?, ?, DATE('now'))
            ''', (user_id, mood_value, notes))
    
    async def get_user_notes(self, user_id, limit=10):
        """Асинхронное получение заметок"""
        async with self.get_connection() as conn:
            async with conn.execute('''
                SELECT content, created_at FROM notes 
                WHERE user_id = ? 
                ORDER BY created_at DESC 
                LIMIT ?
            ''', (user_id, limit)) as cursor:
                return await cursor.fetchall()
    
    async def get_user_diary_entries(self, user_id, limit=10):
        """Асинхронное получение дневных записей"""
        async with self.get_connection() as conn:
            async with conn.execute('''
                SELECT events, emotions, day_rating, created_at 
                FROM diary_entries 
                WHERE user_id = ? 
                ORDER BY created_at DESC 
                LIMIT ?
            ''', (user_id, limit)) as cursor:
                return await cursor.fetchall()
    
    async def get_mood_stats(self, user_id, days=30):
        """Асинхронное получение статистики настроения"""
        async with self.get_connection() as conn:
            async with conn.execute('''
                SELECT mood_value, created_at 
                FROM moods 
                WHERE user_id = ? AND created_at >= DATE('now', ?)
                ORDER BY created_at
            ''', (user_id, f'-{days} days')) as cursor:
                return await cursor.fetchall()
    
    async def get_user_reminders(self, user_id):
        """Асинхронное получение напоминаний пользователя"""
        async with self.get_connection() as conn:
            async with conn.execute('''
                SELECT reminder_time, is_active 
                FROM reminders 
                WHERE user_id = ?
                ORDER BY reminder_time
            ''', (user_id,)) as cursor:
                return await cursor.fetchall()
    
    async def toggle_reminder(self, user_id, reminder_time):
        """Асинхронное переключение напоминания"""
        async with self.get_connection() as conn:
            # Проверяем существование
            async with conn.execute('''
                SELECT is_active FROM reminders 
                WHERE user_id = ? AND reminder_time = ?
            ''', (user_id, reminder_time)) as cursor:
                result = await cursor.fetchone()
            
            if result:
                new_status = not result[0]
                await conn.execute('''
                    UPDATE reminders SET is_active = ?
                    WHERE user_id = ? AND reminder_time = ?
                ''', (new_status, user_id, reminder_time))
            else:
                await conn.execute('''
                    INSERT INTO reminders (user_id, reminder_time, is_active)
                    VALUES (?, ?, TRUE)
                ''', (user_id, reminder_time))
            
            return True
    
    async def get_active_reminders_batch(self, limit=REMINDER_BATCH_SIZE, offset=0):
        """Асинхронное получение напоминаний батчами"""
        async with self.get_connection() as conn:
            async with conn.execute('''
                SELECT user_id, reminder_time 
                FROM reminders 
                WHERE is_active = TRUE
                LIMIT ? OFFSET ?
            ''', (limit, offset)) as cursor:
                return await cursor.fetchall()
    
    async def get_today_mood(self, user_id):
        """Асинхронное получение настроения за сегодня"""
        async with self.get_connection() as conn:
            async with conn.execute('''
                SELECT mood_value, notes FROM moods 
                WHERE user_id = ? AND created_at = DATE('now')
            ''', (user_id,)) as cursor:
                return await cursor.fetchone()
    
    async def get_today_diary_entry(self, user_id):
        """Асинхронное получение дневной записи за сегодня"""
        async with self.get_connection() as conn:
            async with conn.execute('''
                SELECT id FROM diary_entries 
                WHERE user_id = ? AND DATE(created_at) = DATE('now')
            ''', (user_id,)) as cursor:
                return await cursor.fetchone()
    
    async def get_user_stats(self, user_id):
        """Асинхронное получение статистики пользователя"""
        async with self.get_connection() as conn:
            # Количество заметок
            async with conn.execute('''
                SELECT COUNT(*) FROM notes WHERE user_id = ?
            ''', (user_id,)) as cursor:
                notes_count = (await cursor.fetchone())[0]
            
            # Количество дневных записей
            async with conn.execute('''
                SELECT COUNT(*) FROM diary_entries WHERE user_id = ?
            ''', (user_id,)) as cursor:
                diary_count = (await cursor.fetchone())[0]
            
            # Количество записей настроения
            async with conn.execute('''
                SELECT COUNT(*) FROM moods WHERE user_id = ?
            ''', (user_id,)) as cursor:
                moods_count = (await cursor.fetchone())[0]
            
            return {
                'notes_count': notes_count,
                'diary_count': diary_count,
                'moods_count': moods_count
            }
    
    async def close(self):
        """Закрытие соединения с БД"""
        if self._connection_pool:
            await self._connection_pool.close()
            logging.info("✅ Соединение с базой данных закрыто")

# ==================== СИСТЕМА НАПОМИНАНИЙ ====================
class ReminderSystem:
    def __init__(self, bot: Bot, db: AsyncDatabase):
        self.bot = bot
        self.db = db
        self.is_running = True
        self.semaphore = asyncio.Semaphore(20)  # Ограничиваем параллельные отправки
    
    async def send_reminder(self, user_id: int, reminder_time: str):
        """Асинхронная отправка напоминания с ограничением"""
        async with self.semaphore:
            try:
                # Асинхронно проверяем записи за сегодня
                today_mood = await self.db.get_today_mood(user_id)
                today_diary = await self.db.get_today_diary_entry(user_id)
                
                message_text = f"⏰ Напоминание ({reminder_time})\n\n"
                
                if not today_mood and not today_diary:
                    message_text += "📝 Привет! Сегодня ты еще не делал записей в дневнике.\n\n"
                    message_text += "Как насчет поделиться своими мыслями?\n"
                    message_text += "• /mood - Отметить настроение\n"
                    message_text += "• /day - Подробная запись за день\n"
                    message_text += "• /note - Быстрая заметка"
                elif not today_mood:
                    message_text += "😊 Ты уже записал события дня, но не отметил настроение!\n\n"
                    message_text += "Используй /mood чтобы отметить свое состояние"
                elif not today_diary:
                    message_text += "📖 Ты уже отметил настроение, но не заполнил дневник!\n\n"
                    message_text += "Используй /day чтобы записать события дня"
                else:
                    message_text += "🌟 Отлично! Ты уже заполнил дневник сегодня!\n\n"
                    message_text += "Можешь добавить дополнительные заметки через /note"
                
                await self.bot.send_message(user_id, message_text)
                logging.info(f"✅ Напоминание отправлено пользователю {user_id}")
                
            except Exception as e:
                logging.error(f"❌ Ошибка отправки напоминания пользователю {user_id}: {e}")
    
    async def process_reminders_batch(self):
        """Обработка напоминаний батчами для масштабирования"""
        if not self.is_running:
            return
        
        current_time = datetime.now().strftime("%H:%M")
        offset = 0
        
        while True:
            try:
                # Получаем напоминания батчами
                reminders = await self.db.get_active_reminders_batch(REMINDER_BATCH_SIZE, offset)
                if not reminders:
                    break
                
                # Создаем задачи для отправки напоминаний
                tasks = []
                for user_id, reminder_time in reminders:
                    if reminder_time == current_time:
                        task = asyncio.create_task(
                            self.send_reminder(user_id, reminder_time),
                            name=f"reminder_{user_id}_{reminder_time}"
                        )
                        tasks.append(task)
                
                # Ждем завершения всех задач в батче
                if tasks:
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    # Логируем ошибки
                    for i, result in enumerate(results):
                        if isinstance(result, Exception):
                            logging.error(f"Ошибка в задаче напоминания: {result}")
                
                offset += REMINDER_BATCH_SIZE
                
            except Exception as e:
                logging.error(f"❌ Ошибка в обработке батча напоминаний: {e}")
                await asyncio.sleep(5)  # Короткая пауза при ошибке
    
    async def start(self):
        """Запуск системы напоминаний"""
        logging.info("🚀 Система напоминаний запущена")
        while self.is_running:
            try:
                await self.process_reminders_batch()
                await asyncio.sleep(30)  # Проверяем каждые 30 секунд
            except Exception as e:
                logging.error(f"❌ Критическая ошибка в системе напоминаний: {e}")
                await asyncio.sleep(60)  # Долгая пауза при критической ошибке
    
    async def stop(self):
        """Остановка системы напоминаний"""
        self.is_running = False
        logging.info("🛑 Система напоминаний остановлена")

# ==================== СОСТОЯНИЯ FSM ====================
class DiaryStates(StatesGroup):
    waiting_events = State()
    waiting_emotions = State()
    waiting_rating = State()

class MoodStates(StatesGroup):
    waiting_mood = State()
    waiting_mood_notes = State()

class NoteStates(StatesGroup):
    waiting_note = State()

# ==================== КЛАВИАТУРЫ ====================
def get_mood_keyboard():
    """Клавиатура для выбора настроения"""
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="😢 Плохо (1)"), KeyboardButton(text="😐 Нормально (2)")],
            [KeyboardButton(text="😊 Хорошо (3)"), KeyboardButton(text="🤩 Отлично (4)")],
            [KeyboardButton(text="❌ Отмена")]
        ],
        resize_keyboard=True,
        input_field_placeholder="Выбери свое настроение..."
    )

def get_reminder_keyboard():
    """Inline клавиатура для напоминаний"""
    keyboard = []
    for i in range(0, len(REMINDER_TIMES), 2):
        row = [
            InlineKeyboardButton(text=f"⏰ {REMINDER_TIMES[i]}", callback_data=f"remind_{REMINDER_TIMES[i]}"),
            InlineKeyboardButton(text=f"⏰ {REMINDER_TIMES[i+1]}", callback_data=f"remind_{REMINDER_TIMES[i+1]}")
        ] if i+1 < len(REMINDER_TIMES) else [
            InlineKeyboardButton(text=f"⏰ {REMINDER_TIMES[i]}", callback_data=f"remind_{REMINDER_TIMES[i]}")
        ]
        keyboard.append(row)
    
    keyboard.append([
        InlineKeyboardButton(text="📊 Статус напоминаний", callback_data="remind_status"),
        InlineKeyboardButton(text="❌ Закрыть", callback_data="remind_close")
    ])
    return InlineKeyboardMarkup(inline_keyboard=keyboard)

def get_main_keyboard():
    """Основная клавиатура для быстрого доступа"""
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📝 Заметка"), KeyboardButton(text="😊 Настроение")],
            [KeyboardButton(text="📖 Дневник"), KeyboardButton(text="📊 Статистика")],
            [KeyboardButton(text="📚 История"), KeyboardButton(text="⏰ Напоминания")]
        ],
        resize_keyboard=True,
        input_field_placeholder="Выбери действие..."
    )

# ==================== ОБРАБОТЧИКИ КОМАНД ====================
router = Router()

# Обработчик команды /start
@router.message(Command("start"))
async def cmd_start(message: Message, db: AsyncDatabase):
    """Регистрация пользователя и приветствие"""
    user = message.from_user
    start_time = time.time()
    
    try:
        await db.add_user(user.id, user.username, user.first_name)
        
        welcome_text = WELCOME_MESSAGE
        if user.first_name:
            welcome_text = f"Привет, {user.first_name}! 👋\n" + welcome_text
        
        await message.answer(
            welcome_text,
            parse_mode="HTML",
            reply_markup=get_main_keyboard()
        )
        logging.info(f"✅ Пользователь {user.id} зарегистрирован за {time.time() - start_time:.2f}с")
        
    except Exception as e:
        logging.error(f"❌ Ошибка регистрации пользователя {user.id}: {e}")
        await message.answer("😔 Произошла ошибка при регистрации. Попробуй еще раз.")

# Обработчик команды /note
@router.message(Command("note"))
@router.message(F.text == "📝 Заметка")
async def cmd_note(message: Message, state: FSMContext):
    """Создание быстрой заметки"""
    if len(message.text.split()) > 1 and message.text.startswith('/note'):
        # Если заметка передана сразу с командой
        note_content = ' '.join(message.text.split()[1:])
        await process_note_content(message, note_content)
    else:
        # Запрашиваем заметку отдельно
        await message.answer(
            "📝 Напиши свою заметку:\n\n"
            "Можешь поделиться мыслями, идеями или чем-то важным, что хочешь запомнить:",
            reply_markup=ReplyKeyboardRemove()
        )
        await state.set_state(NoteStates.waiting_note)

@router.message(NoteStates.waiting_note)
async def process_note_input(message: Message, state: FSMContext, db: AsyncDatabase):
    """Обработка ввода заметки"""
    note_content = message.text
    
    if note_content.lower() in ['отмена', 'cancel', '❌ отмена']:
        await message.answer("❌ Создание заметки отменено", reply_markup=get_main_keyboard())
        await state.clear()
        return
    
    try:
        note_id = await db.add_note(message.from_user.id, note_content)
        
        await message.answer(
            f"✅ Заметка #{note_id} сохранена!\n\n"
            f"💭 <i>{note_content[:100]}{'...' if len(note_content) > 100 else ''}</i>",
            parse_mode="HTML",
            reply_markup=get_main_keyboard()
        )
        logging.info(f"✅ Заметка добавлена для пользователя {message.from_user.id}")
        
    except Exception as e:
        logging.error(f"❌ Ошибка сохранения заметки: {e}")
        await message.answer("😔 Не удалось сохранить заметку. Попробуй еще раз.")
    
    await state.clear()

async def process_note_content(message: Message, note_content: str, db: AsyncDatabase):
    """Обработка заметки из команды"""
    try:
        note_id = await db.add_note(message.from_user.id, note_content)
        await message.answer(
            f"✅ Заметка #{note_id} сохранена!\n\n"
            f"💭 <i>{note_content[:100]}{'...' if len(note_content) > 100 else ''}</i>",
            parse_mode="HTML"
        )
    except Exception as e:
        logging.error(f"❌ Ошибка сохранения заметки: {e}")
        await message.answer("😔 Не удалось сохранить заметку. Попробуй еще раз.")

# Обработчики команды /day
@router.message(Command("day"))
@router.message(F.text == "📖 Дневник")
async def cmd_day(message: Message, state: FSMContext, db: AsyncDatabase):
    """Начало создания дневной записи"""
    user_id = message.from_user.id
    
    try:
        # Проверяем, есть ли уже запись за сегодня
        today_entry = await db.get_today_diary_entry(user_id)
        if today_entry:
            await message.answer(
                "📖 У тебя уже есть запись за сегодня!\n\n"
                "Хочешь добавить ещё одну? Просто опиши события дня:",
                reply_markup=ReplyKeyboardRemove()
            )
        else:
            await message.answer(
                "📖 Расскажи, что интересного произошло сегодня?\n\n"
                "Опиши ключевые события дня:",
                reply_markup=ReplyKeyboardRemove()
            )
        
        await state.set_state(DiaryStates.waiting_events)
        
    except Exception as e:
        logging.error(f"❌ Ошибка проверки дневной записи: {e}")
        await message.answer("😔 Произошла ошибка. Попробуй еще раз.")

@router.message(DiaryStates.waiting_events)
async def process_events(message: Message, state: FSMContext):
    """Обработка событий дня"""
    if message.text.lower() in ['отмена', 'cancel', '❌ отмена']:
        await message.answer("❌ Создание записи отменено", reply_markup=get_main_keyboard())
        await state.clear()
        return
    
    await state.update_data(events=message.text)
    await message.answer(
        "💭 Какие эмоции и чувства ты испытывал сегодня?\n\n"
        "Что вызвало самые сильные эмоции?"
    )
    await state.set_state(DiaryStates.waiting_emotions)

@router.message(DiaryStates.waiting_emotions)
async def process_emotions(message: Message, state: FSMContext):
    """Обработка эмоций"""
    if message.text.lower() in ['отмена', 'cancel', '❌ отмена']:
        await message.answer("❌ Создание записи отменено", reply_markup=get_main_keyboard())
        await state.clear()
        return
    
    await state.update_data(emotions=message.text)
    await message.answer(
        "⭐ Оцени свой день по шкале от 1 до 10:\n\n"
        "1 - очень плохой день\n"
        "10 - идеальный день\n\n"
        "Напиши число от 1 до 10:"
    )
    await state.set_state(DiaryStates.waiting_rating)

@router.message(DiaryStates.waiting_rating, F.text.regexp(r'^([1-9]|10)$'))
async def process_rating(message: Message, state: FSMContext, db: AsyncDatabase):
    """Обработка оценки дня"""
    user_data = await state.get_data()
    rating = int(message.text)
    
    try:
        entry_id = await db.add_diary_entry(
            message.from_user.id,
            user_data['events'],
            user_data['emotions'],
            rating
        )
        
        # Генерируем ответ в зависимости от оценки
        if rating >= 8:
            reaction = "🌟 Отличный день! Рад за тебя! 💫"
        elif rating >= 6:
            reaction = "👍 Хороший день! Продолжай в том же духе! ✨"
        elif rating >= 4:
            reaction = "💪 Неплохо! Каждый день - это новый опыт 🌈"
        else:
            reaction = "💝 Завтра будет лучше! Ты справишься! 🌈"
        
        await message.answer(
            f"📖 Запись #{entry_id} сохранена!\n"
            f"Оценка дня: {rating}/10\n\n"
            f"{reaction}",
            reply_markup=get_main_keyboard()
        )
        logging.info(f"✅ Дневная запись добавлена для пользователя {message.from_user.id}")
        
    except Exception as e:
        logging.error(f"❌ Ошибка сохранения дневной записи: {e}")
        await message.answer("😔 Не удалось сохранить запись. Попробуй еще раз.")
    
    await state.clear()

@router.message(DiaryStates.waiting_rating)
async def process_rating_invalid(message: Message):
    """Обработка неверной оценки"""
    if message.text.lower() in ['отмена', 'cancel', '❌ отмена']:
        await message.answer("❌ Создание записи отменено", reply_markup=get_main_keyboard())
        return
    
    await message.answer("❌ Пожалуйста, введи число от 1 до 10")

# Обработчики команды /mood
@router.message(Command("mood"))
@router.message(F.text == "😊 Настроение")
async def cmd_mood(message: Message, state: FSMContext, db: AsyncDatabase):
    """Фиксация настроения"""
    user_id = message.from_user.id
    
    try:
        # Проверяем, есть ли уже настроение за сегодня
        today_mood = await db.get_today_mood(user_id)
        if today_mood:
            mood_value, mood_notes = today_mood
            mood_text = MOOD_OPTIONS[str(mood_value)]
            response = f"📊 У тебя уже отмечено настроение на сегодня: {mood_text}"
            if mood_notes:
                response += f"\n💭 Комментарий: {mood_notes}"
            response += "\n\nХочешь изменить? Выбери новое настроение:"
            await message.answer(response, reply_markup=get_mood_keyboard())
        else:
            await message.answer(
                "😊 Как ты себя чувствуешь сегодня?\n\n"
                "Выбери вариант ниже:",
                reply_markup=get_mood_keyboard()
            )
        
        await state.set_state(MoodStates.waiting_mood)
        
    except Exception as e:
        logging.error(f"❌ Ошибка проверки настроения: {e}")
        await message.answer("😔 Произошла ошибка. Попробуй еще раз.")

@router.message(MoodStates.waiting_mood, F.text.contains("("))
async def process_mood(message: Message, state: FSMContext):
    """Обработка выбора настроения"""
    # Извлекаем цифру из текста (1), (2) и т.д.
    mood_value = message.text.split("(")[1].split(")")[0]
    
    if mood_value in MOOD_OPTIONS:
        await state.update_data(mood_value=int(mood_value))
        await message.answer(
            "💭 Хочешь добавить комментарий к своему настроению?\n\n"
            "Напиши пару слов о своем состоянии или отправь <code>нет</code>",
            reply_markup=ReplyKeyboardRemove(),
            parse_mode="HTML"
        )
        await state.set_state(MoodStates.waiting_mood_notes)
    else:
        await message.answer("❌ Пожалуйста, выбери вариант из клавиатуры")

@router.message(MoodStates.waiting_mood_notes)
async def process_mood_notes(message: Message, state: FSMContext, db: AsyncDatabase):
    """Обработка комментария к настроению"""
    user_data = await state.get_data()
    mood_value = user_data['mood_value']
    notes = message.text if message.text.lower() != 'нет' else None
    
    try:
        await db.add_mood(message.from_user.id, mood_value, notes)
        
        mood_text = MOOD_OPTIONS[str(mood_value)]
        response = f"✅ Настроение сохранено: {mood_text}"
        if notes:
            response += f"\n📝 Комментарий: {notes}"
        
        # Добавляем поддерживающее сообщение
        if mood_value == 1:
            response += "\n\n💝 Помни, что трудные времена проходят. Ты сильнее, чем думаешь! 🌈"
        elif mood_value == 2:
            response += "\n\n🌤️ Иногда дни бывают просто обычными - и это нормально! 💫"
        elif mood_value == 3:
            response += "\n\n😊 Рад, что у тебя хороший день! Продолжай в том же духе! ✨"
        else:
            response += "\n\n🎉 Отлично! Пусть каждый день будет таким же ярким! 🌟"
        
        await message.answer(response, reply_markup=get_main_keyboard())
        logging.info(f"✅ Настроение сохранено для пользователя {message.from_user.id}")
        
    except Exception as e:
        logging.error(f"❌ Ошибка сохранения настроения: {e}")
        await message.answer("😔 Не удалось сохранить настроение. Попробуй еще раз.")
    
    await state.clear()

# Обработчик команды /history
@router.message(Command("history"))
@router.message(F.text == "📚 История")
async def cmd_history(message: Message, db: AsyncDatabase):
    """Просмотр истории записей"""
    user_id = message.from_user.id
    
    try:
        # Получаем последние записи асинхронно
        notes = await db.get_user_notes(user_id, 5)
        diary_entries = await db.get_user_diary_entries(user_id, 5)
        
        response = "📚 <b>Твои последние записи:</b>\n\n"
        
        if diary_entries:
            response += "📖 <b>Дневные записи:</b>\n"
            for events, emotions, rating, created_at in diary_entries:
                date_str = created_at.split()[0] if isinstance(created_at, str) else str(created_at).split()[0]
                response += f"⭐ {rating}/10 - {date_str}\n"
                events_preview = events[:50] + "..." if len(events) > 50 else events
                response += f"   📝 {events_preview}\n\n"
        
        if notes:
            response += "📋 <b>Последние заметки:</b>\n"
            for content, created_at in notes:
                preview = content[:80] + "..." if len(content) > 80 else content
                date_str = created_at.split()[0] if isinstance(created_at, str) else str(created_at).split()[0]
                response += f"• {preview}\n   📅 {date_str}\n\n"
        
        if not notes and not diary_entries:
            response = "📝 У тебя пока нет записей.\n\nНачни с команды /day или /note!"
        
        await message.answer(response, parse_mode="HTML")
        logging.info(f"✅ История показана для пользователя {user_id}")
        
    except Exception as e:
        logging.error(f"❌ Ошибка получения истории: {e}")
        await message.answer("😔 Не удалось загрузить историю. Попробуй позже.")

# Обработчик команды /moodstats
@router.message(Command("moodstats"))
@router.message(F.text == "📊 Статистика")
async def cmd_moodstats(message: Message, db: AsyncDatabase):
    """Статистика настроения с ASCII-графиком"""
    user_id = message.from_user.id
    
    try:
        mood_data = await db.get_mood_stats(user_id, 30)  # Статистика за 30 дней
        
        if not mood_data:
            await message.answer(
                "📊 У тебя пока нет записей о настроении.\n\n"
                "Используй команду /mood чтобы добавить первую запись! 📈"
            )
            return
        
        # Анализируем данные
        mood_values = [row[0] for row in mood_data]
        total_days = len(mood_values)
        avg_mood = sum(mood_values) / total_days
        
        # Создаем текстовый график
        chart = "📊 <b>Статистика настроения за 30 дней:</b>\n\n"
        
        # ASCII график
        for mood_level in range(4, 0, -1):
            count = mood_values.count(mood_level)
            percentage = (count / total_days) * 100 if total_days > 0 else 0
            bar = "█" * int(percentage / 5)  # Один символ = 5%
            mood_emoji = "🤩" if mood_level == 4 else "😊" if mood_level == 3 else "😐" if mood_level == 2 else "😢"
            chart += f"{mood_emoji} {mood_level}/4: {bar} {percentage:.1f}% ({count} дней)\n"
        
        chart += f"\n📈 <b>Общая статистика:</b>\n"
        chart += f"• Среднее настроение: {avg_mood:.1f}/4\n"
        chart += f"• Всего дней с записями: {total_days}\n"
        
        # Анализ тренда
        if len(mood_values) >= 7:
            last_week_avg = sum(mood_values[-7:]) / 7
            previous_week_avg = sum(mood_values[-14:-7]) / 7 if len(mood_values) >= 14 else avg_mood
            
            if last_week_avg > previous_week_avg + 0.2:
                chart += "• 📈 Тренд: Настроение улучшается!\n"
            elif last_week_avg < previous_week_avg - 0.2:
                chart += "• 📉 Тренд: Настроение немного снижается\n"
            else:
                chart += "• ➡️ Тренд: Стабильное настроение\n"
        
        # Рекомендации
        if avg_mood >= 3.5:
            chart += "\n🌟 Отличные показатели! Ты прекрасно справляешься! 💫"
        elif avg_mood >= 2.5:
            chart += "\n👍 Хороший баланс! Продолжай отслеживать свои эмоции ✨"
        else:
            chart += "\n💝 Заботься о себе! Помни, что можно всегда поговорить с близкими 🌈"
        
        await message.answer(chart, parse_mode="HTML")
        logging.info(f"✅ Статистика показана для пользователя {user_id}")
        
    except Exception as e:
        logging.error(f"❌ Ошибка получения статистики: {e}")
        await message.answer("😔 Не удалось загрузить статистику. Попробуй позже.")

# Обработчики команды /remind
@router.message(Command("remind"))
@router.message(F.text == "⏰ Напоминания")
async def cmd_remind(message: Message, db: AsyncDatabase):
    """Настройка напоминаний"""
    user_id = message.from_user.id
    
    try:
        # Получаем текущие настройки напоминаний
        user_reminders = await db.get_user_reminders(user_id)
        
        response = "⏰ <b>Настройка напоминаний</b>\n\n"
        response += "Выбери время, когда хочешь получать напоминания о ведении дневника:\n\n"
        
        if user_reminders:
            response += "<b>Твои текущие напоминания:</b>\n"
            for reminder_time, is_active in user_reminders:
                status = "✅ Вкл" if is_active else "❌ Выкл"
                response += f"• {reminder_time} - {status}\n"
            response += "\n"
        
        response += "Нажми на время чтобы включить/выключить:"
        
        await message.answer(
            response,
            parse_mode="HTML",
            reply_markup=get_reminder_keyboard()
        )
        logging.info(f"✅ Напоминания показаны для пользователя {user_id}")
        
    except Exception as e:
        logging.error(f"❌ Ошибка настройки напоминаний: {e}")
        await message.answer("😔 Не удалось загрузить настройки напоминаний. Попробуй позже.")

@router.callback_query(F.data.startswith("remind_"))
async def process_reminder_callback(callback: CallbackQuery, db: AsyncDatabase):
    """Обработка callback'ов напоминаний"""
    user_id = callback.from_user.id
    data = callback.data
    
    if data == "remind_status":
        # Показываем статус напоминаний
        try:
            user_reminders = await db.get_user_reminders(user_id)
            response = "📋 <b>Твои напоминания:</b>\n\n"
            
            if user_reminders:
                for reminder_time, is_active in user_reminders:
                    status = "✅ Вкл" if is_active else "❌ Выкл"
                    response += f"• {reminder_time} - {status}\n"
            else:
                response += "У тебя пока нет активных напоминаний\n"
            
            response += "\nИспользуй /remind чтобы настроить"
            await callback.message.edit_text(response, parse_mode="HTML")
            
        except Exception as e:
            logging.error(f"❌ Ошибка показа статуса напоминаний: {e}")
            await callback.answer("❌ Ошибка загрузки статуса")
        
        return
    
    if data == "remind_close":
        await callback.message.delete()
        return
    
    # Обрабатываем переключение напоминания
    reminder_time = data.replace("remind_", "")
    
    if reminder_time in REMINDER_TIMES:
        try:
            await db.toggle_reminder(user_id, reminder_time)
            user_reminders = await db.get_user_reminders(user_id)
            
            # Находим статус этого напоминания
            status = "❌ Выкл"
            for time_val, is_active in user_reminders:
                if time_val == reminder_time:
                    status = "✅ Вкл" if is_active else "❌ Выкл"
                    break
            
            await callback.answer(f"Напоминание на {reminder_time} - {status}")
            
            # Обновляем сообщение
            response = f"⏰ <b>Напоминание на {reminder_time}</b> - {status}\n\n"
            response += "Выбери следующее время или нажми 'Статус напоминаний'"
            
            await callback.message.edit_text(
                response,
                parse_mode="HTML",
                reply_markup=get_reminder_keyboard()
            )
            logging.info(f"✅ Напоминание обновлено для пользователя {user_id}")
            
        except Exception as e:
            logging.error(f"❌ Ошибка переключения напоминания: {e}")
            await callback.answer("❌ Ошибка настройки напоминания")

# Обработчик команды /stats
@router.message(Command("stats"))
async def cmd_stats(message: Message, db: AsyncDatabase):
    """Общая статистика пользователя"""
    user_id = message.from_user.id
    
    try:
        stats = await db.get_user_stats(user_id)
        
        response = "📈 <b>Твоя статистика:</b>\n\n"
        response += f"📝 Заметок: {stats['notes_count']}\n"
        response += f"📖 Дневных записей: {stats['diary_count']}\n"
        response += f"😊 Записей настроения: {stats['moods_count']}\n\n"
        
        total_entries = stats['notes_count'] + stats['diary_count'] + stats['moods_count']
        response += f"📊 Всего записей: {total_entries}\n\n"
        
        if total_entries == 0:
            response += "Начни вести дневник с командой /day !"
        elif total_entries < 10:
            response += "Отличное начало! Продолжай в том же духе! 💫"
        elif total_entries < 50:
            response += "Хорошая работа! Ты на верном пути! ✨"
        else:
            response += "Впечатляюще! Ты настоящий хранитель воспоминаний! 🌟"
        
        await message.answer(response, parse_mode="HTML")
        
    except Exception as e:
        logging.error(f"❌ Ошибка получения статистики: {e}")
        await message.answer("😔 Не удалось загрузить статистику.")

# Обработчик обычных текстовых сообщений
@router.message()
async def handle_text(message: Message, db: AsyncDatabase):
    """Обработка текстовых сообщений без команд"""
    text = message.text
    
    # Если сообщение длинное, предлагаем сохранить как заметку
    if len(text) > 40 and not text.startswith('/'):
        await message.answer(
            "💡 Хочешь сохранить это сообщение как заметку?\n\n"
            f"Используй: <code>/note {text}</code>\n\n"
            "Или просто напиши <b>📝 Заметка</b>",
            parse_mode="HTML",
            reply_markup=get_main_keyboard()
        )
    elif not text.startswith('/'):
        await message.answer(
            "Привет! 👋 Используй команды для работы с дневником:\n\n"
            "• /start - показать все команды\n"
            "• /day - создать запись за день\n" 
            "• /mood - отметить настроение\n"
            "• /note - быстрая заметка\n"
            "• /stats - моя статистика",
            reply_markup=get_main_keyboard()
        )

# ==================== ЗАПУСК БОТА ====================
async def main():
    # Проверка токена
    if BOT_TOKEN == "YOUR_BOT_TOKEN_HERE":
        print("❌ ОШИБКА: Замени BOT_TOKEN на свой токен в коде!")
        print("📝 Как получить токен:")
        print("1. Найди @BotFather в Telegram")
        print("2. Отправь /newbot")
        print("3. Придумай имя и username для бота")
        print("4. Скопируй токен и вставь в переменную BOT_TOKEN")
        return
    
    # Настройка логирования
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler('bot.log', encoding='utf-8')
        ]
    )
    
    # Инициализация асинхронной БД
    db = AsyncDatabase()
    await db.init_db()
    
    # Инициализация бота
    bot = Bot(token=BOT_TOKEN)
    storage = MemoryStorage()
    dp = Dispatcher(storage=storage)
    
    # Внедрение зависимостей
    dp.workflow_data.update(db=db)
    
    # Подключение роутеров
    dp.include_router(router)
    
    # Запуск системы напоминаний
    reminder_system = ReminderSystem(bot, db)
    reminder_task = asyncio.create_task(reminder_system.start())
    
    try:
        print("🤖 Бот Memory Keeper запускается...")
        print("✅ Асинхронная база данных готова")
        print("⏰ Система напоминаний активна")
        print("🚀 Бот оптимизирован для многих пользователей")
        print("-" * 50)
        
        await dp.start_polling(bot)
        
    except Exception as e:
        logging.critical(f"❌ Критическая ошибка при запуске бота: {e}")
    finally:
        # Graceful shutdown
        print("\n🛑 Остановка бота...")
        await reminder_system.stop()
        await reminder_task
        await db.close()
        print("✅ Бот остановлен корректно")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Бот остановлен пользователем")