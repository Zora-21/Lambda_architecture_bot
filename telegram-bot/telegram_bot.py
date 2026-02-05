"""
Telegram Bot for Lambda Architecture - Crypto Monitoring
=========================================================
Bot per monitorare prezzi crypto real-time e statistiche del sistema.
"""

import os
import logging
import json
from datetime import datetime, timedelta
from collections import defaultdict

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy
from hdfs import InsecureClient

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - TELEGRAM_BOT - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)

# Configuration
TELEGRAM_TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN')
CASSANDRA_HOST = os.environ.get('CASSANDRA_HOST', 'cassandra-seed')
CASSANDRA_KEYSPACE = os.environ.get('CASSANDRA_KEYSPACE', 'iot_keyspace')
HDFS_HOST = os.environ.get('HDFS_HOST', 'namenode')
HDFS_PORT = int(os.environ.get('HDFS_PORT', 9870))
DASHBOARD_URL = os.environ.get('DASHBOARD_URL', '')

# Sensor mappings
SENSOR_MAP = {'A1': 'BTC', 'B1': 'ETH', 'C1': 'SOL'}
CRYPTO_EMOJI = {'BTC': '🟠', 'ETH': '🔷', 'SOL': '🟣'}

# HDFS Paths
HDFS_STATS_DIR = '/iot-stats/daily-aggregate'

# Global connections
cassandra_session = None

# =====================
# CACHE CONFIGURATION
# =====================
# TTL in seconds for different data types
CACHE_TTL = {
    'prices': 10,      # Prices cached for 10 seconds
    'trend': 60,       # Trend cached for 60 seconds
    'stats': 60,       # Stats cached for 60 seconds
    'latency': 10,     # Latency cached for 10 seconds
}

# In-memory cache: {key: (data, timestamp)}
_cache = {}


def get_cached(key: str):
    """Get cached data if not expired."""
    if key in _cache:
        data, timestamp = _cache[key]
        ttl = CACHE_TTL.get(key.split('_')[0], 10)
        if (datetime.utcnow() - timestamp).total_seconds() < ttl:
            log.debug(f"Cache hit for {key}")
            return data
    return None


def set_cache(key: str, data):
    """Store data in cache."""
    _cache[key] = (data, datetime.utcnow())


def get_cassandra_session():
    """Get or create Cassandra session."""
    global cassandra_session
    if cassandra_session is None:
        try:
            cluster = Cluster(
                [CASSANDRA_HOST],
                port=9042,
                load_balancing_policy=DCAwareRoundRobinPolicy(local_dc='datacenter1')
            )
            cassandra_session = cluster.connect(CASSANDRA_KEYSPACE)
            log.info("Connected to Cassandra")
        except Exception as e:
            log.error(f"Cassandra connection error: {e}")
    return cassandra_session


def get_hdfs_client():
    """Get HDFS client."""
    try:
        return InsecureClient(f"http://{HDFS_HOST}:{HDFS_PORT}", user='root', timeout=5)
    except Exception as e:
        log.error(f"HDFS connection error: {e}")
        return None


# =====================
# COMMAND HANDLERS
# =====================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler for /start command - shows main menu with inline buttons."""
    # Build keyboard with optional Dashboard Mini App button
    keyboard = [
        [
            InlineKeyboardButton("📊 Prezzi Real-time", callback_data='prezzi'),
            InlineKeyboardButton("📈 Trend 24h", callback_data='trend')
        ],
        [
            InlineKeyboardButton("📉 Statistiche", callback_data='stats'),
            InlineKeyboardButton("⚡ Latenza", callback_data='latenza')
        ],
        [
            InlineKeyboardButton("🔄 Aggiorna", callback_data='refresh')
        ]
    ]
    
    # Add Dashboard Mini App button if URL is configured
    if DASHBOARD_URL and DASHBOARD_URL != 'https://your-ngrok-url.ngrok.io':
        keyboard.append([
            InlineKeyboardButton("🖥️ Dashboard", web_app=WebAppInfo(url=DASHBOARD_URL))
        ])
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    # Welcome message
    dashboard_note = "\n• 🖥️ Dashboard interattiva" if DASHBOARD_URL and DASHBOARD_URL != 'https://your-ngrok-url.ngrok.io' else ""
    
    welcome_text = (
        "🚀 *Lambda Architecture Monitor*\n\n"
        "Benvenuto! Questo bot ti permette di monitorare:\n"
        "• Prezzi real-time di BTC, ETH, SOL\n"
        "• Trend delle ultime 24 ore\n"
        "• Statistiche di elaborazione dati\n"
        "• Latenza del sistema"
        f"{dashboard_note}\n\n"
        "Seleziona un'opzione dal menu:"
    )
    
    await update.message.reply_text(
        welcome_text,
        parse_mode='Markdown',
        reply_markup=reply_markup
    )


async def get_prices_data() -> str:
    """Fetch real-time prices from Cassandra with caching."""
    # Check cache first
    cached = get_cached('prices')
    if cached:
        return cached
    
    session = get_cassandra_session()
    if not session:
        return "❌ Errore di connessione al database"
    
    lines = ["📊 *Prezzi Real-time*\n"]
    
    for sensor_id, crypto in SENSOR_MAP.items():
        try:
            row = session.execute(
                f"SELECT temp, timestamp FROM sensor_data WHERE sensor_id = '{sensor_id}' LIMIT 1"
            ).one()
            
            if row:
                emoji = CRYPTO_EMOJI.get(crypto, '💰')
                timestamp = row.timestamp.strftime('%H:%M:%S') if row.timestamp else 'N/A'
                lines.append(f"{emoji} *{crypto}*: ${row.temp:,.2f}")
                lines.append(f"   └ Aggiornato: {timestamp}\n")
            else:
                lines.append(f"⚪ *{crypto}*: Dati non disponibili\n")
        except Exception as e:
            log.error(f"Error fetching {crypto}: {e}")
            lines.append(f"⚪ *{crypto}*: Errore\n")
    
    result = "\n".join(lines)
    set_cache('prices', result)
    return result


async def get_trend_data() -> str:
    """Fetch 24h trend from Cassandra with caching."""
    # Check cache first - trend data is cached for 60 seconds
    cached = get_cached('trend')
    if cached:
        return cached
    
    session = get_cassandra_session()
    if not session:
        return "❌ Errore di connessione al database"
    
    lines = ["📈 *Trend Ultime 24 Ore*\n"]
    twenty_four_hours_ago = datetime.utcnow() - timedelta(hours=24)
    
    for sensor_id, crypto in SENSOR_MAP.items():
        try:
            rows = session.execute(
                "SELECT temp FROM sensor_data WHERE sensor_id = %s AND timestamp >= %s",
                (sensor_id, twenty_four_hours_ago)
            )
            
            temps = [r.temp for r in rows]
            
            if temps:
                min_val = min(temps)
                max_val = max(temps)
                avg_val = sum(temps) / len(temps)
                current = temps[-1] if temps else 0
                
                # Calculate trend
                if len(temps) >= 2:
                    first_half = sum(temps[:len(temps)//2]) / (len(temps)//2)
                    second_half = sum(temps[len(temps)//2:]) / (len(temps) - len(temps)//2)
                    trend = "📈" if second_half > first_half else "📉" if second_half < first_half else "➡️"
                else:
                    trend = "➡️"
                
                emoji = CRYPTO_EMOJI.get(crypto, '💰')
                lines.append(f"{emoji} *{crypto}* {trend}")
                lines.append(f"   ├ Min: ${min_val:,.2f}")
                lines.append(f"   ├ Max: ${max_val:,.2f}")
                lines.append(f"   ├ Media: ${avg_val:,.2f}")
                lines.append(f"   └ Attuale: ${current:,.2f}\n")
            else:
                lines.append(f"⚪ *{crypto}*: Nessun dato nelle ultime 24h\n")
                
        except Exception as e:
            log.error(f"Error fetching trend for {crypto}: {e}")
            lines.append(f"⚪ *{crypto}*: Errore\n")
    
    result = "\n".join(lines)
    set_cache('trend', result)
    return result


async def get_stats_data() -> str:
    """Fetch aggregate stats from HDFS with caching."""
    # Check cache first - stats data is cached for 60 seconds
    cached = get_cached('stats')
    if cached:
        return cached
    
    client = get_hdfs_client()
    if not client:
        return "❌ Errore di connessione a HDFS"
    
    today = datetime.utcnow().strftime('%Y-%m-%d')
    stats_file = f"{HDFS_STATS_DIR}/stats_{today}.json"
    
    try:
        if client.status(stats_file, strict=False):
            with client.read(stats_file, encoding='utf-8') as r:
                data = json.loads(r.read())
                
                total = data.get('total_processed', 0)
                clean = data.get('total_clean', 0)
                discarded = data.get('total_discarded', 0)
                
                # Calculate percentages
                clean_pct = (clean / total * 100) if total > 0 else 0
                discard_pct = (discarded / total * 100) if total > 0 else 0
                
                result = (
                    "📉 *Statistiche di Oggi*\n\n"
                    f"📦 *Dati Totali*: {total:,}\n"
                    f"✅ *Dati Puliti*: {clean:,} ({clean_pct:.1f}%)\n"
                    f"❌ *Dati Scartati*: {discarded:,} ({discard_pct:.1f}%)\n\n"
                    f"📅 Data: {today}"
                )
                set_cache('stats', result)
                return result
    except Exception as e:
        log.error(f"Error fetching stats: {e}")
    
    return f"📉 *Statistiche*\n\nNessun dato disponibile per oggi ({today})"


async def get_latency_data() -> str:
    """Calculate end-to-end latency with caching."""
    # Check cache first - latency data is cached for 10 seconds
    cached = get_cached('latency')
    if cached:
        return cached
    
    session = get_cassandra_session()
    if not session:
        return "❌ Errore di connessione al database"
    
    lines = ["⚡ *Latenza Sistema*\n"]
    now = datetime.utcnow()
    
    for sensor_id, crypto in SENSOR_MAP.items():
        try:
            row = session.execute(
                f"SELECT timestamp FROM sensor_data WHERE sensor_id = '{sensor_id}' LIMIT 1"
            ).one()
            
            if row and row.timestamp:
                latency_ms = max(0, (now - row.timestamp).total_seconds() * 1000)
                
                # Color based on latency
                if latency_ms < 1000:
                    status = "🟢"
                elif latency_ms < 5000:
                    status = "🟡"
                else:
                    status = "🔴"
                
                emoji = CRYPTO_EMOJI.get(crypto, '💰')
                lines.append(f"{emoji} *{crypto}*: {status} {latency_ms:.0f}ms")
            else:
                lines.append(f"⚪ *{crypto}*: N/A")
                
        except Exception as e:
            log.error(f"Error calculating latency for {crypto}: {e}")
            lines.append(f"⚪ *{crypto}*: Errore")
    
    lines.append(f"\n🕐 _Misurato alle {now.strftime('%H:%M:%S')} UTC_")
    result = "\n".join(lines)
    set_cache('latency', result)
    return result


# =====================
# CALLBACK HANDLERS
# =====================

async def button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle button presses."""
    query = update.callback_query
    await query.answer()
    
    if query.data == 'prezzi':
        text = await get_prices_data()
    elif query.data == 'trend':
        text = await get_trend_data()
    elif query.data == 'stats':
        text = await get_stats_data()
    elif query.data == 'latenza':
        text = await get_latency_data()
    elif query.data == 'refresh':
        text = (
            "🔄 *Menu Aggiornato*\n\n"
            "Seleziona un'opzione per visualizzare i dati più recenti."
        )
    else:
        text = "❓ Comando non riconosciuto"
    
    # Add back button
    keyboard = [[InlineKeyboardButton("🔙 Menu Principale", callback_data='menu')]]
    
    if query.data == 'menu' or query.data == 'refresh':
        # Show main menu
        keyboard = [
            [
                InlineKeyboardButton("📊 Prezzi Real-time", callback_data='prezzi'),
                InlineKeyboardButton("📈 Trend 24h", callback_data='trend')
            ],
            [
                InlineKeyboardButton("📉 Statistiche", callback_data='stats'),
                InlineKeyboardButton("⚡ Latenza", callback_data='latenza')
            ],
            [
                InlineKeyboardButton("🔄 Aggiorna", callback_data='refresh')
            ]
        ]
        # Add Dashboard Mini App button if URL is configured
        if DASHBOARD_URL and DASHBOARD_URL != 'https://your-ngrok-url.ngrok.io':
            keyboard.append([
                InlineKeyboardButton("🖥️ Dashboard", web_app=WebAppInfo(url=DASHBOARD_URL))
            ])
        if query.data == 'menu':
            text = (
                "🚀 *Lambda Architecture Monitor*\n\n"
                "Seleziona un'opzione dal menu:"
            )
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await query.edit_message_text(
        text=text,
        parse_mode='Markdown',
        reply_markup=reply_markup
    )


# =====================
# DIRECT COMMANDS
# =====================

async def cmd_prezzi(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Direct /prezzi command."""
    text = await get_prices_data()
    await update.message.reply_text(text, parse_mode='Markdown')


async def cmd_trend(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Direct /trend command."""
    text = await get_trend_data()
    await update.message.reply_text(text, parse_mode='Markdown')


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Direct /stats command."""
    text = await get_stats_data()
    await update.message.reply_text(text, parse_mode='Markdown')


async def cmd_latenza(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Direct /latenza command."""
    text = await get_latency_data()
    await update.message.reply_text(text, parse_mode='Markdown')


# =====================
# MAIN
# =====================

def main():
    """Start the bot."""
    if not TELEGRAM_TOKEN:
        log.error("TELEGRAM_BOT_TOKEN environment variable not set!")
        return
    
    log.info("Starting Telegram Bot...")
    
    # Create application
    application = Application.builder().token(TELEGRAM_TOKEN).build()
    
    # Add handlers
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("prezzi", cmd_prezzi))
    application.add_handler(CommandHandler("trend", cmd_trend))
    application.add_handler(CommandHandler("stats", cmd_stats))
    application.add_handler(CommandHandler("latenza", cmd_latenza))
    application.add_handler(CallbackQueryHandler(button_callback))
    
    log.info("Bot is running...")
    
    # Run the bot
    application.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == '__main__':
    main()
