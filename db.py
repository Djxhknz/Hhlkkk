import sqlite3
import os

DB_PATH = os.path.join(os.path.dirname(__file__), 'radio.db')


def get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=WAL')
    conn.execute('PRAGMA synchronous=NORMAL')
    conn.execute('PRAGMA cache_size=5000')
    conn.execute('PRAGMA temp_store=MEMORY')
    return conn


def query_one(sql, args=()):
    conn = get_conn()
    try:
        row = conn.execute(sql, args).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def query_all(sql, args=()):
    conn = get_conn()
    try:
        rows = conn.execute(sql, args).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def execute(sql, args=()):
    conn = get_conn()
    try:
        cur = conn.execute(sql, args)
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def executescript(sql):
    conn = get_conn()
    try:
        conn.executescript(sql)
        conn.commit()
    finally:
        conn.close()


def init_db():
    executescript('''
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL,
            fingerprint TEXT,
            ip TEXT,
            upload_count INTEGER DEFAULT 0,
            ban_type TEXT DEFAULT NULL,
            ban_reason TEXT DEFAULT NULL,
            ban_until TEXT DEFAULT NULL,
            is_admin INTEGER DEFAULT 0,
            created_at TEXT DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS fingerprints (
            fingerprint TEXT PRIMARY KEY,
            user_id INTEGER,
            created_at TEXT DEFAULT (datetime('now')),
            FOREIGN KEY (user_id) REFERENCES users(id)
        );

        CREATE TABLE IF NOT EXISTS bot_tokens (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token TEXT UNIQUE NOT NULL,
            label TEXT DEFAULT 'البوت الرئيسي',
            webhook_url TEXT DEFAULT NULL,
            created_at TEXT DEFAULT (datetime('now')),
            last_used TEXT DEFAULT NULL
        );

        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL DEFAULT '0'
        );
    ''')

    for alter in [
        'ALTER TABLE users ADD COLUMN ban_type TEXT DEFAULT NULL',
        'ALTER TABLE users ADD COLUMN ban_reason TEXT DEFAULT NULL',
        'ALTER TABLE users ADD COLUMN ban_until TEXT DEFAULT NULL',
        'ALTER TABLE users ADD COLUMN is_admin INTEGER DEFAULT 0',
        'ALTER TABLE users ADD COLUMN is_owner INTEGER DEFAULT 0',
        'ALTER TABLE users ADD COLUMN upload_limit INTEGER DEFAULT 2',
        'ALTER TABLE users ADD COLUMN plain_password TEXT DEFAULT NULL',
        'ALTER TABLE bot_tokens ADD COLUMN webhook_url TEXT DEFAULT NULL',
        'ALTER TABLE bot_tokens ADD COLUMN user_id INTEGER DEFAULT NULL',
    ]:
        try:
            execute(alter)
        except Exception:
            pass

    owner = query_one('SELECT id FROM users WHERE is_owner = 1')
    if not owner:
        first = query_one('SELECT id FROM users ORDER BY id ASC LIMIT 1')
        if first:
            execute('UPDATE users SET is_owner = 1, is_admin = 1 WHERE id = ?', (first['id'],))


USERS_BACKUP_PATH = os.path.join(os.path.dirname(__file__), 'users_backup.json')


def save_users_backup():
    import json
    rows = query_all(
        'SELECT id, username, plain_password, is_admin, is_owner, ban_type, created_at FROM users ORDER BY id ASC'
    )
    data = []
    for r in rows:
        if r.get('is_owner'):
            role = 'owner'
        elif r.get('is_admin'):
            role = 'admin'
        elif r.get('ban_type'):
            role = 'banned'
        else:
            role = 'user'
        data.append({
            'id': r['id'],
            'username': r['username'],
            'password': r.get('plain_password') or '(محجوب)',
            'role': role,
            'created_at': r.get('created_at', '')
        })
    with open(USERS_BACKUP_PATH, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def get_setting(key, default='0'):
    row = query_one('SELECT value FROM settings WHERE key = ?', (key,))
    return row['value'] if row else default


def set_setting(key, value):
    execute(
        'INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
        (key, str(value))
    )


init_db()
try:
    save_users_backup()
except Exception:
    pass
