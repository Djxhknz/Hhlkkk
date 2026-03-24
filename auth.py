import bcrypt
import re
import logging
import traceback
from datetime import datetime, timezone
from flask import request, session, redirect, jsonify
import db

UPLOAD_LIMIT = 2


def get_client_ip():
    forwarded = request.headers.get('X-Forwarded-For', '')
    if forwarded:
        return forwarded.split(',')[0].strip()
    return request.remote_addr or ''


def check_ban(user):
    if not user.get('ban_type'):
        return None
    if user['ban_type'] == 'perm':
        return {'banned': True, 'type': 'perm', 'reason': user.get('ban_reason') or 'لم يُحدَّد سبب'}
    if user['ban_type'] == 'temp':
        until = datetime.fromisoformat(user['ban_until'].replace('Z', '+00:00'))
        now = datetime.now(timezone.utc)
        if until > now:
            return {'banned': True, 'type': 'temp', 'until': user['ban_until'], 'reason': user.get('ban_reason') or ''}
        else:
            db.execute('UPDATE users SET ban_type=NULL, ban_reason=NULL, ban_until=NULL WHERE id=?', (user['id'],))
            return None
    return None


def register():
    if db.get_setting('maintenance_mode') == '1':
        return jsonify({'success': False, 'error': '🔧 الموقع تحت التطوير حالياً، يرجى المحاولة لاحقاً'})

    data = request.get_json() or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    fingerprint = data.get('fingerprint', '')

    if not username or not password or not fingerprint:
        return jsonify({'success': False, 'error': 'بيانات ناقصة'})
    if len(username) < 3 or len(username) > 20:
        return jsonify({'success': False, 'error': 'اسم المستخدم بين 3 و20 حرف'})
    if not re.match(r'^[a-zA-Z0-9_\u0600-\u06FF]+$', username):
        return jsonify({'success': False, 'error': 'اسم المستخدم يحتوي على أحرف غير مسموح بها'})
    if len(password) < 6:
        return jsonify({'success': False, 'error': 'كلمة المرور 6 أحرف على الأقل'})

    ip = get_client_ip()
    existing_fp = db.query_one('SELECT * FROM fingerprints WHERE fingerprint = ?', (fingerprint,))
    if existing_fp:
        return jsonify({'success': False, 'error': 'هذا الجهاز مسجّل بالفعل، يرجى تسجيل الدخول'})

    existing_user = db.query_one('SELECT id FROM users WHERE username = ?', (username,))
    if existing_user:
        return jsonify({'success': False, 'error': 'اسم المستخدم مستخدم بالفعل'})

    hashed = bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt(10))
    try:
        user_id = db.execute(
            'INSERT INTO users (username, password, plain_password, fingerprint, ip) VALUES (?, ?, ?, ?, ?)',
            (username, hashed.decode('utf-8'), password, fingerprint, ip)
        )
        db.execute('INSERT INTO fingerprints (fingerprint, user_id) VALUES (?, ?)', (fingerprint, user_id))

        total = db.query_one('SELECT COUNT(*) as c FROM users')['c']
        if total == 1:
            db.execute('UPDATE users SET is_owner = 1, is_admin = 1 WHERE id = ?', (user_id,))

        db.save_users_backup()
        session['userId'] = user_id
        session['username'] = username
        return jsonify({'success': True, 'username': username})
    except Exception as e:
        logging.error('Register error: %s\n%s', str(e), traceback.format_exc())
        return jsonify({'success': False, 'error': 'خطأ في الإنشاء'})


def login():
    data = request.get_json() or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    fingerprint = data.get('fingerprint', '')

    if not username or not password or not fingerprint:
        return jsonify({'success': False, 'error': 'بيانات ناقصة'})

    user = db.query_one('SELECT * FROM users WHERE username = ?', (username,))
    if not user:
        return jsonify({'success': False, 'error': 'اسم المستخدم أو كلمة المرور خاطئة'})

    if db.get_setting('maintenance_mode') == '1' and not user.get('is_admin') and not user.get('is_owner'):
        return jsonify({'success': False, 'error': '🔧 الموقع تحت التطوير حالياً، يرجى المحاولة لاحقاً'})

    if not bcrypt.checkpw(password.encode('utf-8'), user['password'].encode('utf-8')):
        return jsonify({'success': False, 'error': 'اسم المستخدم أو كلمة المرور خاطئة'})

    ban = check_ban(user)
    if ban:
        return jsonify({'success': False, 'banned': True, **ban})

    existing_fp = db.query_one('SELECT * FROM fingerprints WHERE fingerprint = ?', (fingerprint,))
    if not existing_fp:
        db.execute('INSERT OR IGNORE INTO fingerprints (fingerprint, user_id) VALUES (?, ?)', (fingerprint, user['id']))
    elif existing_fp['user_id'] != user['id']:
        return jsonify({'success': False, 'error': 'هذا الجهاز مرتبط بحساب آخر'})

    session['userId'] = user['id']
    session['username'] = user['username']
    return jsonify({'success': True, 'username': user['username']})


def logout():
    session.clear()
    return jsonify({'success': True})


def require_auth(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get('userId'):
            return redirect('/login')
        user = db.query_one('SELECT * FROM users WHERE id = ?', (session['userId'],))
        if not user:
            return redirect('/login')
        ban = check_ban(user)
        if ban:
            session.clear()
            q = f"?type=perm&reason={ban.get('reason', '')}" if ban['type'] == 'perm' \
                else f"?type=temp&until={ban.get('until', '')}&reason={ban.get('reason', '')}"
            return redirect('/banned' + q)
        return f(*args, **kwargs)
    return decorated


def require_auth_api(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get('userId'):
            return jsonify({'error': 'يجب تسجيل الدخول أولاً'}), 401
        user = db.query_one('SELECT * FROM users WHERE id = ?', (session['userId'],))
        if not user:
            return jsonify({'error': 'يجب تسجيل الدخول أولاً'}), 401
        ban = check_ban(user)
        if ban:
            return jsonify({'error': 'حسابك محظور', **ban}), 403
        return f(*args, **kwargs)
    return decorated


def get_user_limit(user_id):
    user = db.query_one('SELECT upload_limit FROM users WHERE id = ?', (user_id,))
    if user and user.get('upload_limit') is not None:
        return user['upload_limit']
    return UPLOAD_LIMIT


def can_upload(user_id):
    user = db.query_one('SELECT upload_count, upload_limit FROM users WHERE id = ?', (user_id,))
    if not user:
        return False
    limit = user['upload_limit'] if user.get('upload_limit') is not None else UPLOAD_LIMIT
    return user['upload_count'] < limit


def increment_upload(user_id):
    db.execute('UPDATE users SET upload_count = upload_count + 1 WHERE id = ?', (user_id,))


def get_user_upload_count(user_id):
    user = db.query_one('SELECT upload_count FROM users WHERE id = ?', (user_id,))
    return user['upload_count'] if user else 0
