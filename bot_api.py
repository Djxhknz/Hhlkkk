import os
import re
import json
import logging
import secrets
import traceback
import subprocess
import threading
from datetime import datetime, timezone
from flask import Blueprint, request, session, jsonify, Response, stream_with_context
import db

bot_bp = Blueprint('bot', __name__, url_prefix='/bot')

_sse_clients = []
_sse_lock = threading.Lock()


def notify_bot_clients(user_id, song_name, queue):
    payload = json.dumps({
        'event': 'song_change',
        'song': song_name,
        'queue': queue,
        'timestamp': datetime.now(timezone.utc).isoformat()
    })

    with _sse_lock:
        alive = []
        for c in _sse_clients:
            if c['userId'] == user_id:
                try:
                    c['queue'].put_nowait(payload)
                    alive.append(c)
                except Exception:
                    pass
            else:
                alive.append(c)
        _sse_clients[:] = alive

    try:
        rows = db.query_all(
            'SELECT webhook_url FROM bot_tokens WHERE webhook_url IS NOT NULL AND webhook_url != "" AND user_id = ?',
            (user_id,)
        )
        import requests as req_lib
        for row in rows:
            try:
                req_lib.post(row['webhook_url'], data=payload, headers={'Content-Type': 'application/json'}, timeout=5)
            except Exception as e:
                logging.warning('Webhook failed [%s]: %s', row['webhook_url'], str(e))
    except Exception as e:
        logging.error('notify_bot_clients error: %s\n%s', str(e), traceback.format_exc())


def validate_token(token):
    if not token:
        return None
    row = db.query_one('SELECT * FROM bot_tokens WHERE token = ?', (token,))
    if row:
        db.execute("UPDATE bot_tokens SET last_used = datetime('now') WHERE token = ?", (token,))
    return row


def require_bot_token(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        token = request.args.get('token') or request.headers.get('x-bot-token')
        row = validate_token(token)
        if not row:
            return jsonify({'success': False, 'error': 'توكن غير صحيح أو مفقود. أرسل التوكن عبر ?token=... أو هيدر x-bot-token'}), 401
        request.bot_token = row
        return f(*args, **kwargs)
    return decorated


def require_user_radio(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if not request.bot_token.get('user_id'):
            return jsonify({'success': False, 'error': 'هذا التوكن غير مرتبط بأي حساب. يجب حفظ التوكن من صفحة الإذاعة الخاصة بك أولاً.'}), 400
        from app import get_user_radio
        request.radio = get_user_radio(request.bot_token['user_id'])
        return f(*args, **kwargs)
    return decorated


def clean_name(s):
    if not s:
        return None
    s = re.sub(r'^yt_temp_\d+_', '', s)
    s = re.sub(r'^\d+-', '', s)
    return s


@bot_bp.route('/connect')
@require_bot_token
@require_user_radio
def connect():
    radio = request.radio
    playlist = radio.get_playlist()
    return jsonify({
        'success': True,
        'connected': True,
        'station': 'إذاعتك الخاصة',
        'token_label': request.bot_token['label'],
        'now_playing': clean_name(radio.current_song),
        'listeners': len(radio.client_queues),
        'queue_count': len(playlist),
        'stream_url': f"{request.scheme}://{request.host}/stream/u/{request.bot_token['user_id']}"
    })


@bot_bp.route('/now-playing')
@require_bot_token
@require_user_radio
def now_playing():
    radio = request.radio
    playlist = radio.get_playlist()
    queue = [clean_name(os.path.basename(f)) for f in playlist[radio.current_index:]]
    return jsonify({
        'success': True,
        'now_playing': clean_name(radio.current_song),
        'listeners': len(radio.client_queues),
        'queue': queue,
        'queue_count': len(queue)
    })


@bot_bp.route('/queue')
@require_bot_token
@require_user_radio
def get_queue():
    radio = request.radio
    playlist = radio.get_playlist()
    all_songs = [{
        'position': i + 1,
        'name': clean_name(os.path.basename(f)),
        'is_current': os.path.basename(f) == radio.current_song
    } for i, f in enumerate(playlist)]
    return jsonify({
        'success': True,
        'total': len(all_songs),
        'current': clean_name(radio.current_song),
        'songs': all_songs
    })


@bot_bp.route('/play', methods=['POST'])
@require_bot_token
@require_user_radio
def play():
    query = (request.get_json() or {}).get('query', '').strip()
    if not query:
        return jsonify({'success': False, 'error': 'أرسل اسم الأغنية في حقل query'}), 400

    radio = request.radio
    try:
        result = subprocess.run(
            ['yt-dlp', f'ytsearch1:{query}', '--dump-json', '--no-download', '--flat-playlist'],
            capture_output=True, text=True, timeout=30
        )
        if result.returncode != 0 or not result.stdout.strip():
            return jsonify({'success': False, 'error': 'لم يتم العثور على نتائج لـ: ' + query})

        video = json.loads(result.stdout.strip().split('\n')[0])
        video_id = video.get('id', '')
        title = video.get('title', video_id)

        safe_name = re.sub(r'[^a-zA-Z0-9\u0600-\u06FF\s\-_.]', '', title).strip()[:60]
        import time
        filename = f'yt_temp_{int(time.time() * 1000)}_{safe_name}.mp3'
        temp_path = os.path.join(radio.dir, filename)

        def download():
            proc = subprocess.Popen(
                ['yt-dlp', '-x', '--audio-format', 'mp3', '--audio-quality', '5',
                 '--no-playlist', '-o', temp_path.replace('.mp3', '.%(ext)s'),
                 f'https://www.youtube.com/watch?v={video_id}'],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
            )
            proc.wait()
            if proc.returncode == 0 and os.path.exists(temp_path):
                radio.download_queue.append({'filename': filename, 'temp_path': temp_path})

        threading.Thread(target=download, daemon=True).start()

        pos = len(radio.get_playlist()) + len(radio.download_queue) + 1
        duration = video.get('duration_string') or str(video.get('duration', ''))
        return jsonify({
            'success': True,
            'message': f'✅ تمت إضافة "{title}" إلى الطابور',
            'song': {'title': title, 'duration': duration, 'youtube_id': video_id, 'filename': filename},
            'queue_position': pos,
            'queue_count': pos
        })
    except Exception as e:
        return jsonify({'success': False, 'error': 'فشل البحث: ' + str(e)}), 500


@bot_bp.route('/skip', methods=['POST'])
@require_bot_token
@require_user_radio
def skip():
    radio = request.radio
    if not radio.ffmpeg_proc:
        return jsonify({'success': False, 'error': 'لا توجد أغنية تعمل حالياً'})
    skipped = clean_name(radio.current_song) or 'غير معروفة'
    try:
        radio.ffmpeg_proc.kill()
        return jsonify({'success': True, 'message': f'⏭ تم تخطي "{skipped}"'})
    except Exception as e:
        return jsonify({'success': False, 'error': 'فشل التخطي: ' + str(e)}), 500


@bot_bp.route('/events')
@require_bot_token
@require_user_radio
def events():
    import queue as q_module
    radio = request.radio
    client_q = q_module.Queue()

    initial = json.dumps({
        'event': 'connected',
        'now_playing': clean_name(radio.current_song),
        'queue': [clean_name(os.path.basename(f)) for f in radio.get_playlist()[radio.current_index:]],
        'timestamp': datetime.now(timezone.utc).isoformat()
    })

    with _sse_lock:
        _sse_clients.append({'res': None, 'userId': request.bot_token['user_id'], 'queue': client_q})

    def generate():
        yield f'data: {initial}\n\n'
        import time
        last_ping = time.time()
        try:
            while True:
                try:
                    payload = client_q.get(timeout=30)
                    yield f'data: {payload}\n\n'
                except q_module.Empty:
                    yield ': ping\n\n'
        except GeneratorExit:
            pass
        finally:
            with _sse_lock:
                _sse_clients[:] = [c for c in _sse_clients if c['queue'] is not client_q]

    return Response(stream_with_context(generate()), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'Connection': 'keep-alive'})


@bot_bp.route('/my-token')
def my_token():
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'}), 401
    row = db.query_one('SELECT token, label FROM bot_tokens WHERE user_id = ?', (session['userId'],))
    if not row:
        return jsonify({'success': True, 'token': None})
    return jsonify({'success': True, 'token': row['token'], 'label': row['label']})


@bot_bp.route('/set-token', methods=['POST'])
def set_token():
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'}), 401
    user_id = session['userId']
    token = (request.get_json() or {}).get('token', '').strip()
    if not token:
        return jsonify({'success': False, 'error': 'أدخل التوكن أولاً'}), 400
    if len(token) < 6:
        return jsonify({'success': False, 'error': 'التوكن قصير جداً (6 أحرف على الأقل)'}), 400

    conflict = db.query_one('SELECT user_id FROM bot_tokens WHERE token = ? AND user_id != ?', (token, user_id))
    if conflict:
        return jsonify({'success': False, 'error': 'هذا التوكن مستخدم من قِبل شخص آخر، اختر توكناً مختلفاً'}), 409

    existing = db.query_one('SELECT id FROM bot_tokens WHERE user_id = ?', (user_id,))
    if existing:
        db.execute('UPDATE bot_tokens SET token = ? WHERE user_id = ?', (token, user_id))
    else:
        label = 'بوت ' + (session.get('username') or '')
        db.execute('INSERT INTO bot_tokens (token, label, user_id) VALUES (?, ?, ?)', (token, label, user_id))
    return jsonify({'success': True, 'message': '✅ تم حفظ توكن البوت', 'token': token})


@bot_bp.route('/my-token', methods=['DELETE'])
def delete_my_token():
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'}), 401
    db.execute('DELETE FROM bot_tokens WHERE user_id = ?', (session['userId'],))
    return jsonify({'success': True, 'message': 'تم حذف التوكن'})


@bot_bp.route('/token')
def list_tokens():
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'}), 401
    user = db.query_one('SELECT is_admin, is_owner FROM users WHERE id = ?', (session['userId'],))
    if not user or (not user['is_admin'] and not user['is_owner']):
        return jsonify({'success': False, 'error': 'للأدمن والمالك فقط'}), 403
    tokens = db.query_all('SELECT id, token, label, webhook_url, created_at, last_used FROM bot_tokens ORDER BY id DESC')
    return jsonify({'success': True, 'tokens': tokens})


@bot_bp.route('/token/<int:token_id>/webhook', methods=['POST'])
def set_webhook(token_id):
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'}), 401
    user = db.query_one('SELECT is_admin, is_owner FROM users WHERE id = ?', (session['userId'],))
    if not user or (not user['is_admin'] and not user['is_owner']):
        return jsonify({'success': False, 'error': 'للأدمن والمالك فقط'}), 403
    webhook_url = (request.get_json() or {}).get('webhook_url', '').strip()
    if webhook_url and not re.match(r'^https?://.+', webhook_url):
        return jsonify({'success': False, 'error': 'الرابط غير صحيح'}), 400
    db.execute('UPDATE bot_tokens SET webhook_url = ? WHERE id = ?', (webhook_url or None, token_id))
    msg = '✅ تم تعيين رابط الـ Webhook' if webhook_url else '✅ تم حذف رابط الـ Webhook'
    return jsonify({'success': True, 'message': msg, 'webhook_url': webhook_url or None})


@bot_bp.route('/token/generate', methods=['POST'])
def generate_token():
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'}), 401
    user = db.query_one('SELECT is_admin, is_owner FROM users WHERE id = ?', (session['userId'],))
    if not user or (not user['is_admin'] and not user['is_owner']):
        return jsonify({'success': False, 'error': 'للأدمن والمالك فقط'}), 403
    label = ((request.get_json() or {}).get('label') or 'البوت الرئيسي')[:50]
    token = 'BOT-' + secrets.token_hex(24).upper()
    db.execute('INSERT INTO bot_tokens (token, label) VALUES (?, ?)', (token, label))
    return jsonify({
        'success': True, 'message': 'تم إنشاء التوكن بنجاح', 'token': token, 'label': label,
        'bot_url': f"{request.scheme}://{request.host}/bot/connect?token={token}"
    })


@bot_bp.route('/token/<int:token_id>', methods=['DELETE'])
def delete_token(token_id):
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'}), 401
    user = db.query_one('SELECT is_admin, is_owner FROM users WHERE id = ?', (session['userId'],))
    if not user or (not user['is_admin'] and not user['is_owner']):
        return jsonify({'success': False, 'error': 'للأدمن والمالك فقط'}), 403
    db.execute('DELETE FROM bot_tokens WHERE id = ?', (token_id,))
    return jsonify({'success': True, 'message': 'تم حذف التوكن'})
