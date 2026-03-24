import os
import re
import sys
import json
import time
import queue
import logging
import warnings
import threading
import subprocess
import traceback
from logging.handlers import RotatingFileHandler
from urllib.parse import unquote

from flask import Flask, request, session, redirect, jsonify, send_file, Response, stream_with_context
from werkzeug.utils import secure_filename

import db
from auth import (register, login, logout, require_auth, require_auth_api,
                  get_user_limit)
from bot_api import bot_bp, notify_bot_clients

app = Flask(__name__, static_folder='static', static_url_path='/static')
app.secret_key = 'radio_secret_2024_xyz'
app.config['SESSION_COOKIE_MAX_AGE'] = 7 * 24 * 60 * 60
app.config['PERMANENT_SESSION_LIFETIME'] = 7 * 24 * 60 * 60

BASE_DIR = os.path.dirname(__file__)
UPLOADS_DIR = os.path.join(BASE_DIR, 'uploads')
os.makedirs(UPLOADS_DIR, exist_ok=True)

# ─── Error Logging ─────────────────────────────────────────────
LOG_PATH = os.path.join(BASE_DIR, 'errors.txt')

_fmt = logging.Formatter(
    '[%(asctime)s] %(levelname)s — %(message)s', datefmt='%Y-%m-%d %H:%M:%S'
)
_file_handler = RotatingFileHandler(LOG_PATH, maxBytes=2_000_000, backupCount=5, encoding='utf-8')
_file_handler.setLevel(logging.WARNING)
_file_handler.setFormatter(_fmt)

_root_logger = logging.getLogger()
_root_logger.setLevel(logging.WARNING)
_root_logger.addHandler(_file_handler)

app.logger.setLevel(logging.WARNING)
app.logger.addHandler(_file_handler)
logging.getLogger('werkzeug').addHandler(_file_handler)

logging.captureWarnings(True)


def _log_exception(exc_type, exc_value, exc_tb):
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc_value, exc_tb)
        return
    logging.error(
        'Uncaught exception:\n%s',
        ''.join(traceback.format_exception(exc_type, exc_value, exc_tb))
    )


sys.excepthook = _log_exception


def _thread_excepthook(args):
    if args.exc_type and issubclass(args.exc_type, SystemExit):
        return
    logging.error(
        'Uncaught exception in thread [%s]:\n%s',
        getattr(args.thread, 'name', '?'),
        ''.join(traceback.format_exception(args.exc_type, args.exc_value, args.exc_tb))
    )


threading.excepthook = _thread_excepthook

AUDIO_EXTS = re.compile(r'\.(mp3|wav|ogg|flac|aac|m4a)$', re.IGNORECASE)

download_progress = {}
_progress_lock = threading.Lock()
_PROGRESS_RE = re.compile(r'\[download\]\s+([\d.]+)%.*?at\s+([\d.]+\s*\S+/s).*?ETA\s+(\S+)')


# ─── Per-User Radio ────────────────────────────────────────────
class UserRadio:
    def __init__(self, user_id):
        self.user_id = user_id
        self.dir = get_user_dir(user_id)
        self.client_queues = []
        self._clients_lock = threading.Lock()
        self.ffmpeg_proc = None
        self.current_index = 0
        self.current_song = None
        self.song_duration = 0
        self.song_start_time = 0
        self.download_queue = []
        os.makedirs(self.dir, exist_ok=True)

    def get_playlist(self):
        if not os.path.exists(self.dir):
            return []
        files = sorted(f for f in os.listdir(self.dir) if AUDIO_EXTS.search(f))
        return [os.path.join(self.dir, f) for f in files]

    def add_client(self, q):
        with self._clients_lock:
            self.client_queues.append(q)

    def remove_client(self, q):
        with self._clients_lock:
            self.client_queues = [c for c in self.client_queues if c is not q]

    def broadcast(self, chunk):
        with self._clients_lock:
            for q in self.client_queues:
                try:
                    q.put_nowait(chunk)
                except Exception:
                    pass

    def _play_current(self):
        if self.download_queue:
            item = self.download_queue.pop(0)
            dest = os.path.join(self.dir, item['filename'])
            if os.path.exists(item['temp_path']):
                try:
                    os.rename(item['temp_path'], dest)
                except Exception:
                    pass
            playlist = self.get_playlist()
            try:
                idx = [os.path.basename(f) for f in playlist].index(item['filename'])
                self.current_index = idx
            except ValueError:
                pass

        playlist = self.get_playlist()
        if not playlist:
            time.sleep(3)
            return

        if self.current_index >= len(playlist):
            self.current_index = 0

        song = playlist[self.current_index]
        self.current_song = os.path.basename(song)
        was_temp = self.current_song.startswith('yt_temp_')
        self.current_index += 1

        try:
            probe = subprocess.run(
                ['ffprobe', '-v', 'quiet', '-print_format', 'json', '-show_format', song],
                capture_output=True, text=True, timeout=10
            )
            probe_data = json.loads(probe.stdout)
            self.song_duration = float(probe_data.get('format', {}).get('duration', 0))
        except Exception:
            self.song_duration = 0
        self.song_start_time = time.time()

        clean_current = re.sub(r'^yt_temp_\d+_', '', self.current_song)
        clean_current = re.sub(r'^\d+-', '', clean_current)
        upcoming = []
        for f in playlist[self.current_index:]:
            name = os.path.basename(f)
            name = re.sub(r'^yt_temp_\d+_', '', name)
            name = re.sub(r'^\d+-', '', name)
            upcoming.append(name)

        notify_bot_clients(self.user_id, clean_current, upcoming)

        if self.ffmpeg_proc:
            try:
                self.ffmpeg_proc.kill()
            except Exception:
                pass

        try:
            proc = subprocess.Popen(
                ['ffmpeg', '-re', '-i', song, '-vn', '-f', 'mp3',
                 '-ar', '44100', '-ac', '2', '-b:a', '128k', '-loglevel', 'quiet', 'pipe:1'],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL
            )
            self.ffmpeg_proc = proc

            while True:
                chunk = proc.stdout.read(4096)
                if not chunk:
                    break
                self.broadcast(chunk)

            proc.wait()
            self.ffmpeg_proc = None

            if was_temp and os.path.exists(song):
                try:
                    os.unlink(song)
                    if self.current_index > 0:
                        self.current_index -= 1
                except Exception:
                    pass

        except Exception as e:
            logging.error('Radio error [user=%s]: %s\n%s', self.user_id, str(e), traceback.format_exc())
            self.ffmpeg_proc = None
            time.sleep(1)

    def _radio_loop(self):
        while True:
            try:
                self._play_current()
            except Exception as e:
                logging.error('Radio loop crash [user=%s]: %s\n%s', self.user_id, str(e), traceback.format_exc())
                time.sleep(2)

    def start(self):
        t = threading.Thread(target=self._radio_loop, daemon=True)
        t.start()


user_radios = {}
_radios_lock = threading.Lock()

_user_dir_cache = {}

def get_user_dir(user_id):
    uid = int(user_id)
    if uid in _user_dir_cache:
        return _user_dir_cache[uid]
    row = db.query_one('SELECT username FROM users WHERE id = ?', (uid,))
    username = row['username'] if row else str(uid)
    path = os.path.join(UPLOADS_DIR, username)
    _user_dir_cache[uid] = path
    return path


def count_user_songs(user_id):
    user_dir = get_user_dir(user_id)
    if not os.path.exists(user_dir):
        return 0
    return sum(1 for f in os.listdir(user_dir)
               if AUDIO_EXTS.search(f) and not f.startswith('yt_temp_'))


def get_user_radio(user_id):
    uid = int(user_id)
    with _radios_lock:
        if uid not in user_radios:
            radio = UserRadio(uid)
            user_radios[uid] = radio
            radio.start()
        return user_radios[uid]


# ─── Register Blueprint ────────────────────────────────────────
app.register_blueprint(bot_bp)


# ─── Error Handlers ───────────────────────────────────────────
@app.errorhandler(400)
def bad_request(e):
    app.logger.warning('400 Bad Request: %s — %s %s', str(e), request.method, request.path)
    return jsonify({'error': 'طلب غير صحيح'}), 400


@app.errorhandler(403)
def forbidden(e):
    app.logger.warning('403 Forbidden: %s — %s %s', str(e), request.method, request.path)
    return jsonify({'error': 'غير مصرح'}), 403


@app.errorhandler(404)
def not_found(e):
    app.logger.warning('404 Not Found: %s %s', request.method, request.path)
    return jsonify({'error': 'الصفحة غير موجودة'}), 404


@app.errorhandler(500)
def internal_error(e):
    app.logger.error('500 Error: %s\n%s', str(e), traceback.format_exc())
    return jsonify({'error': 'خطأ داخلي في الخادم'}), 500


@app.errorhandler(Exception)
def unhandled_exception(e):
    app.logger.error('Unhandled Exception [%s %s]: %s\n%s',
                     request.method, request.path, str(e), traceback.format_exc())
    return jsonify({'error': 'خطأ غير متوقع'}), 500


@app.after_request
def log_response_errors(response):
    if response.status_code >= 500:
        app.logger.error('HTTP %s — %s %s', response.status_code, request.method, request.path)
    elif response.status_code >= 400:
        app.logger.warning('HTTP %s — %s %s', response.status_code, request.method, request.path)
    return response


# ─── Static / SEO ─────────────────────────────────────────────
@app.route('/favicon.ico')
def favicon():
    return send_file(os.path.join(BASE_DIR, 'static', 'favicon.svg'), mimetype='image/svg+xml')


@app.route('/favicon.svg')
def favicon_svg():
    return send_file(os.path.join(BASE_DIR, 'static', 'favicon.svg'), mimetype='image/svg+xml')


@app.route('/robots.txt')
def robots():
    return Response('User-agent: *\nAllow: /\nSitemap: /sitemap.xml\n', mimetype='text/plain')


@app.route('/sitemap.xml')
def sitemap():
    host = request.host_url.rstrip('/')
    xml = f'''<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>{host}/</loc><priority>1.0</priority></url>
  <url><loc>{host}/login</loc><priority>0.8</priority></url>
</urlset>'''
    return Response(xml, mimetype='application/xml')


# ─── Session ──────────────────────────────────────────────────
@app.before_request
def make_session_permanent():
    session.permanent = True


# ─── Pages ────────────────────────────────────────────────────
@app.route('/login')
def login_page():
    return send_file('login.html')


@app.route('/banned')
def banned_page():
    return send_file('banned.html')


@app.route('/')
def index():
    if not session.get('userId'):
        return redirect('/login')
    return send_file('index.html')


@app.route('/admin')
def admin_page():
    if not session.get('userId'):
        return redirect('/login')
    user = db.query_one('SELECT is_admin FROM users WHERE id = ?', (session['userId'],))
    if not user or user['is_admin'] != 1:
        return 'غير مصرح', 403
    return send_file('admin.html')


# ─── Auth routes ──────────────────────────────────────────────
@app.route('/auth/register', methods=['POST'])
def auth_register():
    return register()


@app.route('/auth/login', methods=['POST'])
def auth_login():
    return login()


@app.route('/auth/logout', methods=['POST'])
def auth_logout():
    return logout()


@app.route('/auth/me')
def auth_me():
    if session.get('userId'):
        user_id = session['userId']
        count = count_user_songs(user_id)
        limit = get_user_limit(user_id)
        user = db.query_one('SELECT is_admin, is_owner FROM users WHERE id = ?', (user_id,))
        is_admin = bool(user and user['is_admin'] == 1)
        is_owner = bool(user and user['is_owner'] == 1)
        return jsonify({
            'loggedIn': True,
            'userId': user_id,
            'username': session.get('username'),
            'uploadCount': count,
            'uploadLimit': limit,
            'isAdmin': is_admin,
            'isOwner': is_owner
        })
    return jsonify({'loggedIn': False})


# ─── Combined page init (1 request instead of 3) ──────────────
@app.route('/api/page-init')
def page_init():
    user_id = session.get('userId')
    if not user_id:
        return jsonify({'loggedIn': False})

    count = count_user_songs(user_id)
    limit = get_user_limit(user_id)
    user = db.query_one('SELECT is_admin, is_owner, username FROM users WHERE id = ?', (user_id,))
    is_admin = bool(user and user['is_admin'] == 1)
    is_owner = bool(user and user['is_owner'] == 1)

    radio = get_user_radio(user_id)
    song = radio.current_song
    clean_song = None
    if song:
        clean_song = re.sub(r'^yt_temp_\d+_', '', song)
        clean_song = re.sub(r'^\d+-', '', clean_song)

    songs_raw = [os.path.basename(f) for f in radio.get_playlist()]

    bot_row = db.query_one('SELECT token FROM bot_tokens WHERE user_id = ?', (user_id,))
    bot_token = bot_row['token'] if bot_row else None

    return jsonify({
        'loggedIn': True,
        'userId': user_id,
        'username': session.get('username'),
        'uploadCount': count,
        'uploadLimit': limit,
        'isAdmin': is_admin,
        'isOwner': is_owner,
        'nowPlaying': {
            'song': clean_song,
            'isTemp': bool(song and song.startswith('yt_temp_')),
            'listeners': len(radio.client_queues)
        },
        'playlist': {
            'songs': songs_raw,
            'current': radio.current_song
        },
        'botToken': bot_token
    })


# ─── Stream (session user) ────────────────────────────────────
@app.route('/stream')
def stream_self():
    user_id = session.get('userId')
    if not user_id:
        return 'يجب تسجيل الدخول', 401
    return _stream_response(get_user_radio(user_id))


# ─── Stream (public, by userId) ───────────────────────────────
@app.route('/stream/u/<int:uid>')
def stream_public(uid):
    if not uid:
        return 'معرف غير صحيح', 400
    return _stream_response(get_user_radio(uid))


def _stream_response(radio):
    client_q = queue.Queue(maxsize=200)
    radio.add_client(client_q)

    def generate():
        try:
            while True:
                try:
                    chunk = client_q.get(timeout=10)
                    if chunk:
                        yield chunk
                except queue.Empty:
                    pass
        except GeneratorExit:
            pass
        finally:
            radio.remove_client(client_q)

    return Response(
        stream_with_context(generate()),
        mimetype='audio/mpeg',
        headers={
            'Cache-Control': 'no-cache',
            'X-Accel-Buffering': 'no'
        }
    )


# ─── Now Playing ──────────────────────────────────────────────
@app.route('/now-playing')
def now_playing():
    user_id = session.get('userId')
    if not user_id:
        return jsonify({'song': None, 'listeners': 0})
    radio = get_user_radio(user_id)
    song = radio.current_song
    clean = None
    if song:
        clean = re.sub(r'^yt_temp_\d+_', '', song)
        clean = re.sub(r'^\d+-', '', clean)
    return jsonify({
        'song': clean,
        'isTemp': bool(song and song.startswith('yt_temp_')),
        'listeners': len(radio.client_queues)
    })


# ─── Playlist ─────────────────────────────────────────────────
@app.route('/playlist')
def playlist():
    user_id = session.get('userId')
    if not user_id:
        return jsonify({'songs': [], 'current': None})
    radio = get_user_radio(user_id)
    songs = [os.path.basename(f) for f in radio.get_playlist()]
    return jsonify({'songs': songs, 'current': radio.current_song})


# ─── Upload ───────────────────────────────────────────────────
@app.route('/upload', methods=['POST'])
@require_auth
def upload():
    user_id = session['userId']
    if 'song' not in request.files:
        return jsonify({'success': False, 'error': 'لا يوجد ملف صوتي'})

    file = request.files['song']
    if not file.mimetype.startswith('audio/'):
        return jsonify({'success': False, 'error': 'الملف ليس صوتياً'})

    limit = get_user_limit(user_id)
    current_count = count_user_songs(user_id)
    if current_count >= limit:
        return jsonify({'success': False, 'error': f'وصلت للحد الأقصى ({limit} أغاني)'})

    user_dir = get_user_dir(user_id)
    os.makedirs(user_dir, exist_ok=True)

    original_name = file.filename or 'upload'
    filename = str(int(time.time() * 1000)) + '-' + original_name
    file.save(os.path.join(user_dir, filename))

    get_user_radio(user_id)

    return jsonify({
        'success': True,
        'uploadCount': count_user_songs(user_id),
        'uploadLimit': limit
    })


# ─── Delete Song ──────────────────────────────────────────────
@app.route('/song/<path:name>', methods=['DELETE'])
@require_auth
def delete_song(name):
    radio = get_user_radio(session['userId'])
    fp = os.path.join(radio.dir, unquote(name))
    if os.path.exists(fp):
        os.unlink(fp)
        return jsonify({'success': True})
    return jsonify({'success': False})


# ─── YouTube Search ───────────────────────────────────────────
@app.route('/yt-search')
@require_auth
def yt_search():
    q = request.args.get('q', '').strip()
    if not q:
        return jsonify([])
    try:
        result = subprocess.run(
            ['yt-dlp', f'ytsearch8:{q}', '--dump-json', '--no-download', '--flat-playlist'],
            capture_output=True, text=True, timeout=30
        )
        videos = []
        for line in result.stdout.strip().split('\n'):
            if not line.strip():
                continue
            try:
                v = json.loads(line)
                dur = v.get('duration_string') or (str(v.get('duration', '')) if v.get('duration') else '')
                videos.append({
                    'id': v.get('id', ''),
                    'title': v.get('title', ''),
                    'duration': dur,
                    'thumbnail': (v.get('thumbnails') or [{}])[-1].get('url', '') if v.get('thumbnails') else ''
                })
            except Exception:
                continue
        return jsonify(videos)
    except Exception:
        return jsonify([])


# ─── YouTube Add ──────────────────────────────────────────────
@app.route('/yt-add', methods=['POST'])
@require_auth
def yt_add():
    data = request.get_json() or {}
    video_id = data.get('id', '')
    title = data.get('title', '')
    if not video_id:
        return jsonify({'success': False})

    radio = get_user_radio(session['userId'])
    safe_name = re.sub(r'[^a-zA-Z0-9\u0600-\u06FF\s\-_.]', '', title or video_id).strip()[:60]
    filename = f'yt_temp_{int(time.time() * 1000)}_{safe_name}.mp3'
    temp_path = os.path.join(radio.dir, filename)

    with _progress_lock:
        download_progress[filename] = {'percent': 0, 'speed': '', 'eta': '', 'done': False, 'error': False}

    def download():
        try:
            proc = subprocess.Popen(
                ['yt-dlp', '-x', '--audio-format', 'mp3', '--audio-quality', '5',
                 '--no-playlist', '--newline', '--progress',
                 '--extractor-args', 'youtube:player_client=ios',
                 '-o', temp_path.replace('.mp3', '.%(ext)s'),
                 f'https://www.youtube.com/watch?v={video_id}'],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, bufsize=1
            )
            for line in proc.stdout:
                line = line.strip()
                m = _PROGRESS_RE.search(line)
                if m:
                    with _progress_lock:
                        download_progress[filename] = {
                            'percent': float(m.group(1)),
                            'speed': m.group(2).strip(),
                            'eta': m.group(3).strip(),
                            'done': False,
                            'error': False
                        }
            proc.wait()
            if proc.returncode == 0 and os.path.exists(temp_path):
                with _progress_lock:
                    download_progress[filename] = {'percent': 100, 'speed': '', 'eta': '00:00', 'done': True, 'error': False}
                radio.download_queue.append({'filename': filename, 'temp_path': temp_path})
            else:
                with _progress_lock:
                    download_progress[filename] = {'percent': 0, 'speed': '', 'eta': '', 'done': False, 'error': True}
        except Exception:
            with _progress_lock:
                download_progress[filename] = {'percent': 0, 'speed': '', 'eta': '', 'done': False, 'error': True}

    threading.Thread(target=download, daemon=True).start()
    return jsonify({'success': True, 'filename': filename})


# ─── YouTube Progress ─────────────────────────────────────────
@app.route('/yt-progress/<path:filename>')
@require_auth
def yt_progress(filename):
    fname = unquote(filename)
    with _progress_lock:
        prog = download_progress.get(fname, {'percent': 0, 'speed': '', 'eta': '', 'done': False, 'error': False})
    return jsonify(prog)


# ─── YouTube Status ───────────────────────────────────────────
@app.route('/yt-status/<path:filename>')
@require_auth
def yt_status(filename):
    radio = get_user_radio(session['userId'])
    fname = unquote(filename)
    fp = os.path.join(radio.dir, fname)
    in_queue = any(d['filename'] == fname for d in radio.download_queue)
    return jsonify({'ready': os.path.exists(fp) or in_queue, 'inQueue': in_queue})


# ─── Admin Setup ──────────────────────────────────────────────
@app.route('/admin/setup', methods=['POST'])
def admin_setup():
    if not session.get('userId'):
        return jsonify({'success': False, 'error': 'يجب تسجيل الدخول'})
    admin_exists = db.query_one('SELECT id FROM users WHERE is_admin = 1')
    if admin_exists:
        return jsonify({'success': False, 'error': 'يوجد أدمن بالفعل'})
    db.execute('UPDATE users SET is_admin = 1 WHERE id = ?', (session['userId'],))
    return jsonify({'success': True})


def require_admin(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get('userId'):
            return redirect('/login')
        user = db.query_one('SELECT is_admin FROM users WHERE id = ?', (session['userId'],))
        if not user or user['is_admin'] != 1:
            return 'غير مصرح', 403
        return f(*args, **kwargs)
    return decorated


@app.route('/admin/stats')
@require_admin
def admin_stats():
    total_users = db.query_one("SELECT COUNT(*) as c FROM users")['c']
    banned_users = db.query_one("SELECT COUNT(*) as c FROM users WHERE ban_type IS NOT NULL AND ban_type != ''")['c']

    total_listeners = 0
    total_songs = 0
    active_broadcasts = 0

    if os.path.exists(UPLOADS_DIR):
        for entry in os.listdir(UPLOADS_DIR):
            entry_path = os.path.join(UPLOADS_DIR, entry)
            if not os.path.isdir(entry_path):
                continue
            files = [f for f in os.listdir(entry_path) if AUDIO_EXTS.search(f)]
            total_songs += len(files)
            if files:
                user_row = db.query_one('SELECT id FROM users WHERE username = ?', (entry,))
                if user_row:
                    radio = get_user_radio(user_row['id'])
                    total_listeners += len(radio.client_queues)
                    if radio.current_song:
                        active_broadcasts += 1

    return jsonify({
        'totalUsers': total_users,
        'bannedUsers': banned_users,
        'listeners': total_listeners,
        'activeBroadcasts': active_broadcasts,
        'totalSongs': total_songs,
        'maintenanceMode': db.get_setting('maintenance_mode') == '1'
    })


@app.route('/admin/maintenance', methods=['POST'])
@require_admin
def toggle_maintenance():
    current = db.get_setting('maintenance_mode', '0')
    new_val = '0' if current == '1' else '1'
    db.set_setting('maintenance_mode', new_val)
    state = 'مفعّل' if new_val == '1' else 'معطّل'
    return jsonify({'success': True, 'maintenance': new_val == '1', 'message': f'وضع الصيانة {state}'})


@app.route('/admin/users')
@require_admin
def admin_users():
    users = db.query_all(
        'SELECT id, username, upload_limit, ban_type, ban_reason, ban_until, '
        'is_admin, is_owner, ip, created_at FROM users ORDER BY is_owner DESC, is_admin DESC, created_at DESC'
    )
    result = []
    for u in users:
        row = dict(u)
        row['upload_count'] = count_user_songs(u['id'])
        result.append(row)
    return jsonify(result)


@app.route('/admin/ban/<int:target_id>', methods=['POST'])
@require_admin
def admin_ban(target_id):
    data = request.get_json() or {}
    ban_type = data.get('type', '')
    reason = data.get('reason', '')
    days = data.get('days', 1)

    me = db.query_one('SELECT is_owner, is_admin FROM users WHERE id = ?', (session['userId'],))
    target = db.query_one('SELECT is_admin, is_owner FROM users WHERE id = ?', (target_id,))
    if not target:
        return jsonify({'success': False, 'error': 'المستخدم غير موجود'})
    if target['is_owner']:
        return jsonify({'success': False, 'error': 'لا يمكن حظر المالك'})
    if target_id == session['userId']:
        return jsonify({'success': False, 'error': 'لا يمكن حظر نفسك'})
    if target['is_admin'] and not me['is_owner']:
        return jsonify({'success': False, 'error': 'فقط المالك يمكنه حظر الأدمن'})

    if ban_type == 'perm':
        db.execute("UPDATE users SET ban_type='perm', ban_reason=?, ban_until=NULL WHERE id=?", (reason, target_id))
    elif ban_type == 'temp':
        from datetime import datetime, timezone, timedelta
        until = (datetime.now(timezone.utc) + timedelta(days=int(days or 1))).isoformat()
        db.execute("UPDATE users SET ban_type='temp', ban_reason=?, ban_until=? WHERE id=?", (reason, until, target_id))
    else:
        return jsonify({'success': False, 'error': 'نوع حظر غير صحيح'})
    db.save_users_backup()
    return jsonify({'success': True})


@app.route('/admin/unban/<int:target_id>', methods=['POST'])
@require_admin
def admin_unban(target_id):
    db.execute('UPDATE users SET ban_type=NULL, ban_reason=NULL, ban_until=NULL WHERE id=?', (target_id,))
    db.save_users_backup()
    return jsonify({'success': True})


@app.route('/admin/set-limit/<int:target_id>', methods=['POST'])
@require_admin
def admin_set_limit(target_id):
    data = request.get_json() or {}
    try:
        val = int(data.get('limit', -1))
    except (ValueError, TypeError):
        return jsonify({'success': False, 'error': 'قيمة غير صحيحة'})
    if val < 0:
        return jsonify({'success': False, 'error': 'قيمة غير صحيحة'})
    db.execute('UPDATE users SET upload_limit=? WHERE id=?', (val, target_id))
    return jsonify({'success': True})


@app.route('/admin/user/<int:target_id>', methods=['DELETE'])
@require_admin
def admin_delete_user(target_id):
    me = db.query_one('SELECT is_owner FROM users WHERE id = ?', (session['userId'],))
    target = db.query_one('SELECT is_admin, is_owner FROM users WHERE id = ?', (target_id,))
    if not target:
        return jsonify({'success': False, 'error': 'المستخدم غير موجود'})
    if target['is_owner']:
        return jsonify({'success': False, 'error': 'لا يمكن حذف حساب المالك'})
    if target_id == session['userId']:
        return jsonify({'success': False, 'error': 'لا يمكن حذف حسابك الخاص'})
    if target['is_admin'] and not me['is_owner']:
        return jsonify({'success': False, 'error': 'فقط المالك يمكنه حذف الأدمن'})
    db.execute('DELETE FROM fingerprints WHERE user_id=?', (target_id,))
    db.execute('DELETE FROM users WHERE id=?', (target_id,))
    db.save_users_backup()
    return jsonify({'success': True})


@app.route('/admin/promote/<int:target_id>', methods=['POST'])
@require_admin
def admin_promote(target_id):
    target = db.query_one('SELECT is_owner FROM users WHERE id = ?', (target_id,))
    if not target:
        return jsonify({'success': False, 'error': 'المستخدم غير موجود'})
    db.execute('UPDATE users SET is_admin=1 WHERE id=?', (target_id,))
    db.save_users_backup()
    return jsonify({'success': True})


@app.route('/admin/demote/<int:target_id>', methods=['POST'])
@require_admin
def admin_demote(target_id):
    me = db.query_one('SELECT is_owner FROM users WHERE id = ?', (session['userId'],))
    if not me or not me['is_owner']:
        return jsonify({'success': False, 'error': 'فقط المالك يمكنه تخفيض الأدمن'})
    target = db.query_one('SELECT is_owner FROM users WHERE id = ?', (target_id,))
    if not target:
        return jsonify({'success': False, 'error': 'المستخدم غير موجود'})
    if target['is_owner']:
        return jsonify({'success': False, 'error': 'لا يمكن تخفيض المالك'})
    db.execute('UPDATE users SET is_admin=0 WHERE id=?', (target_id,))
    db.save_users_backup()
    return jsonify({'success': True})


@app.route('/admin/user/<int:target_id>/password')
@require_admin
def admin_user_password(target_id):
    target = db.query_one('SELECT is_owner, is_admin, plain_password FROM users WHERE id = ?', (target_id,))
    if not target:
        return jsonify({'success': False, 'error': 'المستخدم غير موجود'})
    if target['is_owner']:
        return jsonify({'success': False, 'error': 'لا يمكن الاطلاع على كلمة مرور المالك'})
    me = db.query_one('SELECT is_owner FROM users WHERE id = ?', (session['userId'],))
    if target['is_admin'] and not me['is_owner']:
        return jsonify({'success': False, 'error': 'فقط المالك يمكنه رؤية كلمة مرور الأدمن'})
    return jsonify({'success': True, 'password': target['plain_password'] or '(غير محفوظة — حساب قديم)'})


@app.route('/admin/songs')
@require_admin
def admin_songs():
    songs = []
    if os.path.exists(UPLOADS_DIR):
        for entry in sorted(os.listdir(UPLOADS_DIR)):
            entry_path = os.path.join(UPLOADS_DIR, entry)
            try:
                uid = int(entry)
            except ValueError:
                continue
            if not os.path.isdir(entry_path):
                continue
            files = [f for f in os.listdir(entry_path) if AUDIO_EXTS.search(f)]
            if not files:
                continue
            radio = get_user_radio(uid)
            user = db.query_one('SELECT username FROM users WHERE id = ?', (uid,))
            for f in sorted(files):
                is_current = bool(radio.current_song == f)
                song_entry = {
                    'userId': uid,
                    'username': user['username'] if user else str(uid),
                    'name': f,
                    'isCurrent': is_current,
                    'duration': 0,
                    'elapsed': 0
                }
                if is_current:
                    song_entry['duration'] = radio.song_duration
                    song_entry['elapsed'] = time.time() - radio.song_start_time if radio.song_start_time else 0
                songs.append(song_entry)
    songs.sort(key=lambda s: (not s['isCurrent'], s['username'], s['name']))
    return jsonify({'songs': songs})


@app.route('/admin/song/<int:uid>/<path:name>', methods=['DELETE'])
@require_admin
def admin_delete_song(uid, name):
    fp = os.path.join(UPLOADS_DIR, str(uid), unquote(name))
    if os.path.exists(fp):
        os.unlink(fp)
        return jsonify({'success': True})
    return jsonify({'success': False, 'error': 'الملف غير موجود'})


def _start_all_radios():
    if not os.path.exists(UPLOADS_DIR):
        return
    for entry in os.listdir(UPLOADS_DIR):
        entry_path = os.path.join(UPLOADS_DIR, entry)
        try:
            uid = int(entry)
        except ValueError:
            continue
        if not os.path.isdir(entry_path):
            continue
        if any(AUDIO_EXTS.search(f) for f in os.listdir(entry_path)):
            get_user_radio(uid)

_start_all_radios()

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, threaded=True)
