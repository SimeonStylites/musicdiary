import sys
import time
import traceback
from pathlib import Path
from datetime import datetime, timedelta
import json
import psycopg2
import spotipy
from spotipy.oauth2 import SpotifyOAuth
from spotipy.exceptions import SpotifyException
from dotenv import load_dotenv
import os

from db import get_connection, get_or_create_artist, get_or_create_album, event_exists, insert_event

load_dotenv()

DATA_FOLDER = "my_spotify_data_3/Spotify Extended Streaming History"
LOG_FILE = "pipeline.log"


def log(message):
    """Дублирует print в лог-файл с временной меткой."""
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {message}\n")


def _init_logging():
    """Переводит stdout в UTF-8 и пишет каждое сообщение ещё и в лог-файл."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

    console_print = print

    def _print(*args, **kwargs):
        if args:
            log(kwargs.get("sep", " ").join(str(a) for a in args))
        return console_print(*args, **kwargs)

    return _print


def get_spotify_client():
    return spotipy.Spotify(auth_manager=SpotifyOAuth(
        client_id=os.getenv("SPOTIFY_CLIENT_ID"),
        client_secret=os.getenv("SPOTIFY_CLIENT_SECRET"),
        redirect_uri=os.getenv("SPOTIFY_REDIRECT_URI"),
        scope="user-read-recently-played"
    ), retries=0, status_retries=0)


def normalize_release_date(date_str):
    if not date_str:
        return None
    if len(date_str) == 10 and date_str[4] == '-' and date_str[7] == '-':
        return date_str
    if len(date_str) == 7 and date_str[4] == '-':
        return f"{date_str}-01"
    if len(date_str) == 4 and date_str.isdigit():
        return f"{date_str}-01-01"
    return None


COOLDOWN_FILE = Path(__file__).resolve().parent / "api_cooldown.json"
COOLDOWN_HOURS = 24


def read_cooldown():
    """Возвращает datetime, до которого API в кулдауне (или None)."""
    try:
        if COOLDOWN_FILE.exists():
            data = json.loads(COOLDOWN_FILE.read_text(encoding="utf-8"))
            return datetime.fromisoformat(data.get("until"))
    except Exception:
        pass
    return None


def write_cooldown(until):
    """Записывает кулдаун до `until` (best-effort)."""
    try:
        COOLDOWN_FILE.write_text(
            json.dumps({"until": until.isoformat()}), encoding="utf-8")
    except Exception:
        pass


def api_in_cooldown():
    """True, если Spotify API в кулдауне (не дёргать)."""
    until = read_cooldown()
    return bool(until and datetime.now() < until)


def is_429(e):
    """True, если исключение — rate limit Spotify (429)."""
    if isinstance(e, SpotifyException) and getattr(e, "http_status", None) == 429:
        return True
    return "429" in str(e)


def mark_api_limited():
    """Записывает кулдаун на сутки (вызывается при 429)."""
    until = datetime.now() + timedelta(hours=COOLDOWN_HOURS)
    write_cooldown(until)
    print(f"[cooldown] Spotify API в кулдауне до {until:%Y-%m-%d %H:%M:%S}")


def step_import_json(conn):
    """Импорт истории прослушиваний из JSON файлов Spotify."""
    json_files = sorted(Path(DATA_FOLDER).glob("Streaming_History_Audio_*.json"))
    if not json_files:
        print("[import] JSON файлы не найдены")
        return

    total_inserted = 0
    total_skipped = 0

    for file_path in json_files:
        print(f"[import] {file_path.name}...")
        with open(file_path, 'r', encoding='utf-8') as f:
            tracks = json.load(f)

        for track in tracks:
            if track.get("episode_name") is not None:
                continue

            played_at_str = track.get("ts")
            if not played_at_str:
                continue

            played_at = datetime.fromisoformat(played_at_str.replace('Z', '+00:00'))
            track_uri = track.get("spotify_track_uri", "")
            track_id = track_uri.split(":")[-1] if track_uri else None
            track_name = track.get("master_metadata_track_name")
            artist_name = track.get("master_metadata_album_artist_name")
            album_name = track.get("master_metadata_album_album_name")

            if not track_name or not artist_name or not album_name:
                continue

            artist_id = get_or_create_artist(conn, artist_name)
            album_id = get_or_create_album(conn, artist_id, album_name)
            inserted = insert_event(conn, played_at, track_id, track_name, album_id)
            total_inserted += inserted
            total_skipped += 1 - inserted

    print(f"[import] +{total_inserted} новых, {total_skipped} дубликатов")
    fill_albums_from_parquet(conn)


def fill_albums_from_parquet(conn):
    """Заполняет spotify_album_id/дату/tt в albums из общего parquet — без API.
    Мост: события БД -> tracks_min -> albums_min. Для альбомов, у которых sid ещё нет.
    Недостающее остаётся на enrich-spotify."""
    cur = conn.cursor()
    cur.execute("""
        SELECT DISTINCT le.album_id, le.track_id
        FROM listening_events le
        JOIN albums a ON a.album_id = le.album_id
        WHERE le.track_id IS NOT NULL AND a.spotify_album_id IS NULL
    """)
    pairs = cur.fetchall()
    cur.close()
    if not pairs:
        print("[import] все альбомы уже с sid из parquet")
        return
    n_albums = len({a for a, _ in pairs})

    import duckdb
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    con.execute("CREATE TABLE want(album_id INTEGER, track_id VARCHAR)")
    con.executemany("INSERT INTO want VALUES (?,?)", pairs)
    tr_dir = TRACKS_MIN_DIR.replace(chr(92), "/")
    al_dir = ALBUMS_MIN_DIR.replace(chr(92), "/")

    # мост пишем пошагово: одним тройным join duckdb разливается (проверено: 412 с)
    t0 = time.time()
    con.execute(f"""
        CREATE TABLE bridge AS
        SELECT w.album_id, w.track_id, t.album_id AS sid
        FROM want w JOIN read_parquet('{tr_dir}/*.parquet') t ON t.id = w.track_id
    """)
    con.execute(f"""
        CREATE TABLE joined AS
        SELECT b.album_id, b.sid, m.release_date, m.total_tracks,
               count(DISTINCT b.track_id) AS my_n
        FROM bridge b
        JOIN read_parquet('{al_dir}/*.parquet') m ON m.id = b.sid
        GROUP BY 1, 2, 3, 4
    """)
    # правило выбора издания: самая ранняя дата | больше моих треков | sid по алфавиту
    # (sid в БД здесь не участвует — выборка только по альбомам, где его нет)
    con.execute("""
        CREATE TABLE pick AS
        SELECT album_id,
               arg_min(sid, coalesce(cast(release_date AS VARCHAR), '9999-99-99') || '|' ||
                           lpad(cast(my_n AS VARCHAR), 5, '0') || '|' || sid) AS sid
        FROM joined GROUP BY 1
    """)
    rows = con.execute("""
        SELECT p.album_id, p.sid, c.release_date, c.total_tracks
        FROM pick p JOIN joined c ON c.album_id = p.album_id AND c.sid = p.sid
    """).fetchall()
    con.close()

    if not rows:
        print(f"[import] в parquet нет ни одного трека из {n_albums} альбомов, "
              f"оставлено на enrich-spotify ({round(time.time()-t0,1)} с)")
        return

    def norm_date(d):
        if d and str(d).startswith("0000"):
            return None
        return normalize_release_date(d)

    cur = conn.cursor()
    updated = 0
    for album_id, sid, raw_date, tt in rows:
        sets = ["spotify_album_id = %s"]
        params = [sid]
        d = norm_date(raw_date)
        if d:
            sets.append("spotify_release_date = %s")
            params.append(d)
        if tt is not None:
            sets.append("spotify_total_tracks = %s")
            params.append(int(tt))
        params.append(album_id)
        cur.execute(f"UPDATE albums SET {', '.join(sets)} "
                    f"WHERE album_id = %s AND spotify_album_id IS NULL", params)
        updated += cur.rowcount
    conn.commit()
    cur.close()
    print(f"[import] sid из parquet: {updated} альбомов из {n_albums} "
          f"(остальные — на enrich-spotify), {round(time.time()-t0,1)} с")


def step_collect_spotify(conn):
    """Сбор последних 50 прослушанных треков из Spotify API."""
    if api_in_cooldown():
        print("[collect] Spotify API в кулдауне, пропуск")
        return

    try:
        sp = get_spotify_client()
    except Exception as e:
        print(f"[collect] Ошибка Spotify авторизации: {e}")
        return

    try:
        results = sp.current_user_recently_played(limit=50)
    except Exception as e:
        if is_429(e):
            mark_api_limited()
        print(f"[collect] Ошибка Spotify API: {e}")
        return

    saved = 0

    for item in results['items']:
        track = item['track']
        track_id = track['id']
        track_name = track['name']
        artist_name = track['artists'][0]['name']
        played_at = datetime.fromisoformat(item['played_at'].replace('Z', '+00:00'))

        album = track['album']
        spotify_album_id = album['id']
        album_name = album['name']
        total_tracks = album['total_tracks']
        release_date = normalize_release_date(album['release_date'])

        artist_id = get_or_create_artist(conn, artist_name)
        album_id = get_or_create_album(conn, artist_id, album_name, spotify_album_id, total_tracks, release_date)
        saved += insert_event(conn, played_at, track_id, track_name, album_id)

    print(f"[collect] +{saved} новых из Spotify API (в ответе: {len(results['items'])})")


ALBUMS_MIN_DIR = r"E:\spotify_parquet\albums_min"


def sync_albums_min(conn):
    """Дописывает в свой parquet альбомы, которых там нет (sid из БД)."""
    cur = conn.cursor()
    cur.execute("""
        SELECT DISTINCT a.spotify_album_id, a.spotify_release_date, a.spotify_total_tracks
        FROM albums a
        WHERE a.spotify_album_id IS NOT NULL
          AND a.spotify_release_date IS NOT NULL
          AND a.spotify_total_tracks IS NOT NULL
          AND EXISTS (SELECT 1 FROM listening_events le WHERE le.album_id = a.album_id)
    """)
    rows = cur.fetchall()
    cur.close()
    if not rows:
        print("[sync-albums] в БД нет альбомов с sid")
        return

    import duckdb
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    con.execute("CREATE TABLE want(sid VARCHAR, rd DATE, tt INTEGER)")
    con.executemany("INSERT INTO want VALUES (?,?,?)", rows)

    dir_sql = ALBUMS_MIN_DIR.replace(chr(92), "/")
    missing = con.execute(f"""
        SELECT sid, rd, tt FROM want w
        WHERE NOT EXISTS (SELECT 1 FROM read_parquet('{dir_sql}/*.parquet') p WHERE p.id = w.sid)
    """).fetchall()

    if not missing:
        print(f"[sync-albums] всё на месте ({len(rows)} альбомов в БД)")
        con.close()
        return

    con.execute("""CREATE TABLE delta(
        id VARCHAR, release_date DATE, release_date_precision VARCHAR, total_tracks INTEGER)""")
    con.executemany("INSERT INTO delta VALUES (?,?,NULL,?)",
                    [(s, d, t) for s, d, t in missing])
    out = f"{dir_sql}/delta-{datetime.now():%Y%m%d-%H%M%S}.parquet"
    con.execute(f"COPY delta TO '{out}' (FORMAT parquet, COMPRESSION zstd)")
    con.close()
    print(f"[sync-albums] дописано в parquet: {len(missing)} (всего в БД: {len(rows)})")


TRACKS_MIN_DIR = r"E:\spotify_parquet\tracks_min"


def _json_track_ids(folders):
    """Все spotify_track_uri из JSON-файлов (свои и чужие)."""
    ids = set()
    for folder in folders:
        for f in sorted(Path(folder).glob("*.json")):
            try:
                events = json.loads(f.read_text(encoding="utf-8"))
            except Exception as e:
                print(f"[sync-tracks] не прочитал {f.name}: {e}")
                continue
            for e in events:
                uri = e.get("spotify_track_uri")
                if uri:
                    ids.add(uri.split(":")[-1])
    return ids


def sync_tracks_min(conn, sp, json_folders=None):
    """Дописывает в tracks_min связи трек→альбом для непокрытых треков
    (источники: listening_events + JSON) и при необходимости — альбомы в albums_min."""
    if api_in_cooldown():
        print("[sync-tracks] Spotify API в кулдауне, пропуск")
        return

    folders = json_folders or [DATA_FOLDER]

    cur = conn.cursor()
    cur.execute("SELECT DISTINCT track_id FROM listening_events WHERE track_id IS NOT NULL")
    ids = {r[0] for r in cur.fetchall()}
    cur.close()
    n_db = len(ids)
    ids |= _json_track_ids(folders)

    import duckdb
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    con.execute("CREATE TABLE want(id VARCHAR)")
    con.executemany("INSERT INTO want VALUES (?)", [(i,) for i in ids])
    tr_dir = TRACKS_MIN_DIR.replace(chr(92), "/")
    missing = [r[0] for r in con.execute(f"""
        SELECT w.id FROM want w
        WHERE NOT EXISTS (SELECT 1 FROM read_parquet('{tr_dir}/*.parquet') p WHERE p.id = w.id)
    """).fetchall()]

    if not missing:
        print(f"[sync-tracks] всё на месте ({len(ids)} треков: {n_db} из БД, "
              f"{len(ids) - n_db} из JSON)")
        con.close()
        return

    print(f"[sync-tracks] непокрытых треков: {len(missing)}, спрашиваю API...")
    links, album_ids, errors = [], set(), 0
    for tid in missing:
        try:
            aid = sp.track(tid)["album"]["id"]
            links.append((tid, aid))
            album_ids.add(aid)
        except Exception as e:
            errors += 1
            if is_429(e):
                mark_api_limited()
                break
        time.sleep(0.5)

    al_dir = ALBUMS_MIN_DIR.replace(chr(92), "/")
    need_album = []
    if album_ids:
        con.execute("CREATE TABLE aid(id VARCHAR)")
        con.executemany("INSERT INTO aid VALUES (?)", [(a,) for a in album_ids])
        need_album = [r[0] for r in con.execute(f"""
            SELECT a.id FROM aid a
            WHERE NOT EXISTS (SELECT 1 FROM read_parquet('{al_dir}/*.parquet') p WHERE p.id = a.id)
        """).fetchall()]

    new_albums = []
    for aid in need_album:
        try:
            info = sp.album(aid)
            raw = info.get("release_date") or ""
            rd = None if raw.startswith("0000") else normalize_release_date(raw)
            if rd is None:
                print(f"[sync-tracks] у {aid} нет даты релиза ({raw!r}), пишу без неё")
            new_albums.append((aid, rd, info.get("release_date_precision"),
                               info.get("total_tracks")))
        except Exception as e:
            errors += 1
            if is_429(e):
                mark_api_limited()
                break
        time.sleep(0.5)

    if links:
        con.execute("CREATE TABLE tl(id VARCHAR, album_id VARCHAR)")
        con.executemany("INSERT INTO tl VALUES (?,?)", links)
        out = f"{tr_dir}/delta-{datetime.now():%Y%m%d-%H%M%S}.parquet"
        con.execute(f"COPY tl TO '{out}' (FORMAT parquet, COMPRESSION zstd)")
        print(f"[sync-tracks] дописано связей: {len(links)}")

    if new_albums:
        con.execute("""CREATE TABLE na(
            id VARCHAR, release_date DATE, release_date_precision VARCHAR, total_tracks INTEGER)""")
        con.executemany("INSERT INTO na VALUES (?,?,?,?)", new_albums)
        out = f"{al_dir}/delta-{datetime.now():%Y%m%d-%H%M%S}.parquet"
        con.execute(f"COPY na TO '{out}' (FORMAT parquet, COMPRESSION zstd)")
        print(f"[sync-tracks] дописано альбомов: {len(new_albums)}")

    con.close()
    print(f"[sync-tracks] треков проверено: {len(missing)}, без ответа API: {errors}")


def step_enrich_spotify(conn):
    """Обогащение альбомов данными из Spotify API (дата, кол-во треков)."""
    if api_in_cooldown():
        print("[enrich-spotify] Spotify API в кулдауне, пропуск")
        return

    try:
        sp = get_spotify_client()
    except Exception as e:
        print(f"[enrich-spotify] Ошибка Spotify авторизации: {e}")
        return

    cur = conn.cursor()
    cur.execute("""
        SELECT a.album_id, a.spotify_album_id
        FROM albums a
        WHERE (a.spotify_album_id IS NULL
               OR a.spotify_release_date IS NULL OR a.spotify_total_tracks IS NULL)
          AND EXISTS (SELECT 1 FROM listening_events le WHERE le.album_id = a.album_id)
        LIMIT 100
    """)
    albums = cur.fetchall()

    if not albums:
        print("[enrich-spotify] Все альбомы уже обогащены")
        cur.close()
        sync_albums_min(conn)
        sync_tracks_min(conn, sp)
        return

    print(f"[enrich-spotify] Обработка {len(albums)} альбомов...")
    updated = 0

    for album_id, spotify_album_id in albums:
        try:
            if spotify_album_id is None:
                cur2 = conn.cursor()
                cur2.execute("SELECT track_id FROM listening_events WHERE album_id = %s LIMIT 1", (album_id,))
                track = cur2.fetchone()
                cur2.close()
                if track:
                    track_info = sp.track(track[0])
                    spotify_album_id = track_info['album']['id']
                else:
                    continue

            album_info = sp.album(spotify_album_id)
            release_date = normalize_release_date(album_info['release_date'])
            total_tracks = album_info['total_tracks']

            if release_date is None:
                continue

            cur.execute("""
                UPDATE albums SET spotify_album_id = %s, spotify_release_date = %s,
                                  spotify_total_tracks = %s WHERE album_id = %s
            """, (spotify_album_id, release_date, total_tracks, album_id))
            conn.commit()
            updated += 1
        except Exception as e:
            conn.rollback()
            if is_429(e):
                mark_api_limited()
                break

        time.sleep(0.5)

    cur.close()
    print(f"[enrich-spotify] Обновлено: {updated}")
    sync_albums_min(conn)
    sync_tracks_min(conn, sp)


def step_enrich_musicbrainz(conn):
    """Обогащение данных из MusicBrainz (mbid, треки, даты, алиасы)."""
    try:
        import musicbrainzngs
        musicbrainzngs.set_useragent("MusicDiary", "1.0", "user@example.com")
    except ImportError:
        print("[enrich-mb] musicbrainzngs не установлен, пропуск")
        return

    cur = conn.cursor()
    cur.execute("""
        SELECT a.album_id, a.album_name, ar.artist_name, ar.artist_id
        FROM albums a
        JOIN artists ar ON a.artist_id = ar.artist_id
        WHERE a.total_tracks IS NULL AND a.album_name IS NOT NULL
        LIMIT 200
    """)
    albums = cur.fetchall()

    if not albums:
        print("[enrich-mb] Все альбомы уже обогащены")
        cur.close()
        return

    print(f"[enrich-mb] Обработка {len(albums)} альбомов...")
    updated = 0

    for album_id, album_name, artist_name, artist_id in albums:
        try:
            result = musicbrainzngs.search_releases(
                query=f'artist:"{artist_name}" AND release:"{album_name}"',
                limit=1, strict=True
            )
            releases = result.get('release-list', [])

            if not releases:
                result = musicbrainzngs.search_releases(
                    query=f'artist:{artist_name} AND release:{album_name}',
                    limit=1, strict=False
                )
                releases = result.get('release-list', [])

            if not releases:
                continue

            release = releases[0]
            mbid = release['id']
            release_info = musicbrainzngs.get_release_by_id(mbid, includes=['recordings', 'artist-credits'])
            release_data = release_info['release']
            total_tracks = len(release_data.get('medium-list', [{}])[0].get('track-list', []))
            release_date = release_data.get('date')

            if release_date and len(release_date) == 4:
                release_date = f"{release_date}-01-01"
            elif release_date and len(release_date) == 7:
                release_date = f"{release_date}-01"

            cur.execute("UPDATE albums SET mbid = %s, total_tracks = %s, release_date = %s WHERE album_id = %s",
                        (mbid, total_tracks, release_date, album_id))

            artist_mbid = release_data['artist-credit'][0]['artist']['id']
            artist_info = musicbrainzngs.get_artist_by_id(artist_mbid)
            artist_aliases = []
            for alias in artist_info['artist'].get('alias-list', []):
                if alias.get('locale') == 'ru':
                    artist_aliases.append(alias['alias'])

            cur.execute("UPDATE artists SET mbid = %s, artist_name = %s, artist_alias = %s WHERE artist_id = %s",
                        (artist_mbid, artist_info['artist']['name'],
                         ', '.join(artist_aliases) if artist_aliases else None, artist_id))

            conn.commit()
            updated += 1
        except Exception as e:
            conn.rollback()

        time.sleep(0.5)

    cur.close()
    print(f"[enrich-mb] Обновлено: {updated}")


MB_USER_AGENT = "MusicDiary/1.0 (https://github.com/SimeonStylites/musicdiary)"
MB_PAUSE = 3.0
MB_FAIL = object()
# Нежанровые теги — отбрасываем, если приходится брать primary из tags.
MB_STOP_TAGS = {
    "male vocalist", "female vocalist", "male vocalists", "female vocalists",
    "russian", "american", "british", "english", "canadian", "australian",
    "german", "french", "italian", "japanese", "ukrainian", "european",
    "00s", "90s", "80s", "70s", "60s", "2000s", "1990s", "1980s", "1970s",
    "seen live", "favorite", "favourite", "awesome", "love", "all",
    "warp", "sillyname", "rock and indie", "band", "singer-songwriter",
}
_mb_last = [0.0]


def _mb_get_json(url, params):
    """GET к MusicBrainz с лимитом 1 запрос/сек. Возвращает dict, None или MB_FAIL."""
    import requests

    headers = {"User-Agent": MB_USER_AGENT, "Accept": "application/json"}
    for attempt in range(4):
        wait = MB_PAUSE - (time.monotonic() - _mb_last[0])
        if wait > 0:
            time.sleep(wait)
        try:
            r = requests.get(url, params=params, headers=headers, timeout=30)
            _mb_last[0] = time.monotonic()
            if r.status_code == 200:
                return r.json()
            print(f"[enrich-genres] HTTP {r.status_code}, попытка {attempt + 1}")
            if r.status_code in (429, 500, 502, 503, 504):
                delay = 5 + 5 * attempt
                reset = r.headers.get("X-RateLimit-Reset")
                try:
                    delay = min(delay, max(1.5, int(reset) - time.time() + 0.5))
                except (TypeError, ValueError):
                    pass
                time.sleep(delay)
                continue
            return MB_FAIL
        except Exception as e:
            _mb_last[0] = time.monotonic()
            print(f"[enrich-genres] {type(e).__name__}, попытка {attempt + 1}")
            time.sleep(5 + 5 * attempt)
    return MB_FAIL


def _norm_artist_name(name):
    import unicodedata

    s = unicodedata.normalize("NFKC", name or "").casefold()
    return "".join(ch for ch in s if ch.isalnum())


def search_artist_mbid(artist_name):
    """Ищет mbid по имени или алиасу. None — уверенного совпадения нет, MB_FAIL — сбой сети."""
    data = _mb_get_json(
        "https://musicbrainz.org/ws/2/artist",
        {"query": f'artist:"{artist_name.replace(chr(34), "")}"', "fmt": "json", "limit": 3},
    )
    if data is MB_FAIL:
        return MB_FAIL
    n = _norm_artist_name(artist_name)
    for a in data.get("artists") or []:
        if _norm_artist_name(a.get("name")) == n:
            return a["id"]
        for alias in a.get("aliases") or []:
            if _norm_artist_name(alias.get("name")) == n:
                return a["id"]
    return None


def get_artist_genres(artist_mbid):
    """Жанры артиста из MusicBrainz: primary (по count) первым, остальные по count.
    Если genres пусто — топ-tag (с фильтром шума). Пусто/[] если ничего нет; MB_FAIL при сбое."""
    data = _mb_get_json(
        f"https://musicbrainz.org/ws/2/artist/{artist_mbid}",
        {"inc": "genres+tags", "fmt": "json"},
    )
    if data is MB_FAIL:
        return MB_FAIL
    genres = [(g["name"], g.get("count") or 0) for g in (data.get("genres") or []) if g.get("name")]
    if genres:
        ordered = sorted(genres, key=lambda kv: (-kv[1], kv[0].lower()))
        return [n for n, _ in ordered]
    tags = [(t["name"], t.get("count") or 0) for t in (data.get("tags") or []) if t.get("name")]
    tags = [(n, c) for n, c in tags if n.lower() not in MB_STOP_TAGS]
    if tags:
        ordered = sorted(tags, key=lambda kv: (-kv[1], kv[0].lower()))
        return [n for n, _ in ordered]
    return []


def step_enrich_genres(conn):
    """Добирает mbid и жанры артистов с прослушиваниями из MusicBrainz."""
    cur = conn.cursor()
    cur.execute("""
        SELECT ar.artist_id, ar.artist_name, ar.mbid,
               (SELECT count(*) FROM listening_events le
                JOIN albums a ON a.album_id = le.album_id
                WHERE a.artist_id = ar.artist_id) AS plays
        FROM artists ar
        WHERE (ar.mbid IS NULL OR (ar.mbid <> '' AND ar.genre IS NULL))
          AND EXISTS (SELECT 1 FROM albums a
                      JOIN listening_events le ON le.album_id = a.album_id
                      WHERE a.artist_id = ar.artist_id)
        ORDER BY plays DESC
        LIMIT 200
    """)
    artists = cur.fetchall()
    cur.close()

    if not artists:
        print("[enrich-genres] Все артисты с прослушиваниями уже обработаны")
        return

    print(f"[enrich-genres] Обработка {len(artists)} артистов...")
    updated = no_mbid = no_genre = failed = 0
    for artist_id, artist_name, mbid, _ in artists:
        if mbid is None:
            mbid = search_artist_mbid(artist_name)
            if mbid is MB_FAIL:
                failed += 1
                print(f"[enrich-genres] {artist_name}: поиск не удался")
                continue
            if not mbid:
                cur = conn.cursor()
                cur.execute("UPDATE artists SET mbid = '' WHERE artist_id = %s", (artist_id,))
                conn.commit()
                cur.close()
                no_mbid += 1
                continue
            cur = conn.cursor()
            cur.execute("UPDATE artists SET mbid = %s WHERE artist_id = %s", (mbid, artist_id))
            conn.commit()
            cur.close()
        genres = get_artist_genres(mbid)
        if genres is MB_FAIL:
            failed += 1
            print(f"[enrich-genres] {artist_name}: жанры не получены")
            continue
        cur = conn.cursor()
        cur.execute("UPDATE artists SET genre = %s WHERE artist_id = %s",
                    (", ".join(genres)[:2000] if genres else "", artist_id))
        conn.commit()
        cur.close()
        updated += 1
        no_genre += 0 if genres else 1

    print(f"[enrich-genres] Обновлено: {updated} (без жанров в MusicBrainz: {no_genre}, "
          f"не найдено: {no_mbid}, ошибок: {failed})")


def step_export_csv(conn):
    """Экспорт полностью прослушанных альбомов в CSV."""
    import pandas as pd

    query = """
        WITH track_plays AS (
            SELECT 
                a.album_name, ar.artist_name,
                a.spotify_release_date, a.spotify_total_tracks,
                le.track_id, COUNT(*) as track_play_count
            FROM listening_events le
            JOIN albums a ON le.album_id = a.album_id
            JOIN artists ar ON a.artist_id = ar.artist_id
            WHERE a.spotify_release_date IS NOT NULL 
              AND a.spotify_total_tracks IS NOT NULL
            GROUP BY a.album_name, ar.artist_name, a.spotify_release_date, 
                     a.spotify_total_tracks, le.track_id
        ),
        album_full_plays AS (
            SELECT 
                album_name, artist_name,
                spotify_release_date, spotify_total_tracks,
                COUNT(DISTINCT track_id) as listened_tracks,
                MIN(track_play_count) as full_album_plays
            FROM track_plays
            GROUP BY album_name, artist_name, spotify_release_date, spotify_total_tracks
            HAVING COUNT(DISTINCT track_id) = spotify_total_tracks
        )
        SELECT 
            album_name, artist_name, full_album_plays,
            EXTRACT(YEAR FROM spotify_release_date) as release_year,
            spotify_total_tracks as total_tracks
        FROM album_full_plays
        WHERE spotify_total_tracks >= 3
        ORDER BY release_year, artist_name
    """

    df = pd.read_sql(query, conn)
    df.to_csv("album_full_plays.csv", index=False, encoding='utf-8')
    print(f"[export] {len(df)} альбомов → album_full_plays.csv")
    return df


def step_generate_dashboard(conn=None):
    """Генерация HTML дашборда из БД: вкладки General/Tracks/Artists/Albums."""
    import json
    from collections import Counter
    from datetime import timedelta, timezone

    MIN_TRACK_PLAYS = 10
    ARTIST_DYN_N = 100
    TRACK_DYN_N = 25

    def race_frames(events, n_frames=120):
        """Хронологический топ-10 треков по мере накопления прослушиваний."""
        ev = sorted(events, key=lambda e: (e["ts"], e["track_id"]))
        if not ev:
            return []
        step = max(1, len(ev) // n_frames)
        counter = Counter()
        info = {}
        frames = []
        for i, e in enumerate(ev):
            counter[e["track_id"]] += 1
            info.setdefault(e["track_id"], (e["track_name"], e["artist_name"]))
            if (i + 1) % step == 0 or i == len(ev) - 1:
                top = sorted(
                    counter.items(),
                    key=lambda kv: (-kv[1], info[kv[0]][0].lower()))[:10]
                frames.append({
                    "t": e["ts"].strftime("%Y-%m-%d"),
                    "top": [{"name": info[t][0], "artist": info[t][1], "plays": c}
                            for t, c in top],
                })
        return frames

    conn = conn or get_connection()
    cur = conn.cursor()
    cur.execute("SELECT EXTRACT(TIMEZONE_HOUR FROM now())::int, "
                "EXTRACT(TIMEZONE_MINUTE FROM now())::int")
    h, m = cur.fetchone()
    tz = timezone(timedelta(hours=h, minutes=m))
    cur.execute("""
        SELECT le.played_at, le.track_id, le.track_name, a.album_name,
               ar.artist_name, a.spotify_release_date, a.spotify_total_tracks
        FROM listening_events le
        JOIN albums a ON a.album_id = le.album_id
        JOIN artists ar ON ar.artist_id = a.artist_id
    """)
    rows = cur.fetchall()
    cur.close()

    cur = conn.cursor()
    cur.execute("SELECT artist_name, genre FROM artists")
    genres = {name: genre for name, genre in cur.fetchall()}
    cur.close()

    events = []
    for played_at, track_id, track_name, album_name, artist_name, rd, tt in rows:
        if track_id is None:
            continue
        dt = played_at.replace(tzinfo=tz)
        events.append({
            "ts": dt, "epoch": dt.timestamp(), "track_id": track_id,
            "track_name": track_name or track_id, "album_name": album_name,
            "artist_name": artist_name, "release_date": rd, "total_tracks": tt,
        })

    groups = {}
    for e in events:
        groups.setdefault((e["artist_name"], e["album_name"]), []).append(e)

    gen = {}
    for (artist_name, album_name), evs in groups.items():
        tcount = Counter(e["track_id"] for e in evs)
        tname = {e["track_id"]: e["track_name"] for e in evs}
        tracks = sorted(
            ({"name": tname[t], "plays": c} for t, c in tcount.items()),
            key=lambda x: (-x["plays"], x["name"].lower()))
        gen.setdefault(artist_name, []).append({
            "name": album_name, "plays": len(evs),
            "listened": len(tcount), "total": evs[0]["total_tracks"],
            "tracks": tracks})
    for lst in gen.values():
        lst.sort(key=lambda a: (-a["plays"], a["name"].lower()))

    albums = []
    for (artist_name, album_name), evs in groups.items():
        rd, tt = evs[0]["release_date"], evs[0]["total_tracks"]
        if rd is None or tt is None or tt < 3:
            continue
        counts = Counter(e["track_id"] for e in evs)
        if len(counts) != tt:
            continue
        tname = {e["track_id"]: e["track_name"] for e in evs}
        albums.append({
            "album_name": album_name, "artist_name": artist_name,
            "release_year": rd.year, "plays": min(counts.values()),
            "total_tracks": int(tt),
            "tracks": sorted(
                ({"name": tname[t], "plays": c} for t, c in counts.items()),
                key=lambda x: (-x["plays"], x["name"].lower())),
        })

    years = sorted({a["release_year"] for a in albums})
    plays_by_year = {}
    artist_year = {}
    artist_year_albums = {}
    artist_totals = {}
    for a in albums:
        y, art = a["release_year"], a["artist_name"]
        plays_by_year[y] = plays_by_year.get(y, 0) + a["plays"]
        if art not in artist_totals:
            artist_totals[art] = 0
            artist_year[art] = {}
            artist_year_albums[art] = {}
        artist_totals[art] += a["plays"]
        artist_year[art][y] = artist_year[art].get(y, 0) + a["plays"]
        artist_year_albums[art].setdefault(y, []).append(
            {"name": a["album_name"], "plays": a["plays"]})
    artists = sorted(artist_totals, key=lambda x: (-artist_totals[x], x.lower()))

    full_albums = sorted(
        ({"album": a["album_name"], "artist": a["artist_name"],
          "plays": a["plays"], "tracks": a["tracks"]} for a in albums),
        key=lambda x: (-x["plays"], x["album"].lower()))

    tplays = Counter(e["track_id"] for e in events)
    tinfo = {}
    for e in events:
        tinfo.setdefault(e["track_id"], (e["track_name"], e["artist_name"]))
    top_tracks = sorted(
        ({"name": tinfo[t][0], "artist": tinfo[t][1], "plays": c}
         for t, c in tplays.items() if c >= MIN_TRACK_PLAYS),
        key=lambda x: (-x["plays"], x["name"].lower()))

    t0 = min(e["epoch"] for e in events)
    t1 = max(e["epoch"] for e in events)

    ats, tts = {}, {}
    for e in events:
        ats.setdefault(e["artist_name"], []).append(e["epoch"])
        tts.setdefault(e["track_id"], []).append(e["epoch"])
    artist_dynamics = []
    for a, ets in ats.items():
        ets.sort()
        artist_dynamics.append({
            "name": a, "plays": len(ets), "first": ets[0],
            "nth": ets[ARTIST_DYN_N - 1] if len(ets) >= ARTIST_DYN_N else None,
        })
    artist_dynamics.sort(key=lambda x: (-x["plays"], x["name"].lower()))
    track_dynamics = []
    for t, ets in tts.items():
        ets.sort()
        name, art = tinfo[t]
        track_dynamics.append({
            "name": name, "artist": art, "plays": len(ets), "first": ets[0],
            "nth": ets[TRACK_DYN_N - 1] if len(ets) >= TRACK_DYN_N else None,
        })
    track_dynamics.sort(key=lambda x: (-x["plays"], x["name"].lower()))

    days = Counter(e["ts"].date() for e in events)
    busiest_day, busiest_plays = max(days.items(), key=lambda kv: kv[1])
    ordered_days = sorted(days)
    streak_len, streak_start, streak_end = 1, ordered_days[0], ordered_days[0]
    run_len, run_start = 1, ordered_days[0]
    for prev, cur in zip(ordered_days, ordered_days[1:]):
        if (cur - prev).days == 1:
            run_len += 1
        else:
            run_len, run_start = 1, cur
        if run_len > streak_len:
            streak_len, streak_start, streak_end = run_len, run_start, cur
    active_days = len(days)

    art_plays = {a: sum(x["plays"] for x in lst) for a, lst in gen.items()}
    top_artist = max(art_plays, key=lambda a: (art_plays[a], a.lower()))

    # Жанры по месяцам: primary-жанр артиста (первый из списка), каждый
    # артист — ровно один жанр. Доли считаются среди топ-10 жанров, сумма = 100%.
    month_total = {}
    month_genre = {}
    for e in events:
        m = e["ts"].strftime("%Y-%m")
        month_total[m] = month_total.get(m, 0) + 1
        gs = genres.get(e["artist_name"])
        if not gs:
            continue
        g = gs.split(",")[0].strip()
        if not g:
            continue
        d = month_genre.setdefault(m, {})
        d[g] = d.get(g, 0) + 1

    genre_totals = {}
    for mg in month_genre.values():
        for g, c in mg.items():
            genre_totals[g] = genre_totals.get(g, 0) + c
    top_genres = [g for g, _ in sorted(genre_totals.items(),
                                       key=lambda kv: (-kv[1], kv[0]))[:10]]

    month_keys = sorted(month_total)
    months = []
    if month_keys:
        first = datetime.strptime(month_keys[0], "%Y-%m")
        last = datetime.strptime(month_keys[-1], "%Y-%m")
        y, mo = first.year, first.month
        while (y, mo) <= (last.year, last.month):
            months.append(f"{y:04d}-{mo:02d}")
            mo += 1
            if mo > 12:
                mo, y = 1, y + 1

    # Нормируем к максимуму по месяцам: высота столбика месяца пропорциональна
    # числу прослушиваний топ-10 жанров в этом месяце.
    totals = {m: sum(d.get(g, 0) for g in top_genres)
              for m, d in month_genre.items()}
    max_total = max(totals.values(), default=0)
    genre_series = []
    for g in top_genres:
        row = []
        for m in months:
            if m not in month_total:  # месяц без событий — разрыв
                row.append(None)
                continue
            c = month_genre.get(m, {}).get(g, 0)
            row.append(round(c / max_total * 100, 2) if max_total else 0)
        genre_series.append(row)

    month_totals = []
    genre_counts = []
    for m in months:
        if m not in month_total:
            month_totals.append(None)
        else:
            month_totals.append(sum(month_genre.get(m, {}).get(g, 0) for g in top_genres))
    for g in top_genres:
        row = []
        for m in months:
            if m not in month_total:
                row.append(None)
            else:
                row.append(month_genre.get(m, {}).get(g, 0))
        genre_counts.append(row)

    genre_timeline = {
        "months": months,
        "genres": top_genres,
        "series": genre_series,
        "totals": [genre_totals[g] for g in top_genres],
        "month_totals": month_totals,
        "counts": genre_counts,
    }

    data = {
        "years": years,
        "plays_by_year": {str(k): int(v) for k, v in plays_by_year.items()},
        "artists": artists,
        "artist_year": {a: {str(k): int(v) for k, v in artist_year[a].items()}
                        for a in artists},
        "artist_year_albums": {a: artist_year_albums[a] for a in artists},
        "artist_totals": {a: int(artist_totals[a]) for a in artists},
        "general": {"artists": sorted(
            ({"name": a, "plays": sum(x["plays"] for x in lst), "albums": lst,
              "genre": genres.get(a)}
             for a, lst in gen.items()),
            key=lambda x: (-x["plays"], x["name"].lower()))},
        "genre_timeline": genre_timeline,
        "tracks": top_tracks,
        "race": race_frames(events, 120),
        "full_albums": full_albums,
        "time_range": {"min": t0, "max": t1},
        "artist_dynamics": artist_dynamics,
        "track_dynamics": track_dynamics,
        "artist_dyn_n": ARTIST_DYN_N,
        "track_dyn_n": TRACK_DYN_N,
        "dyn_label": True,
        "hide_subtitle": True,
        "stats": {
            "plays": len(events),
            "tracks": len(tplays),
            "artists": len(gen),
            "albums": len(groups),
            "full_albums": len(full_albums),
        },
        "top": {
            "artist": {"name": top_artist, "plays": int(art_plays[top_artist])},
            "track": top_tracks[0] if top_tracks else None,
            "album": ({"name": full_albums[0]["album"],
                       "artist": full_albums[0]["artist"],
                       "plays": full_albums[0]["plays"]}
                      if full_albums else None),
        },
        "records": {
            "busiest": {"date": busiest_day.isoformat(), "plays": int(busiest_plays)},
            "streak": {"days": streak_len, "start": streak_start.isoformat(),
                       "end": streak_end.isoformat()},
            "active_days": active_days,
            "avg_per_day": round(len(events) / active_days, 1),
        },
    }

    with open("album_dashboard_template.html", "r", encoding="utf-8") as tf:
        template = tf.read()

    html = template.replace("__DATA__", json.dumps(data, ensure_ascii=False))

    with open("album_dashboard.html", "w", encoding="utf-8") as f:
        f.write(html)

    pages_dir = os.path.join("docs")
    os.makedirs(pages_dir, exist_ok=True)
    with open(os.path.join(pages_dir, "index.html"), "w", encoding="utf-8") as f:
        f.write(html)

    print(f"[dashboard] {len(full_albums)} полных альбомов, {len(artists)} артистов, "
          f"{len(years)} лет → album_dashboard.html")


def step_push(conn=None):
    """Коммит изменённых файлов и отправка в origin."""
    import subprocess

    env = dict(os.environ)
    env["GIT_TERMINAL_PROMPT"] = "0"
    env["GCM_INTERACTIVE"] = "Never"

    def run(*args):
        return subprocess.run(["git", *args], capture_output=True, text=True, encoding="utf-8", errors="replace", env=env)

    status = run("status", "--porcelain")
    if status.returncode != 0:
        print(f"[push] git status не отработал: {status.stderr.strip()}")
        return

    if not status.stdout.strip():
        print("[push] Изменений нет, пропуск")
        return

    add = run("add", "album_full_plays.csv", "album_dashboard.html", "docs/index.html")
    if add.returncode != 0:
        print(f"[push] git add не отработал: {add.stderr.strip()}")
        return

    staged = run("diff", "--cached", "--quiet")
    if staged.returncode == 0:
        print("[push] Изменений нет, пропуск")
        return

    commit = run("commit", "-m", "Auto-update dashboard")
    if commit.returncode != 0:
        print(f"[push] git commit не отработал: {commit.stderr.strip()}")
        return
    print(f"[push] {commit.stdout.strip()}")

    push = run("push")
    if push.returncode != 0:
        print(f"[push] git push не отработал: {push.stderr.strip()}")
        return
    print(f"[push] {push.stdout.strip()}")


def main():
    steps = {
        "import": step_import_json,
        "collect": step_collect_spotify,
        "enrich-spotify": step_enrich_spotify,
        "enrich-mb": step_enrich_musicbrainz,
        "enrich-genres": step_enrich_genres,
        "export": step_export_csv,
        "dashboard": step_generate_dashboard,
        "push": step_push,
    }

    if len(sys.argv) > 1:
        run_steps = sys.argv[1:]
    else:
        run_steps = list(steps.keys())

    globals()["print"] = _init_logging()
    log(f"=== Запуск: {' '.join(run_steps)} ===")

    conn = get_connection()

    for step_name in run_steps:
        if step_name not in steps:
            print(f"Неизвестный шаг: {step_name}")
            continue
        try:
            steps[step_name](conn)
        except Exception:
            print(f"[{step_name}] Шаг упал:\n{traceback.format_exc()}")

    conn.close()
    print("\nГотово!")


if __name__ == "__main__":
    main()
