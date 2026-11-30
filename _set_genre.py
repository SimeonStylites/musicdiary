"""Ручная правка жанров артистов.

Запуск из корня проекта (venv):
  venv\\Scripts\\python.exe _set_genre.py --list 50        # топ-50 без жанра по прослушиваниям
  venv\\Scripts\\python.exe _set_genre.py --id 123 "pop, rock"   # задать жанр по artist_id
  venv\\Scripts\\python.exe _set_genre.py "Имя артиста" "pop"    # задать жанр по точному имени
"""
import os
import sys

from dotenv import load_dotenv

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
load_dotenv()


def _conn():
    import psycopg2

    return psycopg2.connect(os.environ["DATABASE_URL"])


def list_without_genre(limit=50):
    conn = _conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT ar.artist_id, ar.artist_name, ar.mbid, ar.genre,
               (SELECT count(*) FROM listening_events le
                JOIN albums a ON a.album_id = le.album_id
                WHERE a.artist_id = ar.artist_id) AS plays
        FROM artists ar
        WHERE (ar.genre IS NULL OR ar.genre = '')
          AND EXISTS (SELECT 1 FROM albums a
                      JOIN listening_events le ON le.album_id = a.album_id
                      WHERE a.artist_id = ar.artist_id)
        ORDER BY plays DESC
        LIMIT %s
        """,
        (limit,),
    )
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


def set_genre_by_id(artist_id, genres):
    conn = _conn()
    cur = conn.cursor()
    cur.execute("UPDATE artists SET genre = %s WHERE artist_id = %s", (genres, artist_id))
    n = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()
    return n


def set_genre_by_name(name, genres):
    conn = _conn()
    cur = conn.cursor()
    cur.execute("UPDATE artists SET genre = %s WHERE artist_name = %s", (genres, name))
    n = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()
    return n


if __name__ == "__main__":
    args = sys.argv[1:]
    if not args or args[0] == "--list":
        limit = 50
        if len(args) > 1 and args[1].isdigit():
            limit = int(args[1])
        rows = list_without_genre(limit)
        print(f"Без жанра (по убыванию прослушиваний, топ {len(rows)}):")
        for artist_id, name, mbid, genre, plays in rows:
            if not mbid or mbid == "":
                status = "mbid не найден"
            elif genre is None:
                status = "ещё не обработан"
            else:
                status = "MB без жанров"
            print(f"{artist_id:5d}  {plays:5d}  {name}  [{status}]")
    elif args[0] == "--id":
        artist_id = int(args[1])
        genres = args[2] if len(args) > 2 else ""
        n = set_genre_by_id(artist_id, genres)
        print(f"Обновлено строк: {n} (artist_id={artist_id}, genre={genres!r})")
    else:
        name = args[0]
        genres = args[1] if len(args) > 1 else ""
        n = set_genre_by_name(name, genres)
        print(f"Обновлено строк: {n} (artist_name={name!r}, genre={genres!r})")
