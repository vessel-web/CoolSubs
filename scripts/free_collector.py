#!/usr/bin/env python3

import base64
import gzip
import ipaddress
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from urllib.parse import urlsplit, parse_qs

import requests

SOURCES_FILE = "free_sources.txt"
OUT_ALL = "results.txt"
OUT_BLACK = "results_black.txt.gz"
OUT_WHITE = "results_white.txt.gz"
OUT_STATS = "results_stats.json"

TIMEOUT = 10
MAX_BYTES = 20 * 1024 * 1024
WORKERS = 64
DISCOVER_MAX_REPOS_TOTAL = 300   # общий лимит новых репозиториев за один запуск
DISCOVER_WORKERS = 8             # параллельные запросы дерева файлов
USER_AGENT = "Mozilla/5.0 (compatible; free-collector/1.0)"
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()

PROTOS = ("vless://", "vmess://", "trojan://", "ss://", "hysteria2://", "hy2://", "tuic://")
RE_URI = re.compile(
    r'(?:vless|vmess|trojan|ss|hysteria2|hy2|tuic)://[^\s"\'<>]+?[^\s"\'<>.,;:)\]}]',
    re.I,
)

# поиск на GitHub: месяцы за последние N лет
DISCOVER_QUERIES = [
    ("black", "vless free vpn subscription"),
    ("black", "v2ray free configs"),
    ("black", "vmess trojan free servers"),
    ("white", "white list vpn configs"),
    ("white", "whitelist vless subscription"),
]
DISCOVER_MONTHS = 24
DISCOVER_PAGES = 1          # 1 страница = до 100 репозиториев на запрос
DISCOVER_FILES_PER_REPO = 3
WHITE_KEYWORDS = ("white", "whitelist", "wl", "bwl")

PRIVATE_NETS = [
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("224.0.0.0/4"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("2001:db8::/32"),
]


def is_private_ip(host: str) -> bool:
    try:
        ip = ipaddress.ip_address(host)
        return any(ip in net for net in PRIVATE_NETS)
    except ValueError:
        return False  # доменное имя — не IP, пропускаем


# ---------- извлечение и проверка ----------

def decode_maybe_b64(text):
    try:
        raw = text.strip().replace("\n", "")
        return base64.b64decode(raw + "=" * (-len(raw) % 4)).decode("utf-8", errors="ignore")
    except Exception:
        return ""


def _strip_trailing(uri: str) -> str:
    while uri and uri[-1] in ".,;:)\]}":
        uri = uri[:-1]
    return uri


def extract(text):
    found = set()
    for m in RE_URI.finditer(text):
        uri = _strip_trailing(m.group(0))
        if uri:
            found.add(uri)
    if not found:
        dec = decode_maybe_b64(text)
        if dec and any(p in dec for p in PROTOS):
            for m in RE_URI.finditer(dec):
                uri = _strip_trailing(m.group(0))
                if uri:
                    found.add(uri)
    return found


def valid(uri: str) -> bool:
    """Проверка синтаксиса без сетевых запросов."""
    try:
        low = uri.lower()
        u = urlsplit(uri)

        if not u.hostname or " " in u.netloc:
            return False

        # отсекаем локальные/приватные адреса
        if is_private_ip(u.hostname):
            return False

        port = u.port
        if port is not None and not (1 <= port <= 65535):
            return False

        if low.startswith("vmess://"):
            raw = decode_maybe_b64(uri[8:])
            if not raw:
                return False
            v = json.loads(raw)
            if not v.get("add") or not v.get("id"):
                return False
            try:
                p = int(v.get("port", 0))
            except (TypeError, ValueError):
                return False
            if not (1 <= p <= 65535):
                return False
            return True

        if low.startswith(("vless://", "trojan://", "hysteria2://", "hy2://", "tuic://")):
            # для этих протоколов обязателен пароль/uuid в username
            if not u.username:
                return False
            return True

        if low.startswith("ss://"):
            body = uri[5:].split("#", 1)[0]
            if "?" in body:
                body = body.split("?", 1)[0]
            if "@" not in body:
                # может быть весь в base64
                try:
                    dec = decode_maybe_b64(body)
                    if "@" not in dec:
                        return False
                except Exception:
                    return False
            return True

        return True
    except Exception:
        return False


def key_of(uri):
    return uri.split("#", 1)[0].strip()


# ---------- загрузка ----------

def fetch(url):
    try:
        r = requests.get(url, timeout=TIMEOUT, headers={"User-Agent": USER_AGENT}, stream=True)
        r.raise_for_status()
        data = b""
        for chunk in r.iter_content(65536):
            data += chunk
            if len(data) > MAX_BYTES:
                break
        return data.decode("utf-8", errors="ignore"), None
    except Exception as e:
        return "", f"{type(e).__name__}: {str(e)[:80]}"


def fetch_any(urls):
    """Пробует адреса по очереди (основной, затем зеркала). Возвращает (текст, ошибка, сработавший адрес)."""
    last = "нет адресов"
    for u in urls:
        text, err = fetch(u)
        if not err and text.strip():
            return text, None, u
        last = err or "пустой ответ"
    return "", last, None


def read_sources():
    items = []
    with open(SOURCES_FILE, encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if not s or s.startswith("#") or "|" not in s:
                continue
            parts = [p.strip() for p in s.split("|")]
            cat = parts[0].lower()
            urls = tuple(p for p in parts[1:] if p.startswith("http"))
            if cat in ("black", "white") and urls:
                items.append((cat, urls))
    return items


# ---------- поиск на GitHub ----------

def gh_headers():
    h = {"User-Agent": USER_AGENT, "Accept": "application/vnd.github+json"}
    if GITHUB_TOKEN:
        h["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    return h


def gh_get(url, params=None):
    for _ in range(3):
        try:
            r = requests.get(url, headers=gh_headers(), params=params, timeout=TIMEOUT)
        except Exception:
            time.sleep(5)
            continue
        if r.status_code in (403, 429):
            wait = int(r.headers.get("Retry-After", "60"))
            print(f"  лимит GitHub, жду {wait} с")
            time.sleep(min(wait, 900))
            continue
        return r.json() if r.status_code == 200 else None
    return None


def month_ranges(months):
    today = date.today()
    out = []
    y, m = today.year, today.month
    for _ in range(months):
        start = date(y, m, 1)
        nm = date(y + (m == 12), (m % 12) + 1, 1)
        end = nm - timedelta(days=1)
        out.append((start.isoformat(), end.isoformat()))
        m -= 1
        if m == 0:
            m, y = 12, y - 1
    return out


def discover_old():
    """Старая версия (не используется)."""
    pause = 1.0 if GITHUB_TOKEN else 7.0
    found = {}
    for cat_hint, q in DISCOVER_QUERIES:
        for start, end in month_ranges(DISCOVER_MONTHS):
            query = f"{q} pushed:{start}..{end}"
            for page in range(1, DISCOVER_PAGES + 1):
                data = gh_get("https://api.github.com/search/repositories",
                              {"q": query, "per_page": 100, "page": page})
                time.sleep(pause)
                if not data or not data.get("items"):
                    break
                for repo in data["items"]:
                    full = repo["full_name"]
                    text_hint = (full + " " + (repo.get("description") or "")).lower()
                    cat = "white" if any(k in text_hint for k in WHITE_KEYWORDS) else "black"
                    branch = repo.get("default_branch", "main")
                    tree = gh_get(f"https://api.github.com/repos/{full}/git/trees/{branch}")
                    time.sleep(pause)
                    if not tree:
                        continue
                    picked = [i["path"] for i in tree.get("tree", [])
                              if i.get("type") == "blob" and
                              (i["path"].lower().endswith(".txt") or i["path"].lower().endswith("readme.md"))]
                    for path in picked[:DISCOVER_FILES_PER_REPO]:
                        url = f"https://raw.githubusercontent.com/{full}/{branch}/{path}"
                        found[url] = cat
            print(f"  поиск {query[:60]} → источников всего {len(found)}")
    return found


def known_repos():
    """Репозитории, уже есть в free_sources.txt (owner/repo)."""
    repos = set()
    if os.path.exists(SOURCES_FILE):
        with open(SOURCES_FILE, encoding="utf-8") as f:
            for line in f:
                if "|" not in line or line.strip().startswith("#"):
                    continue
                url = line.split("|", 1)[1].strip()
                m = re.match(r"https://raw\.githubusercontent\.com/([^/]+/[^/]+)/", url)
                if m:
                    repos.add(m.group(1))
    return repos


WHITE_TOKENS = {"white", "whitelist", "wl", "bwl"}
BLACK_TOKENS = {"black", "blacklist", "bl"}


def classify_name(text):
    """Категория по словам в тексте (целыми словами). None, если однозначно не понятно."""
    words = set(w for w in re.split(r"[^a-z0-9]+", text.lower()) if w)
    white = bool(words & WHITE_TOKENS)
    black = bool(words & BLACK_TOKENS)
    if white and not black:
        return "white"
    if black and not white:
        return "black"
    return None


def repo_files(repo, cat):
    """Текстовые файлы одного репозитория (один запрос дерева)."""
    full = repo["full_name"]
    branch = repo.get("default_branch", "main")
    tree = gh_get(f"https://api.github.com/repos/{full}/git/trees/{branch}")
    if not tree:
        return []
    picked = [i["path"] for i in tree.get("tree", [])
              if i.get("type") == "blob" and
              (i["path"].lower().endswith(".txt") or i["path"].lower().endswith("readme.md"))]
    return [(f"https://raw.githubusercontent.com/{full}/{branch}/{p}", classify_name(p) or cat)
            for p in picked[:DISCOVER_FILES_PER_REPO]]


def discover(queries=None):
    """Поиск новых репозиториев по месяцам. Каждый репозиторий обрабатывается один раз."""
    search_pause = 2.0 if GITHUB_TOKEN else 7.0
    seen = known_repos()
    found = {}
    budget = DISCOVER_MAX_REPOS_TOTAL
    months = month_ranges(DISCOVER_MONTHS)

    for _cat_hint, q in (queries or DISCOVER_QUERIES):
        for start, end in months:
            if budget <= 0:
                break
            query = f"{q} pushed:{start}..{end}"
            data = gh_get("https://api.github.com/search/repositories",
                          {"q": query, "per_page": 30, "page": 1})
            time.sleep(search_pause)
            if not data:
                continue
            new = []
            for repo in data.get("items", []):
                full = repo["full_name"]
                if full in seen:
                    continue
                seen.add(full)
                hint = (full + " " + (repo.get("description") or "")).lower()
                cat = classify_name(hint) or "black"
                new.append((repo, cat))
            new = new[:budget]
            budget -= len(new)

            with ThreadPoolExecutor(max_workers=DISCOVER_WORKERS) as ex:
                futs = [ex.submit(repo_files, repo, cat) for repo, cat in new]
                for fut in as_completed(futs):
                    for url, cat in fut.result():
                        found[url] = cat
            print(f"  {query[:50]} → новых репо {len(new)}, источников всего {len(found)}")
        if budget <= 0:
            print("Достигнут лимит DISCOVER_MAX_REPOS_TOTAL")
            break
    return found


def append_sources(found):
    existing = set()
    if os.path.exists(SOURCES_FILE):
        with open(SOURCES_FILE, encoding="utf-8") as f:
            for l in f:
                if "|" in l and not l.strip().startswith("#"):
                    existing.add(l.split("|", 1)[1].strip())
    fresh = [(c, u) for u, c in found.items() if u not in existing]
    if fresh:
        with open(SOURCES_FILE, "a", encoding="utf-8") as f:
            for c, u in fresh:
                f.write(f"{c}|{u}\n")
    print(f"Новых источников добавлено: {len(fresh)}")


# ---------- основной сбор ----------

def ask_queries():
    """Спрашивает поисковые запросы у пользователя. quit — закончить ввод."""
    print("Введите поисковые запросы для GitHub, по одному в строке.")
    print("quit — закончить ввод.")
    qs = []
    while True:
        try:
            s = input("запрос> ").strip()
        except EOFError:
            break
        if s.lower() == "quit":
            break
        if s:
            qs.append(("", s))
    return qs


def main():
    if "--discover" in sys.argv:
        qs = ask_queries()
        if qs:
            append_sources(discover(qs))
        else:
            print("запросов нет, поиск пропущен")

    if not os.path.exists(SOURCES_FILE):
        print(f"Нет файла {SOURCES_FILE}")
        sys.exit(1)
    sources = list(dict.fromkeys(read_sources()))
    print(f"Источников: {len(sources)} "
          f"(black {sum(1 for c, _ in sources if c == 'black')}, "
          f"white {sum(1 for c, _ in sources if c == 'white')})")

    t0 = time.time()
    store = {}   # ключ -> {"raw": str, "cats": set}
    ok = fail = 0
    per_cat = {"black": 0, "white": 0}

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futures = {ex.submit(fetch_any, urls): (cat, urls) for cat, urls in sources}
        for i, fut in enumerate(as_completed(futures), 1):
            cat, urls = futures[fut]
            text, err, _used = fut.result()
            if err:
                fail += 1
                continue
            ok += 1
            for uri in extract(text):
                if not valid(uri):
                    continue
                k = key_of(uri)
                rec = store.setdefault(k, {"raw": uri, "cats": set()})
                rec["cats"].add(cat)
                per_cat[cat] += 1
            if i % 50 == 0 or i == len(futures):
                print(f"  {i}/{len(futures)} | уникальных {len(store)}")

    black, white = [], []
    for rec in store.values():
        if "black" in rec["cats"]:
            black.append(rec["raw"])
        if "white" in rec["cats"]:
            white.append(rec["raw"])

    with open(OUT_ALL, "w", encoding="utf-8") as f:
        f.write("\n".join(r["raw"] for r in store.values()) + "\n")
    with gzip.open(OUT_BLACK, "wt", encoding="utf-8") as f:
        f.write("\n".join(sorted(black)) + "\n")
    with gzip.open(OUT_WHITE, "wt", encoding="utf-8") as f:
        f.write("\n".join(sorted(white)) + "\n")

    stats = {
        "sources_ok": ok,
        "sources_failed": fail,
        "unique_total": len(store),
        "black": len(black),
        "white": len(white),
        "seconds": round(time.time() - t0),
        "updated": int(time.time()),
    }
    with open(OUT_STATS, "w", encoding="utf-8") as f:
        json.dump(stats, f, ensure_ascii=False, indent=2)

    print("─" * 50)
    print(f"Источников ок {ok}, с ошибкой {fail}")
    print(f"Уникальных: {len(store)} | чёрных {len(black)} | белых {len(white)}")
    print(f"Файлы: {OUT_ALL}, {OUT_BLACK}, {OUT_WHITE}")
    print(f"Время: {stats['seconds']} с")


if __name__ == "__main__":
    main()
