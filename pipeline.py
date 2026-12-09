"""Kernel trade prices: extract -> staging -> validate -> incremental load.

Щоденний запуск без аргументів:
  * дивиться в БД, яка остання завантажена дата, і бере вікно
    [остання_дата - LOOKBACK_DAYS ... сьогодні];
  * дати, які вже є в БД, пропускає (дані за минулі дні НЕ перезаписуються);
  * зібране кладе у staging-CSV, перевіряє, і лише потім одною транзакцією
    дописує в прод. Повторний запуск безпечний (unique-індекс + ON CONFLICT).

Разовий бекфіл:  python pipeline.py --from 2023-01-01
Без запису в БД: python pipeline.py --from 2026-06-09 --to 2026-06-16 --no-load

Дата, яку не вдалось отримати/перевірити (500, порожня відповідь тощо) —
пропускається з попередженням, це не помилка: прогін іде далі й завершується
успішно. Код виходу != 0 лише при реальних проблемах: не вдалось завантажити в
БД, або НЕ вдалась жодна дата взагалі (схоже на зміну сайту/блокування).
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

import requests
from bs4 import BeautifulSoup, Tag

# ==========================================
# 1. НАЛАШТУВАННЯ
# ==========================================
DEFAULT_START = date(2023, 1, 1)  # з якої дати починати, якщо таблиця порожня
LOOKBACK_DAYS = 7  # скільки днів назад перевіряти на пропуски (збої сервера тощо)

POST_URL = "https://trade.kernel.ua/wp-content/themes/trade/price-AXAX-new-2.php"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML,"
        " like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
    "Origin": "https://trade.kernel.ua",
    "Referer": "https://trade.kernel.ua/",
    "X-Requested-With": "XMLHttpRequest",
}
# Як і сам сайт: "-1" = фільтр не вибрано (усі значення)
FILTERS = {"Category": "-1", "Region": "-1", "Type": "-1"}

REQUEST_TIMEOUT = (10, 30)  # (connect, read), секунди
MAX_RETRIES = 3
RETRY_PAUSE = 3.0
PAUSE_BETWEEN_DAYS = 0.8

STAGING_DIR = Path(os.environ.get("STAGING_DIR", Path(__file__).resolve().parent / "staging"))
TABLE_NAME = "crop_agrotender"

COLUMNS = [
    "trade_date",
    "trade_time",
    "company",
    "crop",
    "basis_type",
    "price_producer",
    "price_intermediary",
    "price_non_vat_payer",
    "region",
    "transport",
]
PRICE_COLUMNS = ["price_producer", "price_intermediary", "price_non_vat_payer"]
PRICE_RE = re.compile(r"^\d+([.,]\d+)?$")
PRICE_WARN_RANGE = (500, 200_000)  # грн/т; поза діапазоном — лише попередження


# ==========================================
# 2. EXTRACT
# ==========================================
def safe_text(tag: Optional[Tag], class_name: Optional[str] = None) -> str:
    if tag is None:
        return ""
    if class_name:
        found = tag.find(class_=class_name)
        return found.get_text(strip=True) if isinstance(found, Tag) else ""
    return tag.get_text(strip=True)


def clean_price(val: str) -> str:
    return val.replace("\xa0", "").replace(" ", "").replace("—", "").strip()


def parse_html_response(html_text: str, date_str: str, time_str: str) -> list[dict]:
    soup = BeautifulSoup(html_text, "html.parser")
    records = []
    for title_block in soup.find_all("div", class_="price-table__title-wrap"):
        culture_elem = title_block.find("div", class_="price-table__title")
        culture = culture_elem.get_text(strip=True) if isinstance(culture_elem, Tag) else ""
        sect = title_block.find_next_sibling("div", class_="price-table__sect")
        if not isinstance(sect, Tag):
            continue
        for row in sect.find_all("div", class_="price-table__row"):
            if not isinstance(row, Tag):
                continue
            records.append(
                {
                    "trade_date": date_str,
                    "trade_time": time_str,
                    "company": safe_text(row.find("div", class_="td_type-val")),
                    "crop": culture,
                    "basis_type": safe_text(row.find("div", class_="td_type-label")),
                    "price_producer": clean_price(safe_text(row.find("div", class_="td_2"), "val")),
                    "price_intermediary": clean_price(safe_text(row.find("div", class_="td_3"), "val")),
                    "price_non_vat_payer": clean_price(safe_text(row.find("div", class_="td_4"), "val")),
                    "region": safe_text(row.find("div", class_="td_5"), "val"),
                    "transport": safe_text(row.find("div", class_="td_6"), "val"),
                }
            )
    return records


def post_with_retry(session: requests.Session, payload: dict) -> Optional[requests.Response]:
    """POST з ретраями на помилки мережі та HTTP 5xx. None — якщо не вийшло."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.post(POST_URL, data=payload, timeout=REQUEST_TIMEOUT)
            if resp.status_code < 500:
                return resp
            err = f"HTTP {resp.status_code}"
        except requests.RequestException as e:
            err = type(e).__name__
        if attempt < MAX_RETRIES:
            print(f"({err}, повтор {attempt}/{MAX_RETRIES - 1})", end=" ", flush=True)
            time.sleep(RETRY_PAUSE)
    return None


def fetch_day(session: requests.Session, day: date) -> tuple[str, list[dict]]:
    """Повертає ("ok", rows) / ("no_trades", []) / ("failed:<причина>", []).

    "no_trades" — сайт каже, що торгів не було (вихідний). Усе інше підозріле
    (500, порожня таблиця при наявних часах, зміна верстки) — "failed", щоб
    це не загубилось мовчки.
    """
    date_str = day.strftime("%d.%m.%Y")
    payload = {**FILTERS, "tDate": date_str, "tTime": ""}

    resp = post_with_retry(session, payload)
    if resp is None:
        return "failed:server", []

    times: list[str] = []
    m = re.search(r"time_array\s*=\s*'([^']+)'", resp.text)
    if m:
        try:
            times = json.loads(m.group(1))
        except ValueError:
            pass
    if not times or times == [""]:
        return "no_trades", []

    if "price-table__title-wrap" in resp.text:
        # Таблиця вже відповідає часу з tTime (найпізніший зріз).
        # times[-1] — найраніший час, він хибний.
        mt = re.search(r"tTime\s*=\s*'([^']*)'", resp.text)
        selected = mt.group(1) if mt and mt.group(1) else times[0]
        html = resp.text
    else:
        selected = times[0]
        resp2 = post_with_retry(session, {**payload, "tTime": selected})
        if resp2 is None:
            return "failed:server", []
        html = resp2.text

    rows = parse_html_response(html, date_str, selected)
    if not rows:
        return "failed:empty_table", []
    return "ok", rows


def extract(days: list[date]) -> tuple[list[dict], dict[date, str], int]:
    """Повертає (рядки, пропущені_дати, кількість_днів_без_торгів)."""
    session = requests.Session()
    session.headers.update(HEADERS)
    rows: list[dict] = []
    failed: dict[date, str] = {}
    no_trades = 0
    for i, day in enumerate(days, 1):
        print(f"[{day:%d.%m.%Y}] ({i}/{len(days)}) ", end="", flush=True)
        try:
            status, day_rows = fetch_day(session, day)
        except Exception as e:  # noqa: BLE001 — одна дата не повинна валити весь прогін
            status, day_rows = f"failed:{type(e).__name__}", []
        if status == "ok":
            rows.extend(day_rows)
            print(f"✓ {day_rows[0]['trade_time']}, рядків: {len(day_rows)}")
        elif status == "no_trades":
            no_trades += 1
            print("○ торгів не було")
        else:
            failed[day] = status
            print(f"✗ {status}")
        time.sleep(PAUSE_BETWEEN_DAYS)
    return rows, failed, no_trades


# ==========================================
# 3. STAGING + VALIDATE / TRANSFORM
# ==========================================
def write_staging(rows: list[dict], label: str) -> Optional[Path]:
    if not rows:
        return None
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    path = STAGING_DIR / f"staging_{label}.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows(rows)
    return path


def validate_transform(rows: list[dict]) -> tuple[list[tuple], dict[date, str], list[str]]:
    """Перевірки і перетворення. Повертає (чисті_рядки, відхилені_дати, попередження).

    Чисті рядки — кортежі у порядку COLUMNS, trade_date вже типу date.
    Якщо дата має хоч один невалідний рядок — відхиляється ВСЯ дата (щоб не
    завантажити день частково; він буде перезабраний наступним запуском).
    """
    by_day: dict[date, list[dict]] = {}
    rejected: dict[date, str] = {}
    warnings: list[str] = []

    for r in rows:
        try:
            d = datetime.strptime(r["trade_date"], "%d.%m.%Y").date()
        except ValueError:
            raise SystemExit(f"Невалідна дата у даних: {r['trade_date']!r} — зупинка")
        by_day.setdefault(d, []).append(r)

    clean: list[tuple] = []
    for d, day_rows in sorted(by_day.items()):
        problems = []
        seen: set[tuple] = set()
        day_clean: list[tuple] = []
        dups = 0
        for r in day_rows:
            if not r["company"] or not r["crop"]:
                problems.append("порожня компанія/культура")
                break
            prices = [r[c] for c in PRICE_COLUMNS]
            if not any(prices):
                problems.append("жодної ціни в рядку")
                break
            bad = [p for p in prices if p and not PRICE_RE.match(p)]
            if bad:
                problems.append(f"ціна не число: {bad[0]!r}")
                break
            for p in prices:
                if p and not PRICE_WARN_RANGE[0] <= float(p.replace(",", ".")) <= PRICE_WARN_RANGE[1]:
                    warnings.append(f"{d}: підозріла ціна {p} ({r['company']}, {r['crop']})")
            tup = (d,) + tuple(r[c] for c in COLUMNS[1:])
            if tup in seen:
                dups += 1
                continue
            seen.add(tup)
            day_clean.append(tup)
        if problems:
            rejected[d] = f"validation:{problems[0]}"
            continue
        if dups:
            warnings.append(f"{d}: прибрано {dups} повних дублікатів")
        clean.extend(day_clean)
    return clean, rejected, warnings


# ==========================================
# 4. LOAD (PostgreSQL)
# ==========================================
def db_config() -> dict:
    return {
        "host": os.environ["DB_HOST"],
        "port": int(os.environ.get("DB_PORT", "5432")),
        "dbname": os.environ["DB_NAME"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "sslmode": os.environ.get("DB_SSLMODE", "require"),
        "connect_timeout": 15,
        "client_encoding": "utf8",
    }


DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
    id                  SERIAL PRIMARY KEY,
    trade_date          DATE,
    trade_time          TEXT,
    company             TEXT,
    crop                TEXT,
    basis_type          TEXT,
    price_producer      TEXT,
    price_intermediary  TEXT,
    price_non_vat_payer TEXT,
    region              TEXT,
    transport           TEXT,
    inserted_at         TIMESTAMPTZ DEFAULT NOW()
);
"""
# Без цього індексу ON CONFLICT нічого не робить і повторний запуск дублює дані.
UNIQUE_INDEX = f"""
CREATE UNIQUE INDEX IF NOT EXISTS {TABLE_NAME}_uniq ON {TABLE_NAME}
    (trade_date, trade_time, company, crop, basis_type,
     price_producer, price_intermediary, price_non_vat_payer, region, transport);
"""


def ensure_schema(conn) -> None:
    import psycopg2

    with conn.cursor() as cur:
        cur.execute(DDL)
        try:
            cur.execute(UNIQUE_INDEX)
        except psycopg2.errors.UniqueViolation:
            conn.rollback()
            raise SystemExit(
                f"У таблиці {TABLE_NAME} вже є дублікати — unique-індекс не створити.\n"
                "Спершу очистіть таблицю від старих/дублюючих рядків (див. README), потім запустіть знову."
            )
    conn.commit()


def dates_in_db(conn, since: date) -> set[date]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT DISTINCT trade_date FROM {TABLE_NAME} WHERE trade_date >= %s", (since,))
        return {r[0] for r in cur.fetchall()}


def last_loaded_date(conn) -> Optional[date]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT MAX(trade_date) FROM {TABLE_NAME}")
        return cur.fetchone()[0]


def load(conn, clean: list[tuple]) -> int:
    """Одна транзакція: temp-staging у БД -> INSERT ... ON CONFLICT DO NOTHING.
    Або все, або нічого. Повертає кількість реально доданих рядків."""
    from psycopg2.extras import execute_values

    if not clean:
        return 0
    cols = ", ".join(COLUMNS)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TEMP TABLE stg (
                    trade_date DATE, trade_time TEXT, company TEXT, crop TEXT, basis_type TEXT,
                    price_producer TEXT, price_intermediary TEXT, price_non_vat_payer TEXT,
                    region TEXT, transport TEXT
                ) ON COMMIT DROP
                """
            )
            execute_values(cur, f"INSERT INTO stg ({cols}) VALUES %s", clean, page_size=1000)
            cur.execute(
                f"INSERT INTO {TABLE_NAME} ({cols}) SELECT {cols} FROM stg ON CONFLICT DO NOTHING"
            )
            inserted = cur.rowcount
        conn.commit()
        return inserted
    except Exception:
        conn.rollback()  # без цього з'єднання лишається у "aborted transaction"
        raise


# ==========================================
# 5. ОРКЕСТРАЦІЯ
# ==========================================
def parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from", dest="start", type=parse_date, help="початкова дата YYYY-MM-DD (бекфіл)")
    ap.add_argument("--to", dest="end", type=parse_date, default=date.today(), help="кінцева дата (за замовч. сьогодні)")
    ap.add_argument("--no-load", action="store_true", help="лише зібрати і перевірити (staging-CSV), без запису в БД")
    args = ap.parse_args(argv)

    conn = None
    done: set[date] = set()
    if not args.no_load:
        import psycopg2

        conn = psycopg2.connect(**db_config())
        ensure_schema(conn)

    # --- яке вікно дат брати ---
    if args.start:
        start = args.start
    elif conn is not None:
        last = last_loaded_date(conn)
        start = (last - timedelta(days=LOOKBACK_DAYS)) if last else DEFAULT_START
    else:
        start = args.end - timedelta(days=LOOKBACK_DAYS)
    if conn is not None:
        done = dates_in_db(conn, start)

    days = [start + timedelta(days=i) for i in range((args.end - start).days + 1)]
    todo = [d for d in days if d not in done]
    print(f"Вікно: {start} … {args.end}; у БД вже є {len(days) - len(todo)} дн., до завантаження {len(todo)}.\n")

    # --- extract -> staging ---
    rows, failed, no_trades = extract(todo)
    label = datetime.now().strftime("%Y%m%d_%H%M%S")
    staging_path = write_staging(rows, label)
    if staging_path:
        print(f"\nStaging: {staging_path} ({len(rows)} рядків)")

    # --- validate / transform ---
    clean, rejected, warnings = validate_transform(rows)
    failed.update(rejected)
    for w in warnings:
        print(f"⚠ {w}")

    # --- load ---
    inserted = 0
    if conn is not None:
        try:
            inserted = load(conn, clean)
        finally:
            conn.close()
        print(f"\nДодано в {TABLE_NAME}: {inserted} нових рядків (з {len(clean)} валідних).")
    else:
        print(f"\n--no-load: валідних рядків {len(clean)}, у БД нічого не писали.")

    if failed:
        print("\n⚠ Пропущено дат (даних немає або сайт не віддав) — це не помилка:")
        for d, why in sorted(failed.items()):
            print(f"   {d:%d.%m.%Y}  {why}")
        # Єдиний випадок, коли пропуски — проблема: не вийшло ВЗАГАЛІ нічого
        # (ні даних, ні "торгів не було"). Це схоже на зміну сайту чи блокування.
        if not clean and no_trades == 0:
            print("\n✗ Не вдалось отримати жодної дати — схоже на системну проблему.")
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
