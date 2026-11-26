from datetime import date, timedelta
import json
import os
import re
import time
from typing import Optional
from bs4 import BeautifulSoup, Tag
import pandas as pd
import requests
import psycopg2
from psycopg2.extras import execute_values

# ==========================================
# 1. НАЛАШТУВАННЯ ДІАПАЗОНУ ДАТ
# ==========================================
START_DATE = date(2023, 1, 1)
END_DATE = date(2026, 9, 1)

POST_URL = (
    "https://trade.kernel.ua/wp-content/themes/trade/price-AXAX-new-2.php"
)

# Заголовки браузера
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

# Фільтри точно з вашого Form Data (зі скріншоту):
DEFAULT_CATEGORY = " , "
DEFAULT_REGION = (
    " , Одеська, Київська, Хмельницька, Миколаївська, Кіровоградська, Полтавська, Харківська, Черкаська, Дніпропетровська"
)
DEFAULT_TYPE = " , "

# ==========================================
# 2. НАЛАШТУВАННЯ БАЗИ ДАНИХ (з ENV змінних)
# ==========================================
DB_CONFIG = {
    "host":     os.environ["DB_HOST"],
    "port":     int(os.environ.get("DB_PORT", "5432")),
    "dbname":   os.environ["DB_NAME"],
    "user":     os.environ["DB_USER"],
    "password": os.environ["DB_PASSWORD"],
    "sslmode":  os.environ.get("DB_SSLMODE", "require"),
}

TABLE_NAME = "crop_agrotender"


def get_db_connection():
    """Створює та повертає підключення до PostgreSQL."""
    return psycopg2.connect(**DB_CONFIG)


# Старі (транслітеровані) назви колонок → нові англійські
COLUMN_RENAMES = {
    "data":          "trade_date",
    "chas":          "trade_time",
    "pidpryiemstvo": "company",
    "kultura":       "crop",
    "typ_bazysu":    "basis_type",
    "tsina_vyrobn":  "price_producer",
    "tsina_posered": "price_intermediary",
    "tsina_nepdat":  "price_non_vat_payer",
    "oblast":        "region",
}


def ensure_table_exists(conn):
    """Створює таблицю crop_agrotender, якщо вона ще не існує,
    і перейменовує старі колонки на англійські, якщо таблиця вже була."""
    ddl = f"""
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
    with conn.cursor() as cur:
        cur.execute(ddl)
        cur.execute(
            """
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = current_schema() AND table_name = %s
            """,
            (TABLE_NAME,),
        )
        existing = {row[0] for row in cur.fetchall()}
        for old, new in COLUMN_RENAMES.items():
            if old in existing and new not in existing:
                cur.execute(
                    f'ALTER TABLE {TABLE_NAME} RENAME COLUMN "{old}" TO "{new}"'
                )
                print(f"  ↳ колонку '{old}' перейменовано на '{new}'")
    conn.commit()
    print(f"✓ Таблиця '{TABLE_NAME}' перевірена / створена.")


def insert_rows(conn, rows: list[dict]):
    """Вставляє список рядків у таблицю crop_agrotender."""
    if not rows:
        return

    sql = f"""
        INSERT INTO {TABLE_NAME}
            (trade_date, trade_time, company, crop, basis_type,
             price_producer, price_intermediary, price_non_vat_payer,
             region, transport)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    values = [
        (
            r["trade_date"],
            r["trade_time"],
            r["company"],
            r["crop"],
            r["basis_type"],
            r["price_producer"],
            r["price_intermediary"],
            r["price_non_vat_payer"],
            r["region"],
            r["transport"],
        )
        for r in rows
    ]
    with conn.cursor() as cur:
        execute_values(cur, sql, values)
    conn.commit()


# ==========================================
# 3. ФУНКЦІЇ ПАРСИНГУ
# ==========================================
def safe_text(tag: Optional[Tag], class_name: Optional[str] = None) -> str:
    """Безпечно дістає текст, щоб у VS Code / Pylance не було червоних помилок."""
    if tag is None:
        return ""
    if class_name:
        found = tag.find(class_=class_name)
        if isinstance(found, Tag):
            return found.get_text(strip=True)
        return ""
    return tag.get_text(strip=True)


def clean_price(val: str) -> str:
    """Очищує ціни від пробілів, &mdash; та нерозривних пробілів."""
    return (
        val.replace("\xa0", "")
        .replace(" ", "")
        .replace("—", "")
        .replace("&mdash;", "")
        .strip()
    )


def parse_html_response(
    html_text: str, current_date_str: str, current_time_str: str
) -> list[dict]:
    """Парсить блоки price-table__title-wrap та price-table__row з HTML відповіді."""
    soup = BeautifulSoup(html_text, "html.parser")
    records = []

    titles = soup.find_all("div", class_="price-table__title-wrap")

    for title_block in titles:
        culture_elem = title_block.find("div", class_="price-table__title")
        culture = (
            culture_elem.get_text(strip=True)
            if isinstance(culture_elem, Tag)
            else ""
        )

        sect = title_block.find_next_sibling("div", class_="price-table__sect")
        if not isinstance(sect, Tag):
            continue

        for row in sect.find_all("div", class_="price-table__row"):
            if not isinstance(row, Tag):
                continue

            loc_type = safe_text(row.find("div", class_="td_type-label"))
            company_name = safe_text(row.find("div", class_="td_type-val"))

            price_prod = safe_text(row.find("div", class_="td_2"), "val")
            price_brok = safe_text(row.find("div", class_="td_3"), "val")
            price_nvat = safe_text(row.find("div", class_="td_4"), "val")

            region = safe_text(row.find("div", class_="td_5"), "val")
            transport = safe_text(row.find("div", class_="td_6"), "val")

            records.append(
                {
                    "trade_date": current_date_str,
                    "trade_time": current_time_str,
                    "company": company_name,
                    "crop": culture,
                    "basis_type": loc_type,
                    "price_producer": clean_price(price_prod),
                    "price_intermediary": clean_price(price_brok),
                    "price_non_vat_payer": clean_price(price_nvat),
                    "region": region,
                    "transport": transport,
                }
            )

    return records


# ==========================================
# 4. ОСНОВНИЙ ЦИКЛ ВИВАНТАЖЕННЯ
# ==========================================
session = requests.Session()
session.headers.update(HEADERS)

all_rows = []
curr_date = START_DATE

print(f"Початок вивантаження цін з {START_DATE} по {END_DATE}...\n")

# Підключаємось до БД і переконуємось, що таблиця існує
conn = get_db_connection()
ensure_table_exists(conn)

while curr_date <= END_DATE:
    date_str = curr_date.strftime("%d.%m.%Y")
    print(f"[{date_str}] Обробка...", end=" ")

    payload = {
        "Category": DEFAULT_CATEGORY,
        "Region": DEFAULT_REGION,
        "Type": DEFAULT_TYPE,
        "tDate": date_str,
        "tTime": "",
    }

    try:
        resp = session.post(POST_URL, data=payload, timeout=15)

        time_match = re.search(r"time_array\s*=\s*'([^']+)'", resp.text)
        times = []
        if time_match:
            try:
                times = json.loads(time_match.group(1))
            except Exception:
                pass

        if not times or times == [""]:
            print("○ Вихідний або торгів не було")
            curr_date += timedelta(days=1)
            time.sleep(0.4)
            continue

        selected_time = times[-1]

        if "price-table__title-wrap" in resp.text:
            day_records = parse_html_response(resp.text, date_str, selected_time)
        else:
            payload["tTime"] = selected_time
            resp_time = session.post(POST_URL, data=payload, timeout=15)
            day_records = parse_html_response(
                resp_time.text, date_str, selected_time
            )

        # Записуємо рядки одразу в PostgreSQL
        insert_rows(conn, day_records)
        all_rows.extend(day_records)
        print(f"✓ Успішно! Час: {selected_time}, рядків: {len(day_records)}")

    except Exception as e:
        print(f"✗ Помилка: {e}")

    time.sleep(0.8)
    curr_date += timedelta(days=1)

conn.close()

print(f"\n{'='*45}")
print(f"Завершено. Всього записано рядків: {len(all_rows)}")
print(f"Таблиця: {TABLE_NAME} у базі {DB_CONFIG['dbname']} на {DB_CONFIG['host']}")