# Siveo Parse — Kernel Trade Price Scraper

Щодня збирає ціни з [trade.kernel.ua](https://trade.kernel.ua) і **дописує** їх у PostgreSQL-таблицю `crop_agrotender`. Минулі дані не перезаписуються.

## Як це працює (`pipeline.py`)

```
extract  →  staging  →  validate/transform  →  load (prod)
```

1. **extract** — для кожної дати у вікні запитує сайт (фільтри `-1` = «усі», як у самого сайту).
2. **staging** — усе зібране пишеться у `staging/staging_<час>.csv` (у CI зберігається як artifact на 7 днів).
3. **validate** — дата, ціни числові, є компанія/культура, прибираються повні дублікати. Дата з невалідним рядком не завантажується взагалі.
4. **load** — одна транзакція: temp-таблиця → `INSERT … ON CONFLICT DO NOTHING`. Або все, або нічого.

**Інкрементальність.** Без аргументів скрипт бере вікно `[остання_дата_в_БД − 7 днів … сьогодні]` і **пропускає дати, які вже є в БД**. Тобто щодня реально обробляються нові дні + дні, що випали через збій сервера. Unique-індекс у БД додатково не дає створити дублі.

Дата, за яку сайт не віддав даних (500, порожня відповідь), просто пропускається з попередженням — це не помилка. Код виходу ≠ 0 (CI червоний) лише якщо запис у БД не вдався або не вдалась жодна дата взагалі (схоже на зміну сайту чи блокування).

## Запуск

```bash
pip install -r requirements.txt

# звичайний щоденний запуск (інкрементально)
python pipeline.py

# разовий бекфіл з певної дати
python pipeline.py --from 2023-01-01

# лише зібрати й перевірити, без запису в БД
python pipeline.py --from 2026-06-09 --to 2026-06-16 --no-load
```

Змінні середовища для БД: `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `DB_SSLMODE`.

## GitHub Actions

`.github/workflows/parse_and_load.yml`:
- щодня о 19:00 UTC (≈ 21:00–22:00 Київ) — інкрементальний запуск;
- вручну (Actions → Run workflow) — можна вказати `from_date` для бекфілу;
- на `push` **не запускається**.

Secrets (Settings → Secrets and variables → Actions): `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `DB_SSLMODE`.

> ⚠️ Ніколи не вписуйте хост/пароль напряму у файли репозиторію.

## Перший запуск на старій таблиці

Якщо в таблиці лишились рядки від старих невдалих запусків (дублі, переплутані дати), скрипт відмовиться створювати unique-індекс і підкаже це. Перевірте і очистіть:

```sql
SELECT count(*), min(trade_date), max(trade_date) FROM crop_agrotender;
-- якщо там лише сміття від старих запусків:
TRUNCATE crop_agrotender RESTART IDENTITY;
```

Потім разовий бекфіл: `python pipeline.py --from 2023-01-01`.

## Таблиця

```sql
CREATE TABLE crop_agrotender (
    id                  SERIAL PRIMARY KEY,
    trade_date          DATE,
    trade_time          TEXT,         -- час зрізу цін
    company             TEXT,
    crop                TEXT,
    basis_type          TEXT,
    price_producer      TEXT,         -- грн/т
    price_intermediary  TEXT,
    price_non_vat_payer TEXT,
    region              TEXT,
    transport           TEXT,
    inserted_at         TIMESTAMPTZ DEFAULT NOW()
);
-- + UNIQUE INDEX по всіх 10 колонках даних (створюється автоматично)
```
