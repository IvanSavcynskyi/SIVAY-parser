# Siveo Parse — Kernel Trade Price Scraper

Скрипт парсить ціни з [trade.kernel.ua](https://trade.kernel.ua) і зберігає їх у PostgreSQL таблицю `crop_agrotender`.

## Структура проєкту

```
оо.py               # Основний скрипт парсингу
requirements.txt    # Python залежності
.github/
  workflows/
    parse_and_load.yml  # GitHub Actions: запуск при пуші
```

## Запуск локально

```bash
pip install -r requirements.txt

export DB_HOST=database-prod.c7ikye2648ai.eu-north-1.rds.amazonaws.com
export DB_PORT=5432
export DB_NAME=postgres
export DB_USER=postgres
export DB_PASSWORD=YOUR_PASSWORD
export DB_SSLMODE=require

python оо.py
```

## GitHub Actions — налаштування Secrets

Перед першим пушем додайте ці секрети у **Settings → Secrets and variables → Actions**:

| Secret name   | Значення                                               |
|---------------|--------------------------------------------------------|
| `DB_HOST`     | `database-prod.c7ikye2648ai.eu-north-1.rds.amazonaws.com` |
| `DB_PORT`     | `5432`                                                 |
| `DB_NAME`     | `postgres`                                             |
| `DB_USER`     | `postgres`                                             |
| `DB_PASSWORD` | ваш пароль                                             |
| `DB_SSLMODE`  | `require`                                              |

> ⚠️ **Ніколи не вписуйте пароль напряму у файли репозиторію!**

## Таблиця в БД

```sql
CREATE TABLE IF NOT EXISTS crop_agrotender (
    id                  SERIAL PRIMARY KEY,
    trade_date          DATE,         -- дата торгів
    trade_time          TEXT,         -- час оновлення цін
    company             TEXT,         -- підприємство
    crop                TEXT,         -- культура
    basis_type          TEXT,         -- тип базису
    price_producer      TEXT,         -- ціна для виробників, грн/т
    price_intermediary  TEXT,         -- ціна для посередників, грн/т
    price_non_vat_payer TEXT,         -- ціна для неплатників ПДВ, грн/т
    region              TEXT,         -- область
    transport           TEXT,         -- транспорт
    inserted_at         TIMESTAMPTZ DEFAULT NOW()
);
```

Якщо таблиця вже існує зі старими (транслітерованими) назвами колонок, скрипт **автоматично перейменує** їх при запуску.

Таблиця створюється **автоматично** при першому запуску скрипту.
