#!/usr/bin/env python3
"""
fetch_recipes.py — Скрипт для разведки и выгрузки данных с MCP-сервера ВкусВилла.

ВАЖНАЯ ОГОВОРКА:
MCP-сервер ВкусВилла (mcp001.vkusvill.ru) содержит ТОВАРЫ, а не РЕЦЕПТЫ.
Рецепты находятся на vkusvill.ru/media/recipes/ (журнал «ЩИ»), но не доступны через MCP.

Этот скрипт:
1. Подключается к официальному MCP-серверу ВкусВилла.
2. Ищет продукты по заданным запросам.
3. Выгружает детальную информацию о каждом продукте (включая КБЖУ).
4. Сохраняет результат в recipes_dump.json (в нашем целевом формате).
5. Логирует, каких полей не хватает.

ЗАПУСК:
    pip install mcp httpx
    python3 fetch_recipes.py

    # Или с кастомными запросами:
    QUERIES="курица,рыба,овощи" python3 fetch_recipes.py
"""

import asyncio
import json
import logging
import os
import sys
from datetime import datetime
from typing import Any

# MCP client library (pip install mcp)
try:
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client
except ImportError:
    print("ERROR: Не установлена библиотека mcp. Запустите: pip install mcp")
    sys.exit(1)

# ── Конфигурация ──────────────────────────────────────────────────────────────

MCP_URL = "https://mcp001.vkusvill.ru/mcp"

# Поисковые запросы для выгрузки продуктов
DEFAULT_QUERIES = [
    "курица", "рыба", "овощи", "завтрак", "ужин",
    "говядина", "лосось", "творог", "гречка", "салат"
]

OUTPUT_FILE = "recipes_dump.json"
LOG_FILE = "fetch_recipes.log"

# ── Логирование ───────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
    ],
)
log = logging.getLogger(__name__)

# ── Целевой формат для FITSPO КЛУБ ───────────────────────────────────────────

def map_product_to_fitspo_format(raw: dict) -> dict:
    """
    Маппинг сырого ответа MCP → целевой формат каталога FITSPO КЛУБ.
    Поля, которых нет в MCP, помечаются как None + логируются.
    """
    missing_fields = []

    def get_field(data: dict, *keys, default=None):
        """Безопасное получение вложенного поля."""
        val = data
        for key in keys:
            if not isinstance(val, dict):
                return default
            val = val.get(key, default)
        return val if val is not None else default

    # Поля, доступные из MCP (товарные данные)
    product_id = get_field(raw, "xml_id") or get_field(raw, "id")
    name = get_field(raw, "name")
    image_url = get_field(raw, "images", 0) or get_field(raw, "image")
    source_url = get_field(raw, "url")

    kbzhu = get_field(raw, "kbzhu") or {}
    calories_per_100g = get_field(kbzhu, "calories")
    protein_per_100g = get_field(kbzhu, "protein")
    fat_per_100g = get_field(kbzhu, "fat")
    carbs_per_100g = get_field(kbzhu, "carbohydrates")
    composition = get_field(raw, "composition")

    # Поля, которых нет в MCP → логируем
    recipe_fields_missing = {
        "cooking_time_minutes": None,
        "servings": None,
        "steps": None,
        "ingredients_structured": None,
        "tags": None,
        "difficulty": None,
        "allergens": None,
        "kbzhu_per_serving": None,
    }
    missing_fields = list(recipe_fields_missing.keys())

    if missing_fields:
        log.warning(
            "Продукт '%s' (id=%s): отсутствуют поля рецепта: %s",
            name, product_id, ", ".join(missing_fields)
        )

    return {
        # ── Идентификация ──────────────────────────────────────────────
        "id": product_id,
        "source": "vkusvill_mcp_product",
        "source_url": source_url,
        "fetched_at": datetime.utcnow().isoformat() + "Z",

        # ── Название ───────────────────────────────────────────────────
        "title": name,

        # ── Медиа ──────────────────────────────────────────────────────
        "image_url": image_url,

        # ── Рецептурные поля (ОТСУТСТВУЮТ в MCP) ───────────────────────
        "cooking_time_minutes": None,         # ❌ нет в MCP
        "servings": None,                     # ❌ нет в MCP
        "difficulty": None,                   # ❌ нет в MCP
        "tags": get_field(raw, "category", "name"),  # ⚠️ только категория магазина

        # ── Ингредиенты ────────────────────────────────────────────────
        "ingredients_raw_composition": composition,  # ⚠️ строка с этикетки, не рецептурный список
        "ingredients_structured": None,       # ❌ нет в MCP

        # ── КБЖУ (на 100г продукта, не на порцию блюда) ───────────────
        "kbzhu_per_100g": {
            "calories": calories_per_100g,
            "protein": protein_per_100g,
            "fat": fat_per_100g,
            "carbohydrates": carbs_per_100g,
            "note": "Значения на 100г сырого продукта (не готового блюда)"
        },
        "kbzhu_per_serving": None,            # ❌ нет в MCP (нет понятия «порция»)

        # ── Пошаговое приготовление ────────────────────────────────────
        "steps": None,                        # ❌ нет в MCP

        # ── Аллергены ──────────────────────────────────────────────────
        "allergens": None,                    # ❌ неструктурированно в MCP

        # ── Сырые данные товара ────────────────────────────────────────
        "_raw_product": raw,
        "_missing_recipe_fields": missing_fields,
    }


# ── MCP Client ────────────────────────────────────────────────────────────────

async def search_products(session: ClientSession, query: str, page: int = 1) -> list[dict]:
    """Поиск продуктов через MCP-инструмент vkusvill_products_search."""
    log.info("Поиск: '%s' (страница %d)", query, page)
    result = await session.call_tool(
        "vkusvill_products_search",
        arguments={"q": query, "page": page, "sort": "popularity"}
    )

    # Ответ приходит как JSON-строка в content[0].text
    raw_text = result.content[0].text if result.content else "{}"
    data = json.loads(raw_text)
    products = data.get("products", [])
    log.info("  → Найдено %d продуктов", len(products))
    return products


async def get_product_details(session: ClientSession, product_id: str) -> dict:
    """Получение детальной информации о продукте через vkusvill_product_details."""
    log.info("  Детали продукта id=%s", product_id)
    result = await session.call_tool(
        "vkusvill_product_details",
        arguments={"product_id": product_id}
    )
    raw_text = result.content[0].text if result.content else "{}"
    return json.loads(raw_text)


async def fetch_all_products(queries: list[str]) -> list[dict]:
    """Основной цикл: подключение к MCP → поиск → детали → маппинг."""
    seen_ids: set[str] = set()
    fitspo_records: list[dict] = []

    log.info("Подключение к MCP: %s", MCP_URL)
    try:
        async with streamablehttp_client(MCP_URL) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                log.info("✅ MCP-сессия инициализирована")

                # Получаем список инструментов
                tools = await session.list_tools()
                log.info("Доступные инструменты: %s", [t.name for t in tools.tools])

                # Поиск по каждому запросу
                for query in queries:
                    products = await search_products(session, query)

                    for product in products:
                        product_id = str(product.get("xml_id") or product.get("id", ""))
                        if not product_id or product_id in seen_ids:
                            continue
                        seen_ids.add(product_id)

                        # Получаем детали (с КБЖУ)
                        try:
                            details = await get_product_details(session, product_id)
                            # Мёржим базовые данные поиска с деталями
                            merged = {**product, **details}
                        except Exception as e:
                            log.warning("    Ошибка деталей для %s: %s", product_id, e)
                            merged = product

                        fitspo_record = map_product_to_fitspo_format(merged)
                        fitspo_records.append(fitspo_record)

                    # Небольшая пауза между запросами
                    await asyncio.sleep(0.5)

    except Exception as e:
        log.error("Ошибка подключения к MCP: %s", e)
        raise

    return fitspo_records


# ── Статистика и отчёт ────────────────────────────────────────────────────────

def print_missing_fields_report(records: list[dict]) -> None:
    """Отчёт о том, каких полей не хватает."""
    total = len(records)
    if total == 0:
        return

    field_counts: dict[str, int] = {}
    for record in records:
        for field in record.get("_missing_recipe_fields", []):
            field_counts[field] = field_counts.get(field, 0) + 1

    log.info("\n" + "="*60)
    log.info("ОТЧЁТ О НЕДОСТАЮЩИХ ПОЛЯХ (из %d записей):", total)
    log.info("="*60)
    for field, count in sorted(field_counts.items(), key=lambda x: -x[1]):
        pct = 100 * count / total
        log.info("  %-40s %d/%d (%.0f%%)", field, count, total, pct)
    log.info("="*60)
    log.info("ВЫВОД: MCP-сервер ВкусВилла не предоставляет рецептные данные.")
    log.info("Для раздела рецептов FITSPO КЛУБ необходим другой источник.")


# ── Точка входа ───────────────────────────────────────────────────────────────

async def main():
    queries_env = os.environ.get("QUERIES", "")
    queries = [q.strip() for q in queries_env.split(",") if q.strip()] if queries_env else DEFAULT_QUERIES

    log.info("Запуск выгрузки. Запросы: %s", queries)
    log.info("Выходной файл: %s", OUTPUT_FILE)

    records = await fetch_all_products(queries)

    # Сохраняем результат
    output = {
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "source": "vkusvill_mcp",
        "mcp_url": MCP_URL,
        "warning": (
            "Это продуктовые данные (ТОВАРЫ), а не рецепты. "
            "MCP-сервер ВкусВилла не содержит рецептов с пошаговыми инструкциями."
        ),
        "total_products": len(records),
        "products": records,
    }

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    log.info("✅ Сохранено %d записей в %s", len(records), OUTPUT_FILE)
    print_missing_fields_report(records)


if __name__ == "__main__":
    asyncio.run(main())
