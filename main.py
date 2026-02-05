
    # DATABASE_URL = "postgresql://postgres:mypassword@localhost:5432/postgres"
"""
Упрощенный сервис диалогов для демонстрации Hot Tenant Problem в Citus
Один файл, минимальные зависимости - ИСПРАВЛЕННАЯ ВЕРСИЯ
"""

import asyncio
import hashlib
import json
import random
import time
from datetime import datetime
from typing import Dict, List, Optional, Any
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException, Query, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import uvicorn
import os

# ================ НАСТРОЙКИ ================
class Settings:
    """Настройки приложения"""
    DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:mypassword@localhost:5432/postgres")
    SHARD_STRATEGY = os.environ.get("SHARD_STRATEGY", "tenant_id") # tenant_id, composite, message_hash
    HOT_TENANT_ID = 1  # ID горячего тенанта для демонстрации
    CACHE_TTL = 300  # 5 минут
    API_PREFIX = "/api/v1"

settings = Settings()

# ================ PYDANTIC МОДЕЛИ ================
class TenantCreate(BaseModel):
    """Создание тенанта"""
    name: str
    is_hot: bool = False

class DialogCreate(BaseModel):
    """Создание диалога"""
    tenant_id: int
    title: str

class MessageCreate(BaseModel):
    """Создание сообщения"""
    dialog_id: int
    user_id: int
    content: str
    tenant_id: Optional[int] = None

class TrafficSimulation(BaseModel):
    """Симуляция трафика"""
    hot_tenant_id: int = Field(default=settings.HOT_TENANT_ID)
    requests: int = Field(default=100, ge=1, le=1000)
    background: bool = False

# ================ БАЗА ДАННЫХ ================
class Database:
    """Упрощенный менеджер базы данных"""
    
    def __init__(self, database_url: str):
        self.database_url = database_url
        self.pool = None
    
    async def connect(self):
        """Подключение к базе данных"""
        self.pool = await asyncpg.create_pool(
            self.database_url,
            min_size=5,
            max_size=20
        )
        await self.init_database()
    
    async def disconnect(self):
        """Отключение от базы данных"""
        if self.pool:
            await self.pool.close()
    
    @asynccontextmanager
    async def get_connection(self):
        """Контекстный менеджер для подключения"""
        async with self.pool.acquire() as connection:
            yield connection
    
    async def init_database(self):
        """Инициализация базы данных"""
        async with self.get_connection() as conn:
            # Включаем расширение Citus
            await conn.execute("CREATE EXTENSION IF NOT EXISTS citus;")
            
            # Создаем НЕ распределенные таблицы (reference таблицы)
            await self.create_reference_tables(conn)
            
            # Создаем и распределяем таблицу messages
            await self.create_and_distribute_messages_table(conn)
    
    async def create_reference_tables(self, conn):
        """Создание reference таблиц (не распределенных)"""
        # Таблица тенантов
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS tenants (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                is_hot BOOLEAN DEFAULT FALSE,
                created_at TIMESTAMP DEFAULT NOW()
            );
        """)
        
        # Таблица диалогов
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS dialogs (
                id SERIAL PRIMARY KEY,
                tenant_id INTEGER NOT NULL,
                title TEXT,
                created_at TIMESTAMP DEFAULT NOW(),
                last_message_at TIMESTAMP DEFAULT NOW()
            );
        """)
        
        # Таблица пользователей
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL UNIQUE,
                email TEXT,
                created_at TIMESTAMP DEFAULT NOW()
            );
        """)
        
        # Создаем пару тестовых пользователей
        await conn.execute("""
            INSERT INTO users (username, email) 
            VALUES 
                ('user1', 'user1@example.com'),
                ('user2', 'user2@example.com')
            ON CONFLICT (username) DO NOTHING;
        """)
    
    async def create_and_distribute_messages_table(self, conn):
        """Создание и распределение таблицы messages"""
        # Сначала удаляем таблицу если она существует
        try:
            await conn.execute("DROP TABLE IF EXISTS messages CASCADE;")
        except:
            pass
        
        # Создаем таблицу messages БЕЗ первичного ключа, который зависит от колонки шардинга
        await conn.execute("""
            CREATE TABLE messages (
                id BIGSERIAL,
                dialog_id INTEGER NOT NULL,
                tenant_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                content TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT NOW(),
                composite_shard_key TEXT,
                message_hash TEXT
            );
        """)
        
        # Настраиваем шардинг
        await self.setup_sharding(conn)
    
    async def setup_sharding(self, conn):
        """Настройка шардинга"""
        # Сначала убедимся что таблица не распределена
        try:
            await conn.execute("SELECT undistribute_table('messages');")
        except:
            pass
        
        print(f"\n🎯 Настройка шардинга: {settings.SHARD_STRATEGY}")
        
        if settings.SHARD_STRATEGY == "tenant_id":
            # Шардинг по tenant_id - вызывает Hot Tenant Problem
            await conn.execute("""
                SELECT create_distributed_table(
                    'messages', 
                    'tenant_id',
                    colocate_with => 'none'
                );
            """)
            print("🔴 Стратегия: tenant_id - Hot Tenant Problem гарантирован")
            
        elif settings.SHARD_STRATEGY == "composite":
            # Сначала создаем таблицу с композитным ключом
            await conn.execute("""
                ALTER TABLE messages 
                ADD COLUMN IF NOT EXISTS composite_shard_key TEXT;
            """)
            
            # Шардинг по композитному ключу
            await conn.execute("""
                SELECT create_distributed_table(
                    'messages', 
                    'composite_shard_key',
                    colocate_with => 'none'
                );
            """)
            print("🟡 Стратегия: composite - лучшее распределение")
            
        elif settings.SHARD_STRATEGY == "message_hash":
            # Добавляем колонку для хэша
            await conn.execute("""
                ALTER TABLE messages 
                ADD COLUMN IF NOT EXISTS message_hash TEXT;
            """)
            
            # Шардинг по хэшу сообщения
            await conn.execute("""
                SELECT create_distributed_table(
                    'messages', 
                    'message_hash',
                    colocate_with => 'none'
                );
            """)
            print("🟢 Стратегия: message_hash - равномерное распределение")
        
        # Создаем индексы ПОСЛЕ распределения таблицы
        await self.create_indexes(conn)
    
    async def create_indexes(self, conn):
        """Создание индексов для распределенной таблицы"""
        # Индекс для часто используемых запросов
        if settings.SHARD_STRATEGY == "tenant_id":
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_messages_tenant_dialog 
                ON messages(tenant_id, dialog_id, created_at DESC);
            """)
        elif settings.SHARD_STRATEGY == "composite":
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_messages_composite 
                ON messages(composite_shard_key, created_at DESC);
            """)
        else:  # message_hash
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_messages_dialog_created 
                ON messages(dialog_id, created_at DESC);
            """)
        
        # Общий индекс для времени создания
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_created 
            ON messages(created_at DESC);
        """)
    
    async def create_tenant(self, name: str, is_hot: bool = False) -> Dict:
        """Создание тенанта"""
        async with self.get_connection() as conn:
            result = await conn.fetchrow("""
                INSERT INTO tenants (name, is_hot) 
                VALUES ($1, $2) 
                RETURNING id, name, is_hot, created_at;
            """, name, is_hot)
            
            # Делаем таблицу тенантов reference таблицей
            try:
                await conn.execute("SELECT create_reference_table('tenants');")
            except:
                pass
            
            return dict(result)
    
    async def create_dialog(self, tenant_id: int, title: str) -> Dict:
        """Создание диалога"""
        async with self.get_connection() as conn:
            result = await conn.fetchrow("""
                INSERT INTO dialogs (tenant_id, title) 
                VALUES ($1, $2) 
                RETURNING id, tenant_id, title, created_at;
            """, tenant_id, title)
            
            # Делаем таблицу диалогов reference таблицей
            try:
                await conn.execute("SELECT create_reference_table('dialogs');")
            except:
                pass
            
            return dict(result)
    
    async def send_message(self, dialog_id: int, user_id: int, content: str, tenant_id: Optional[int] = None) -> Dict:
        """Отправка сообщения"""
        async with self.get_connection() as conn:
            # Получаем tenant_id из диалога если не указан
            if tenant_id is None:
                dialog = await conn.fetchrow(
                    "SELECT tenant_id FROM dialogs WHERE id = $1;",
                    dialog_id
                )
                if not dialog:
                    raise ValueError("Dialog not found")
                tenant_id = dialog['tenant_id']
            
            # Вычисляем шардинговые ключи
            composite_key = f"{tenant_id}_{dialog_id % 3}"
            message_hash = hashlib.sha256(
                f"{int(time.time())}_{random.randint(1, 1000000)}".encode()
            ).hexdigest()
            
            # Генерируем ID на основе времени для уникальности
            message_id = int(time.time() * 1000) * 1000 + random.randint(0, 999)
            
            # Вставляем сообщение
            result = await conn.fetchrow("""
                INSERT INTO messages 
                (id, dialog_id, tenant_id, user_id, content, composite_shard_key, message_hash) 
                VALUES ($1, $2, $3, $4, $5, $6, $7) 
                RETURNING id, dialog_id, tenant_id, user_id, content, created_at;
            """, message_id, dialog_id, tenant_id, user_id, content, composite_key, message_hash)
            
            # Обновляем время последнего сообщения
            await conn.execute("""
                UPDATE dialogs 
                SET last_message_at = NOW() 
                WHERE id = $1;
            """, dialog_id)
            
            return dict(result)
    
    async def get_dialog_messages(self, dialog_id: int, page: int = 1, page_size: int = 50) -> Dict:
        """Получение сообщений диалога"""
        async with self.get_connection() as conn:
            # Получаем информацию о диалоге
            dialog = await conn.fetchrow("""
                SELECT d.*, t.is_hot 
                FROM dialogs d 
                LEFT JOIN tenants t ON d.tenant_id = t.id 
                WHERE d.id = $1;
            """, dialog_id)
            
            if not dialog:
                raise ValueError("Dialog not found")
            
            # Пагинация
            offset = (page - 1) * page_size
            
            # Время начала запроса
            start_time = time.time()
            
            # Запрос сообщений - ВНИМАНИЕ: при шардинге это может быть медленно!
            messages = await conn.fetch("""
                SELECT * FROM messages 
                WHERE dialog_id = $1 
                ORDER BY created_at DESC 
                LIMIT $2 OFFSET $3;
            """, dialog_id, page_size, offset)
            
            query_time = time.time() - start_time
            
            # Общее количество
            total = await conn.fetchval("""
                SELECT COUNT(*) FROM messages 
                WHERE dialog_id = $1;
            """, dialog_id)
            
            return {
                'dialog_id': dialog_id,
                'tenant_id': dialog['tenant_id'],
                'is_hot_tenant': dialog.get('is_hot', False),
                'total_messages': total,
                'page': page,
                'page_size': page_size,
                'query_time_ms': round(query_time * 1000, 2),
                'messages': [dict(m) for m in messages],
                'sharding_strategy': settings.SHARD_STRATEGY,
                'query_hint': self._get_query_hint(dialog.get('is_hot', False)),
                'warning': self._get_warning_message(settings.SHARD_STRATEGY, dialog_id)
            }
    
    def _get_query_hint(self, is_hot: bool) -> str:
        """Подсказка о производительности запроса"""
        if settings.SHARD_STRATEGY == 'tenant_id':
            if is_hot:
                return "⚠️ HOT TENANT: Все запросы идут на один шард!"
            else:
                return "✅ Нормальный тенант: Запросы изолированы"
        
        elif settings.SHARD_STRATEGY == 'composite':
            return "🟡 Композитный ключ: Распределение между шардами"
        
        else:  # message_hash
            return "🟢 Хэш-шардинг: Равномерное распределение, но запросы сканируют все шарды"
    
    def _get_warning_message(self, strategy: str, dialog_id: int) -> str:
        """Предупреждение о проблемах шардинга"""
        if strategy == 'message_hash':
            return f"⚠️ Запрос по dialog_id={dialog_id} сканирует ВСЕ шарды!"
        elif strategy == 'composite':
            return f"🟡 Запрос по dialog_id={dialog_id} сканирует несколько шардов"
        else:
            return f"✅ Запрос по dialog_id={dialog_id} идет на один шард (если tenant_id тот же)"
    
    async def get_shard_distribution(self) -> Dict:
        """Получение информации о распределении шардов"""
        async with self.get_connection() as conn:
            try:
                # Получаем информацию о шардах
                shards = await conn.fetch("""
                    SELECT 
                        shardid,
                        nodename,
                        nodeport,
                        shard_size,
                        table_name
                    FROM citus_shards 
                    WHERE table_name = 'messages'::regclass::oid
                    ORDER BY shard_size DESC;
                """)
                
                # Если нет данных о шардах, проверяем является ли таблица распределенной
                if not shards:
                    is_distributed = await conn.fetchval("""
                        SELECT COUNT(*) FROM citus_tables 
                        WHERE table_name = 'messages'::regclass::oid;
                    """)
                    
                    if is_distributed == 0:
                        return {
                            'status': 'not_distributed',
                            'message': 'Таблица messages не распределена',
                            'strategy': settings.SHARD_STRATEGY
                        }
                
                distribution = []
                total_size = 0
                
                for shard in shards:
                    shard_info = dict(shard)
                    distribution.append(shard_info)
                    total_size += shard_info.get('shard_size', 0)
                
                # Анализ дисбаланса
                if distribution and len(distribution) > 0:
                    avg_size = total_size / len(distribution)
                    max_size = max(s.get('shard_size', 0) for s in distribution)
                    imbalance = max_size / avg_size if avg_size > 0 else 1
                    
                    status = "✅ Сбалансировано"
                    if imbalance > 3:
                        status = "🔴 Критический дисбаланс!"
                    elif imbalance > 2:
                        status = "⚠️ Дисбаланс (рекомендуется решардинг)"
                    elif imbalance > 1.5:
                        status = "🟡 Небольшой дисбаланс"
                else:
                    imbalance = 1
                    status = "ℹ️ Нет данных о распределении"
                
                return {
                    'strategy': settings.SHARD_STRATEGY,
                    'total_shards': len(distribution),
                    'distribution': distribution,
                    'imbalance_factor': round(imbalance, 2),
                    'status': status,
                    'total_size_bytes': total_size
                }
                
            except Exception as e:
                return {
                    'error': str(e),
                    'strategy': settings.SHARD_STRATEGY,
                    'distribution': []
                }
    
    async def simulate_hot_tenant_traffic(self, hot_tenant_id: int, requests: int = 100) -> Dict:
        """Симуляция трафика на горячем тенанте"""
        print(f"\n🔥 Симуляция {requests} запросов на горячий тенант {hot_tenant_id}")
        
        results = {
            'total_requests': requests,
            'successful': 0,
            'failed': 0,
            'avg_response_time': 0,
            'start_time': time.time()
        }
        
        response_times = []
        
        # Создаем диалог для симуляции если нет
        async with self.get_connection() as conn:
            dialog = await conn.fetchrow("""
                SELECT id FROM dialogs 
                WHERE tenant_id = $1 
                LIMIT 1;
            """, hot_tenant_id)
            
            if not dialog:
                # Создаем диалог если нет
                dialog = await conn.fetchrow("""
                    INSERT INTO dialogs (tenant_id, title) 
                    VALUES ($1, 'Hot Tenant Dialog') 
                    RETURNING id;
                """, hot_tenant_id)
        
        dialog_id = dialog['id']
        
        # Симулируем запросы
        for i in range(requests):
            start = time.time()
            
            try:
                # Чередуем чтение и запись
                if i % 3 == 0:
                    # Чтение - простой запрос
                    async with self.get_connection() as conn:
                        count = await conn.fetchval("""
                            SELECT COUNT(*) FROM messages 
                            WHERE tenant_id = $1 
                            LIMIT 1;
                        """, hot_tenant_id)
                
                elif i % 3 == 1:
                    # Запись сообщения
                    async with self.get_connection() as conn:
                        message_id = int(time.time() * 1000) * 1000 + i
                        composite_key = f"{hot_tenant_id}_{dialog_id % 100}"
                        message_hash = hashlib.sha256(f"{i}_{time.time()}".encode()).hexdigest()
                        
                        await conn.execute("""
                            INSERT INTO messages 
                            (id, dialog_id, tenant_id, user_id, content, composite_shard_key, message_hash) 
                            VALUES ($1, $2, $3, $4, $5, $6, $7);
                        """, message_id, dialog_id, hot_tenant_id, 1, f"Message {i}", 
                           composite_key, message_hash)
                
                else:
                    # Аналитический запрос - более сложный
                    async with self.get_connection() as conn:
                        await conn.fetch("""
                            SELECT 
                                COUNT(*) as message_count,
                                COUNT(DISTINCT user_id) as unique_users,
                                MIN(created_at) as first_message,
                                MAX(created_at) as last_message
                            FROM messages 
                            WHERE tenant_id = $1;
                        """, hot_tenant_id)
                
                response_time = time.time() - start
                response_times.append(response_time)
                results['successful'] += 1
                
                # Показываем прогресс каждые 20 запросов
                if (i + 1) % 20 == 0:
                    print(f"  Прогресс: {i + 1}/{requests} запросов")
                    
            except Exception as e:
                results['failed'] += 1
                print(f"  Ошибка запроса {i}: {e}")
        
        # Статистика
        results['end_time'] = time.time()
        results['total_time'] = results['end_time'] - results['start_time']
        
        if response_times:
            results['avg_response_time'] = sum(response_times) / len(response_times)
            results['max_response_time'] = max(response_times)
            results['min_response_time'] = min(response_times)
        
        results['requests_per_second'] = requests / results['total_time'] if results['total_time'] > 0 else 0
        
        return results
    
    async def rebalance_shards(self, threshold: float = 0.1) -> Dict:
        """Ребалансировка шардов"""
        try:
            async with self.get_connection() as conn:
                # Проверяем, распределена ли таблица
                is_distributed = await conn.fetchval("""
                    SELECT COUNT(*) FROM citus_tables 
                    WHERE table_name = 'messages'::regclass::oid;
                """)
                
                if not is_distributed:
                    return {
                        'status': 'error',
                        'message': 'Таблица messages не распределена. Сначала настройте шардинг.'
                    }
                
                result = await conn.fetchval("""
                    SELECT rebalance_table_shards('messages', threshold := $1);
                """, threshold)
                
                return {
                    'status': 'started',
                    'rebalance_id': result,
                    'message': f'Решардинг запущен с threshold={threshold}'
                }
        except Exception as e:
            return {
                'status': 'error',
                'error': str(e),
                'message': 'Не удалось запустить решардинг'
            }

# ================ FASTAPI ПРИЛОЖЕНИЕ ================
db = Database(settings.DATABASE_URL)

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Управление жизненным циклом приложения"""
    # Запуск
    print("="*60)
    print("🚀 Запуск сервиса диалогов с демонстрацией Hot Tenant Problem")
    print("="*60)
    print(f"📊 Стратегия шардинга: {settings.SHARD_STRATEGY}")
    print(f"🔥 Hot Tenant ID: {settings.HOT_TENANT_ID}")
    print("="*60)
    
    await db.connect()
    
    # Создаем демо-данные
    await create_demo_data()
    
    yield
    
    # Остановка
    print("\n🛑 Остановка сервера...")
    await db.disconnect()

app = FastAPI(
    title="Chat Service - Hot Tenant Demo",
    description="Демонстрация проблемы Hot Tenant в распределенных базах данных (Citus)",
    version="1.0",
    lifespan=lifespan
)

def _get_sharding_recommendations(shard_info: Dict) -> List[str]:
    """Получение рекомендаций по шардингу"""
    recommendations = []
    
    imbalance = shard_info.get('imbalance_factor', 1)
    
    if imbalance > 3:
        recommendations.append("🔴 КРИТИЧЕСКИЙ ДИСБАЛАНС! Немедленно запустите решардинг.")
    elif imbalance > 2:
        recommendations.append("⚠️ Значительный дисбаланс. Рекомендуется решардинг.")
    
    if settings.SHARD_STRATEGY == 'tenant_id':
        recommendations.append("💡 Переключитесь на композитный шардинг для лучшего распределения.")
    
    return recommendations

async def create_demo_data():
    """Создание демо-данных"""
    try:
        print("\n📝 Создание демо-данных...")
        
        # Создаем горячий тенант
        hot_tenant = await db.create_tenant("🔥 HOT_TENANT_CORP", is_hot=True)
        print(f"  🔥 Создан горячий тенант: ID={hot_tenant['id']}")
        
        # Создаем обычные тенанты
        normal_tenants = []
        for i in range(30):
            tenant = await db.create_tenant(f"✅ Normal Tenant {i+1}", is_hot=False)
            normal_tenants.append(tenant)
            print(f"  ✅ Создан обычный тенант: ID={tenant['id']}")
            
            # Создаем диалог для обычного тенанта
            dialog = await db.create_dialog(tenant['id'], f"Dialog {i+1}")
            
            # Добавляем несколько сообщений
            for j in range(30):
                await db.send_message(
                    dialog['id'], 
                    1, 
                    f"Сообщение {j+1} в обычном диалоге"
                )
        
        # Создаем диалог для горячего тенанта
        hot_dialog = await db.create_dialog(hot_tenant['id'], "🔥 HOT Dialog")
        print(f"  💬 Создан горячий диалог: ID={hot_dialog['id']}")
        
        # Добавляем много сообщений в горячий диалог
        print("  📝 Наполняем горячий диалог сообщениями...")
        for i in range(300):  # Уменьшил для скорости
            await db.send_message(
                hot_dialog['id'],
                1,
                f"Горячее сообщение {i+1} - это создает нагрузку на один шард!"
            )
        
        print("✅ Демо-данные созданы")
        
        # Показываем статистику
        shard_info = await db.get_shard_distribution()
        print(f"\n📊 Статистика распределения:")
        print(f"   Стратегия: {shard_info.get('strategy')}")
        print(f"   Статус: {shard_info.get('status')}")
        if 'imbalance_factor' in shard_info:
            print(f"   Дисбаланс: {shard_info.get('imbalance_factor')}x")
        
    except Exception as e:
        print(f"⚠️ Ошибка создания демо-данных: {e}")

# ================ API ЭНДПОИНТЫ ================
@app.get("/")
async def root():
    """Корневой эндпоинт"""
    return {
        "service": "Chat Service - Hot Tenant Demo",
        "version": "1.0",
        "sharding_strategy": settings.SHARD_STRATEGY,
        "hot_tenant_id": settings.HOT_TENANT_ID,
        "description": "Демонстрация Hot Tenant Problem в распределенных БД (Citus)",
        "demo_scenarios": [
            "1. tenant_id - Hot Tenant Problem (по умолчанию)",
            "2. composite - Лучшее распределение", 
            "3. message_hash - Равномерное распределение"
        ],
        "endpoints": {
            "docs": "/docs",
            "health": "/health",
            "create_tenant": f"{settings.API_PREFIX}/tenants",
            "send_message": f"{settings.API_PREFIX}/messages",
            "get_messages": f"{settings.API_PREFIX}/dialogs/{{dialog_id}}/messages",
            "simulate_hot_tenant": f"{settings.API_PREFIX}/simulate/hot-tenant",
            "shard_info": f"{settings.API_PREFIX}/shards/info",
            "rebalance": f"{settings.API_PREFIX}/shards/rebalance",
            "switch_strategy": f"{settings.API_PREFIX}/shards/switch-strategy"
        },
        "how_to_test": [
            f"1. Создайте горячего тенанта: POST {settings.API_PREFIX}/tenants",
            f"2. Симулируйте нагрузку: POST {settings.API_PREFIX}/simulate/hot-tenant",
            f"3. Проверьте распределение: GET {settings.API_PREFIX}/shards/info",
            f"4. Смените стратегию: POST {settings.API_PREFIX}/shards/switch-strategy?strategy=composite"
        ]
    }

@app.get("/health")
async def health():
    """Проверка здоровья сервиса"""
    try:
        async with db.get_connection() as conn:
            await conn.fetchval("SELECT 1")
        
        shard_info = await db.get_shard_distribution()
        
        return {
            "status": "healthy", 
            "database": "connected",
            "sharding": {
                "strategy": settings.SHARD_STRATEGY,
                "status": shard_info.get('status', 'unknown'),
                "shards": shard_info.get('total_shards', 0)
            }
        }
    except Exception as e:
        return {"status": "unhealthy", "database": "disconnected", "error": str(e)}

@app.post(f"{settings.API_PREFIX}/tenants")
async def create_tenant(tenant: TenantCreate):
    """Создание тенанта"""
    try:
        result = await db.create_tenant(tenant.name, tenant.is_hot)
        return {
            **result,
            "warning": "Горячий тенант создаст нагрузку на один шард!" if tenant.is_hot else "OK"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post(f"{settings.API_PREFIX}/dialogs")
async def create_dialog(dialog: DialogCreate):
    """Создание диалога"""
    try:
        result = await db.create_dialog(dialog.tenant_id, dialog.title)
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post(f"{settings.API_PREFIX}/messages")
async def send_message(message: MessageCreate):
    """Отправка сообщения"""
    try:
        result = await db.send_message(
            message.dialog_id,
            message.user_id,
            message.content,
            message.tenant_id
        )
        return {
            **result,
            "sharding_info": {
                "strategy": settings.SHARD_STRATEGY,
                "hint": "Сообщение попадет на один шард с тенантом" if settings.SHARD_STRATEGY == 'tenant_id' else "Сообщение распределено"
            }
        }
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get(f"{settings.API_PREFIX}/dialogs/{{dialog_id}}/messages")
async def get_messages(
    dialog_id: int,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=1000)
):
    """Получение сообщений диалога"""
    try:
        result = await db.get_dialog_messages(dialog_id, page, page_size)
        return result
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post(f"{settings.API_PREFIX}/simulate/hot-tenant")
async def simulate_hot_tenant(
    simulation: TrafficSimulation,
    background_tasks: BackgroundTasks
):
    """Симуляция трафика на горячем тенанте"""
    
    if simulation.background:
        # Запускаем в фоне
        background_tasks.add_task(
            db.simulate_hot_tenant_traffic,
            simulation.hot_tenant_id,
            simulation.requests
        )
        return {
            "status": "started",
            "message": f"Симуляция {simulation.requests} запросов запущена в фоне",
            "hot_tenant_id": simulation.hot_tenant_id
        }
    
    try:
        result = await db.simulate_hot_tenant_traffic(
            simulation.hot_tenant_id,
            simulation.requests
        )
        
        # Добавляем рекомендации
        recommendations = []
        if result['avg_response_time'] > 0.5:
            recommendations.append("⚠️ Высокое время ответа. Рассмотрите решардинг.")
        
        if settings.SHARD_STRATEGY == 'tenant_id':
            recommendations.append("🔴 Используется стратегия tenant_id - Hot Tenant Problem!")
            recommendations.append("💡 Переключитесь на composite: POST /api/v1/shard/switch-strategy?strategy=composite")
        
        return {
            **result,
            "recommendations": recommendations
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get(f"{settings.API_PREFIX}/shards/info")
async def get_shard_info():
    """Информация о распределении шардов"""
    try:
        result = await db.get_shard_distribution()
        
        # Добавляем объяснение
        explanation = {
            "tenant_id": "Шардинг по tenant_id: Все данные одного тенанта на одном шарде. Горячие тенанты создают проблему.",
            "composite": "Шардинг по композитному ключу: Данные распределяются между шардами. Лучшая балансировка нагрузки.",
            "message_hash": "Хэш-шардинг: Максимально равномерное распределение. Но запросы по диалогу сканируют все шарды."
        }
        
        return {
            **result,
            "explanation": explanation.get(settings.SHARD_STRATEGY, "Неизвестная стратегия"),
            "recommendations": _get_sharding_recommendations(result)
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post(f"{settings.API_PREFIX}/shards/rebalance")
async def rebalance_shards(threshold: float = Query(0.1, ge=0.01, le=0.5)):
    """Ребалансировка шардов"""
    try:
        result = await db.rebalance_shards(threshold)
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post(f"{settings.API_PREFIX}/shards/switch-strategy")
async def switch_sharding_strategy(strategy: str = Query(..., regex="^(tenant_id|composite|message_hash)$")):
    """Переключение стратегии шардинга"""
    try:
        # Меняем стратегию в настройках
        old_strategy = settings.SHARD_STRATEGY
        settings.SHARD_STRATEGY = strategy
        
        # Переинициализируем шардинг
        async with db.get_connection() as conn:
            # Пересоздаем таблицу с новой стратегией
            await db.create_and_distribute_messages_table(conn)
        
        return {
            "status": "success",
            "message": f"Стратегия шардинга изменена с '{old_strategy}' на '{strategy}'",
            "old_strategy": old_strategy,
            "new_strategy": strategy,
            "warning": "Все существующие данные в таблице messages были удалены!",
            "note": "Создайте новые демо-данные через POST /api/v1/simulate/hot-tenant"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ================ ДЕМОНСТРАЦИОННЫЙ СКРИПТ ================
async def run_demo():
    """Запуск демонстрации Hot Tenant Problem"""
    print("\n" + "="*60)
    print("🚀 ДЕМОНСТРАЦИЯ HOT TENANT PROBLEM")
    print("="*60)
    
    # Шаг 1: Проверяем начальное распределение
    print("\n1. 📊 Проверяем начальное распределение шардов...")
    shard_info = await db.get_shard_distribution()
    print(f"   Стратегия: {shard_info.get('strategy', 'N/A')}")
    print(f"   Шардов: {shard_info.get('total_shards', 0)}")
    print(f"   Статус: {shard_info.get('status', 'N/A')}")
    
    # Шаг 2: Симулируем трафик на горячем тенанте
    print(f"\n2. 🔥 Симулируем трафик на горячем тенанте {settings.HOT_TENANT_ID}...")
    print("   (Это займет некоторое время)")
    
    simulation = await db.simulate_hot_tenant_traffic(
        settings.HOT_TENANT_ID,
        requests=10000  # Меньше запросов для быстрой демонстрации
    )
    
    print(f"\n   📈 Результаты симуляции:")
    print(f"   Успешно: {simulation['successful']}/{simulation['total_requests']}")
    print(f"   Среднее время ответа: {simulation['avg_response_time']:.3f}с")
    print(f"   Запросов в секунду: {simulation['requests_per_second']:.1f}")
    
    # Шаг 3: Проверяем распределение после нагрузки
    print("\n3. 📊 Проверяем распределение после нагрузки...")
    shard_info_after = await db.get_shard_distribution()
    print(f"   Дисбаланс: {shard_info_after.get('imbalance_factor', 1):.2f}x")
    print(f"   Статус: {shard_info_after.get('status', 'N/A')}")
    
    # Шаг 4: Рекомендации
    print("\n4. 💡 РЕКОМЕНДАЦИИ:")
    
    current_strategy = settings.SHARD_STRATEGY
    
    if current_strategy == "tenant_id":
        print("   ⚠️  Обнаружена проблема Hot Tenant!")
        print("   Причина: Все данные горячего тенанта на одном шарде")
        print("\n   Решения:")
        print("   1. Переключиться на композитный шардинг:")
        print("      POST /api/v1/shard/switch-strategy?strategy=composite")
        print("   2. Запустить решардинг:")
        print("      POST /api/v1/shard/rebalance?threshold=0.1")
        
    elif current_strategy == "composite":
        imbalance = shard_info_after.get('imbalance_factor', 1)
        if imbalance > 2:
            print("   ⚠️  Обнаружен дисбаланс шардов")
            print("   Рекомендуется решардинг:")
            print("      POST /api/v1/shard/rebalance?threshold=0.2")
        else:
            print("   ✅ Распределение хорошее")
            
    else:  # message_hash
        print("   ✅ Используется равномерное распределение")
        print("   Минус: Запросы по диалогу требуют сканирования всех шардов")
    
    print("\n" + "="*60)
    print("🎯 Демонстрация завершена!")
    print("="*60)
    
    # Возвращаем статистику
    return {
        "initial_distribution": shard_info,
        "simulation_results": simulation,
        "final_distribution": shard_info_after,
        "recommendations": {
            "current_strategy": current_strategy,
            "should_rebalance": shard_info_after.get('imbalance_factor', 1) > 2,
            "imbalance_factor": shard_info_after.get('imbalance_factor', 1)
        }
    }

# ================ ЗАПУСК ================
if __name__ == "__main__":
    import sys
    
    # Проверяем аргументы командной строки
    if len(sys.argv) > 1:
        command = sys.argv[1]
        
        if command == "demo":
            # Запуск демонстрации
            async def run_demo_async():
                await db.connect()
                await create_demo_data()
                await run_demo()
                await db.disconnect()
            
            asyncio.run(run_demo_async())
            
        elif command == "server":
            # Запуск сервера
            print("Запуск сервера API...")
            print(f"Документация: http://localhost:8000/docs")
            print(f"Health check: http://localhost:8000/health")
            uvicorn.run(
                "main:app",
                host="0.0.0.0",
                port=8000,
                reload=True
            )
            
        elif command == "test":
            # Тестовый запуск
            async def test_async():
                await db.connect()
                
                # Тест создания тенанта
                tenant = await db.create_tenant("Test Tenant", False)
                print(f"Created tenant: {tenant}")
                
                # Тест создания диалога
                dialog = await db.create_dialog(tenant['id'], "Test Dialog")
                print(f"Created dialog: {dialog}")
                
                # Тест отправки сообщения
                message = await db.send_message(dialog['id'], 1, "Test message")
                print(f"Sent message: {message}")
                
                # Тест получения сообщений
                messages = await db.get_dialog_messages(dialog['id'])
                print(f"Got messages: {len(messages['messages'])}")
                
                # Тест распределения шардов
                shards = await db.get_shard_distribution()
                print(f"Shard info: {shards}")
                
                await db.disconnect()
            
            asyncio.run(test_async())
            
        else:
            print("Использование:")
            print("  python main.py demo     - Запуск демонстрации Hot Tenant")
            print("  python main.py server   - Запуск сервера API (по умолчанию)")
            print("  python main.py test     - Тестовый запуск")
            print("\nПримеры API запросов:")
            print("  curl http://localhost:8000/health")
            print("  curl http://localhost:8000/api/v1/shards/info")
            print('  curl -X POST "http://localhost:8000/api/v1/simulate/hot-tenant" -H "Content-Type: application/json" -d \'{"requests": 50}\'')
    else:
        # По умолчанию запускаем сервер
        print("Запуск сервера API...")
        print(f"Документация: http://localhost:8000/docs")
        print(f"Health check: http://localhost:8000/health")
        uvicorn.run(
            app,
            host="0.0.0.0",
            port=8000,
            reload=True
        )