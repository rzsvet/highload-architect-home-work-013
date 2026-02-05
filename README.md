# Тестирование сервиса диалогов для проверки равномерного использования шардов

[OpenApi](http://localhost:8000/docs)

Переключения стратегии шардирования происходит через метод POST метод /api/v1/shards/switch-strategy

Для тестирования различных режимов используем 3 режима

## SHARD_STRATEGY=tenant_id
При данной стратегии используем следующий подход
```sql
SELECT create_distributed_table(
    'messages', 
    'tenant_id',
    colocate_with => 'none'
);
```
Используя данную стратегию проблемы Hot Tenant Problem гарантированы

![tenant_id](./.images/shard_strategy_tenant_id.jpg)

На скриншоте мы видим, что почти все данные находятся на worker 2 в одном шарде

## SHARD_STRATEGY=composite

Используя данную стратегию создаётся композитный ключ, который формируется следующим образом

```python
composite_key = f"{tenant_id}_{dialog_id % 3}"
```

```sql
CREATE INDEX IF NOT EXISTS idx_messages_composite 
    ON messages(composite_shard_key, created_at DESC);

SELECT create_distributed_table(
    'messages', 
    'composite_shard_key',
    colocate_with => 'none'
);
```

Распределение в данном случае будет происходить уже лучше, но всё ещё не достаточно хорошо

![composite](./.images/shard_strategy_composite.jpg)

## SHARD_STRATEGY=message_hash

Для более оптимального распределения лучше всего использовать вычисляемые хэш поля, тогда распределение будет происходить максимально оптимально и данные будут распределы по шардам равномерно.


```python
message_hash = hashlib.sha256(
        f"{int(time.time())}_{random.randint(1, 1000000)}".encode()
    ).hexdigest()
```
```sql
ALTER TABLE messages 
    ADD COLUMN IF NOT EXISTS message_hash TEXT;

SELECT create_distributed_table(
    'messages', 
    'message_hash',
    colocate_with => 'none'
);

CREATE INDEX IF NOT EXISTS idx_messages_dialog_created 
    ON messages(dialog_id, created_at DESC);
```

![message_hash](./.images/shard_strategy_message_hash.jpg)
