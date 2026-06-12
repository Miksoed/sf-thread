# Кастомный пул потоков (CustomThreadPool)

## Структура проекта

```
threadpool/
├── src/main/java/
│   ├── pool/
│   │   ├── CustomExecutor.java       — интерфейс пула
│   │   ├── CustomThreadPool.java     — основная реализация
│   │   ├── Worker.java               — рабочий поток
│   │   ├── CustomThreadFactory.java  — фабрика потоков
│   │   └── RejectedTaskHandler.java  — политики отказа
│   └── demo/
│       └── Main.java                 — демонстрационная программа
└── README.md
```

### Сборка и запуск

```bash
# Из корня проекта
mkdir -p out
javac -d out $(find src -name "*.java")
java -cp out demo.Main
```

---

## Архитектурные решения

### 1. Раздельные очереди на каждый поток

Каждый `Worker` имеет собственную `LinkedBlockingQueue<Runnable>`. Это устраняет
«горячую точку» (hot spot) общей очереди: потоки не конкурируют за один `lock`
при извлечении задачи. Аналогичный подход используется в `ForkJoinPool` (work-stealing)
и `Disruptor` (ring buffer per consumer).

### 2. Балансировка: Least Loaded + Round Robin как тай-брейкер

```
selectWorker():
    for i in [rrStart .. rrStart+n]:
        w = workers[(rrStart + i) % n]
        if w.queue.size() < minSize → best = w
    return best
```

- **Least Loaded** — задача всегда уходит в наименее загруженную очередь, что
  минимизирует задержку под неравномерной нагрузкой.
- **Round Robin** как начальная точка обхода — при равной загруженности нескольких
  очередей предотвращает постоянный выбор первого воркера.

### 3. minSpareThreads

Перед каждой постановкой задачи в очередь пул считает число «пустых» воркеров
(тех, чья очередь пуста). Если свободных меньше `minSpareThreads` — создаётся
дополнительный поток (при условии, что `workers.size() < maxPoolSize`). Это
гарантирует минимальный резерв для внезапных всплесков нагрузки, аналогично
параметру `minSpareThreads` в Tomcat NIO Connector.

### 4. Политики отказа (RejectedTaskHandler)

| Политика | Поведение | Плюсы | Минусы |
|---|---|---|---|
| `AbortPolicy` | Бросает `RuntimeException` | Явная сигнализация о перегрузке | Задача теряется, нужен try/catch у вызывающего |
| `CallerRunsPolicy` | Задача выполняется в потоке вызывающего | Создаёт обратное давление (backpressure), данные не теряются | Блокирует вызывающий поток; опасно, если вызывающий — I/O-поток |
| `DiscardPolicy` | Тихо выбрасывает задачу | Нет блокировок, нет исключений | Потеря данных без каких-либо сигналов |

**Выбор по умолчанию — `CallerRunsPolicy`**, потому что она реализует
backpressure: производитель задач (вызывающий поток) автоматически замедляется,
пока пул перегружен, не переполняя очередь и не теряя данные.

---

## Анализ производительности

### Сравнение с `ThreadPoolExecutor` (JDK)

| Характеристика | `CustomThreadPool` | `ThreadPoolExecutor` |
|---|---|---|
| Очередей | N (по одной на поток) | 1 общая |
| Балансировка | Least Loaded + RR | FIFO из общей очереди |
| Work-stealing | ❌ | ❌ (есть в ForkJoinPool) |
| Накладные расходы | Выше (несколько lock-объектов) | Ниже (один AQS) |
| Предсказуемость порядка | Ниже | Выше (FIFO) |
| Подходит для | Задач с разным временем выполнения | Однородных коротких задач |

### Сравнение с Tomcat ThreadPoolExecutor

Tomcat использует модифицированный `ThreadPoolExecutor` с:
- prestart всех core-потоков при старте;
- приоритизацией создания нового потока перед постановкой в очередь (в отличие от стандартного JDK);
- метриками через JMX.

Наша реализация повторяет идею `minSpareThreads` Tomcat, но не реализует
prestart всех потоков — core-потоки создаются лениво при первом вызове `execute()`.

### Влияние параметров на производительность

| Параметр | Слишком мало | Оптимально | Слишком много |
|---|---|---|---|
| `corePoolSize` | Задержки при всплесках | CPU_count или CPU_count×2 для I/O | Лишний overhead idle-потоков |
| `maxPoolSize` | Отказы при пике | 2–4× corePoolSize | Thrashing контекстов |
| `queueSize` | Частые отказы | 2×maxPoolSize | Большая задержка «хвоста» очереди |
| `keepAliveTime` | Частое пересоздание потоков | 5–30 с | Память не освобождается |
| `minSpareThreads` | Задержки при резких всплесках | 1–2 | Лишний idle overhead |

**Рекомендации для высоконагруженного CPU-bound сервиса:**
```
corePoolSize    = Runtime.getRuntime().availableProcessors()
maxPoolSize     = corePoolSize * 2
queueSize       = maxPoolSize * 4
keepAliveTime   = 10 секунд
minSpareThreads = 1
```

**Для I/O-bound сервиса (БД, HTTP):**
```
corePoolSize    = availableProcessors * 4
maxPoolSize     = availableProcessors * 8
queueSize       = 100–500
keepAliveTime   = 30 секунд
```

---

## Принцип работы балансировки

```
Поступает задача T
       │
       ▼
ensureMinSpareThreads() ── нужны ещё потоки? → addWorker()
       │
       ▼
selectWorker():
  Обходим workers[] начиная с позиции (rrCounter++ % n)
  Выбираем w с минимальным queue.size()
       │
   Смогли offer(T)?
   ├── YES → log "accepted into queue #i"
   └── NO  → workers.size() < maxPoolSize?
              ├── YES → addWorker() → offer(T)
              └── NO  → rejectedHandler.onRejected(T)
```

Такой подход обеспечивает O(n) выбор воркера при n потоках, что приемлемо при
типичных значениях maxPoolSize ≤ 32.

---

## Ключевые потокобезопасные конструкции

- `ReentrantLock` — защищает списки `workers` и `threads` при добавлении/удалении.
- `AtomicBoolean shutdown / shutdownNow` — lock-free флаги состояния пула.
- `AtomicInteger rrCounter` — lock-free счётчик Round Robin.
- `LinkedBlockingQueue` — потокобезопасная очередь задач каждого воркера.
- `FutureTask` — стандартный механизм для `submit()`.
