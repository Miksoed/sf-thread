package pool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Кастомный пул потоков с:
 * <ul>
 *   <li>раздельными очередями на каждый поток;</li>
 *   <li>балансировкой Round Robin + Least Loaded;</li>
 *   <li>поддержкой minSpareThreads;</li>
 *   <li>настраиваемой политикой отказа.</li>
 * </ul>
 */
public class CustomThreadPool implements CustomExecutor {

    // ── Параметры пула ───────────────────────────────────────────────────────
    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;

    // ── Компоненты ──────────────────────────────────────────────────────────
    private final CustomThreadFactory threadFactory;
    private final RejectedTaskHandler rejectedHandler;

    // ── Состояние пула ───────────────────────────────────────────────────────
    private final List<Worker> workers = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private final ReentrantLock lock = new ReentrantLock();

    private final AtomicBoolean shutdown = new AtomicBoolean(false);
    private final AtomicBoolean shutdownNow = new AtomicBoolean(false);

    /** Счётчик для Round Robin. */
    private final AtomicInteger rrCounter = new AtomicInteger(0);

    // ── Конструктор ──────────────────────────────────────────────────────────

    private CustomThreadPool(Builder builder) {
        this.corePoolSize    = builder.corePoolSize;
        this.maxPoolSize     = builder.maxPoolSize;
        this.keepAliveTime   = builder.keepAliveTime;
        this.timeUnit        = builder.timeUnit;
        this.queueSize       = builder.queueSize;
        this.minSpareThreads = builder.minSpareThreads;
        this.threadFactory   = new CustomThreadFactory(builder.poolName);
        this.rejectedHandler = builder.rejectedHandler;

        // Создаём core-потоки сразу
        for (int i = 0; i < corePoolSize; i++) {
            addWorker();
        }
        System.out.printf("[Pool] Initialized: core=%d, max=%d, queueSize=%d, minSpare=%d%n",
                corePoolSize, maxPoolSize, queueSize, minSpareThreads);
    }

    // ── CustomExecutor ───────────────────────────────────────────────────────

    @Override
    public void execute(Runnable command) {
        if (command == null) throw new NullPointerException("Task must not be null");
        if (shutdown.get()) {
            System.out.printf("[Pool] Rejected %s — pool is shut down.%n", command);
            rejectedHandler.onRejected(command, this);
            return;
        }

        lock.lock();
        try {
            ensureMinSpareThreads();

            // Пробуем положить задачу в наименее загруженную очередь
            Worker target = selectWorker();
            if (target != null && target.getQueue().offer(command)) {
                System.out.printf("[Pool] Task accepted into queue #%d: %s%n",
                        workers.indexOf(target), command);
                return;
            }

            // Очереди заняты — пробуем создать новый поток (до maxPoolSize)
            if (workers.size() < maxPoolSize) {
                Worker newWorker = addWorker();
                if (newWorker.getQueue().offer(command)) {
                    System.out.printf("[Pool] New worker spawned; task accepted into queue #%d: %s%n",
                            workers.indexOf(newWorker), command);
                    return;
                }
            }

            // Нет места нигде — отказ
            System.out.printf("[Rejected] Task %s was rejected due to overload!%n", command);
            rejectedHandler.onRejected(command, this);

        } finally {
            lock.unlock();
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> future = new FutureTask<>(callable);
        execute(future);
        return future;
    }

    @Override
    public void shutdown() {
        shutdown.set(true);
        System.out.println("[Pool] Shutdown initiated. Waiting for queued tasks to complete...");
    }

    @Override
    public void shutdownNow() {
        shutdown.set(true);
        shutdownNow.set(true);
        lock.lock();
        try {
            for (Thread t : threads) {
                t.interrupt();
            }
        } finally {
            lock.unlock();
        }
        System.out.println("[Pool] ShutdownNow initiated. All workers interrupted.");
    }

    // ── Внутренние методы ────────────────────────────────────────────────────

    /**
     * Создаёт нового воркера, запускает поток и регистрирует его в пуле.
     * Вызывается только под {@code lock}.
     */
    private Worker addWorker() {
        BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>(queueSize);
        Worker worker = new Worker(queue, this, keepAliveTime, timeUnit);
        Thread thread = threadFactory.newThread(worker);
        workers.add(worker);
        threads.add(thread);
        thread.start();
        return worker;
    }

    /**
     * Выбирает воркера по стратегии Least Loaded (наименьшая очередь).
     * При равенстве — Round Robin как тай-брейкер.
     */
    private Worker selectWorker() {
        if (workers.isEmpty()) return null;

        Worker best = null;
        int minSize = Integer.MAX_VALUE;

        // Round Robin стартовая точка для честного обхода при равенстве
        int start = rrCounter.getAndIncrement() % workers.size();
        for (int i = 0; i < workers.size(); i++) {
            Worker w = workers.get((start + i) % workers.size());
            int size = w.getQueue().size();
            if (size < minSize) {
                minSize = size;
                best = w;
            }
        }
        return best;
    }

    /**
     * Проверяет, что свободных потоков не меньше {@code minSpareThreads}.
     * Если меньше — создаёт дополнительные (до maxPoolSize).
     * Вызывается только под {@code lock}.
     */
    private void ensureMinSpareThreads() {
        long idle = workers.stream()
                .filter(w -> w.getQueue().isEmpty())
                .count();
        while (idle < minSpareThreads && workers.size() < maxPoolSize) {
            addWorker();
            idle++;
            System.out.printf("[Pool] Spare thread created to maintain minSpareThreads=%d%n",
                    minSpareThreads);
        }
    }

    /**
     * Вызывается воркером при завершении — удаляет его из списков пула.
     */
    public void onWorkerTerminated(Worker worker) {
        lock.lock();
        try {
            int idx = workers.indexOf(worker);
            workers.remove(worker);
            if (idx >= 0 && idx < threads.size()) {
                threads.remove(idx);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Возвращает {@code true}, если воркер может завершиться
     * (число потоков больше corePoolSize).
     */
    public boolean canReduceWorkers() {
        lock.lock();
        try {
            return workers.size() > corePoolSize;
        } finally {
            lock.unlock();
        }
    }

    public boolean isShutdown()    { return shutdown.get(); }
    public boolean isShutdownNow() { return shutdownNow.get(); }

    /** Ждёт завершения всех потоков пула (с таймаутом). */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        lock.lock();
        List<Thread> snapshot;
        try {
            snapshot = new ArrayList<>(threads);
        } finally {
            lock.unlock();
        }
        for (Thread t : snapshot) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return false;
            t.join(TimeUnit.NANOSECONDS.toMillis(remaining));
            if (t.isAlive()) return false;
        }
        return true;
    }

    // ── Builder ──────────────────────────────────────────────────────────────

    public static Builder builder() { return new Builder(); }

    public static class Builder {
        private int corePoolSize    = 2;
        private int maxPoolSize     = 4;
        private long keepAliveTime  = 5;
        private TimeUnit timeUnit   = TimeUnit.SECONDS;
        private int queueSize       = 10;
        private int minSpareThreads = 1;
        private String poolName     = "MyPool";
        private RejectedTaskHandler rejectedHandler = RejectedTaskHandler.callerRunsPolicy();

        public Builder corePoolSize(int v)            { corePoolSize = v;    return this; }
        public Builder maxPoolSize(int v)             { maxPoolSize = v;     return this; }
        public Builder keepAliveTime(long v, TimeUnit u) { keepAliveTime = v; timeUnit = u; return this; }
        public Builder queueSize(int v)               { queueSize = v;       return this; }
        public Builder minSpareThreads(int v)         { minSpareThreads = v; return this; }
        public Builder poolName(String v)             { poolName = v;        return this; }
        public Builder rejectedHandler(RejectedTaskHandler h) { rejectedHandler = h; return this; }

        public CustomThreadPool build() {
            if (corePoolSize < 0) throw new IllegalArgumentException("corePoolSize must be >= 0");
            if (maxPoolSize < corePoolSize) throw new IllegalArgumentException("maxPoolSize must be >= corePoolSize");
            if (queueSize <= 0) throw new IllegalArgumentException("queueSize must be > 0");
            return new CustomThreadPool(this);
        }
    }
}
