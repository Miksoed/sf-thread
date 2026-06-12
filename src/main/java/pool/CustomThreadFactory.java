package pool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Фабрика потоков с именованием и логированием.
 *
 * <p>Каждый созданный поток:
 * <ul>
 *   <li>получает уникальное имя вида {@code <poolName>-worker-N};</li>
 *   <li>помечается как daemon-поток, чтобы не удерживать JVM при shutdown;</li>
 *   <li>имеет обработчик необработанных исключений, который логирует падение.</li>
 * </ul>
 */
public class CustomThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger threadCounter = new AtomicInteger(0);

    public CustomThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        int id = threadCounter.incrementAndGet();
        String name = poolName + "-worker-" + id;

        Thread thread = new Thread(r, name);
        thread.setDaemon(true);
        thread.setUncaughtExceptionHandler((t, e) ->
                System.out.printf("[ThreadFactory] Thread %s terminated with exception: %s%n",
                        t.getName(), e.getMessage()));

        System.out.printf("[ThreadFactory] Creating new thread: %s%n", name);
        return thread;
    }
}
