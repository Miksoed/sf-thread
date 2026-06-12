package demo;

import pool.CustomThreadPool;
import pool.RejectedTaskHandler;

import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Демонстрационная программа для кастомного пула потоков.
 *
 * <p>Сценарии:
 * <ol>
 *   <li>Нормальная работа: задачи выполняются без перегрузки.</li>
 *   <li>Перегрузка: задач больше, чем пул может принять.</li>
 *   <li>submit() с возвратом результата через Future.</li>
 *   <li>idle-timeout: потоки сверх core завершаются при простое.</li>
 *   <li>shutdownNow(): немедленная остановка.</li>
 * </ol>
 */
public class Main {

    public static void main(String[] args) throws Exception {

        separator("СЦЕНАРИЙ 1: Нормальная работа");
        scenario1_normalLoad();

        separator("СЦЕНАРИЙ 2: Перегрузка (CallerRunsPolicy)");
        scenario2_overload();

        separator("СЦЕНАРИЙ 3: submit() + Future");
        scenario3_submit();

        separator("СЦЕНАРИЙ 4: Idle Timeout — лишние потоки завершаются");
        scenario4_idleTimeout();

        separator("СЦЕНАРИЙ 5: shutdownNow()");
        scenario5_shutdownNow();
    }

    // ────────────────────────────────────────────────────────────────────────

    /** Нормальная нагрузка: 6 задач, пул успевает обработать все. */
    static void scenario1_normalLoad() throws Exception {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("NormalPool")
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueSize(5)
                .keepAliveTime(3, TimeUnit.SECONDS)
                .minSpareThreads(1)
                .rejectedHandler(RejectedTaskHandler.abortPolicy())
                .build();

        AtomicInteger counter = new AtomicInteger(0);

        for (int i = 1; i <= 6; i++) {
            final int taskId = i;
            pool.execute(namedTask("Task-" + taskId, 300));
        }

        pool.shutdown();
        boolean done = pool.awaitTermination(10, TimeUnit.SECONDS);
        System.out.println("[Main] All tasks finished: " + done);
    }

    /** Перегрузка: задач значительно больше вместимости. Политика — CallerRuns. */
    static void scenario2_overload() throws Exception {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("OverloadPool")
                .corePoolSize(2)
                .maxPoolSize(3)
                .queueSize(2)       // намеренно маленькая очередь
                .keepAliveTime(3, TimeUnit.SECONDS)
                .minSpareThreads(0)
                .rejectedHandler(RejectedTaskHandler.callerRunsPolicy())
                .build();

        for (int i = 1; i <= 12; i++) {
            try {
                pool.execute(namedTask("HeavyTask-" + i, 200));
            } catch (RuntimeException e) {
                System.out.println("[Main] Caught rejection: " + e.getMessage());
            }
        }

        pool.shutdown();
        pool.awaitTermination(15, TimeUnit.SECONDS);
        System.out.println("[Main] Overload scenario completed.");
    }

    /** submit() возвращает Future с вычисленным значением. */
    static void scenario3_submit() throws Exception {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("FuturePool")
                .corePoolSize(2)
                .maxPoolSize(2)
                .queueSize(10)
                .keepAliveTime(5, TimeUnit.SECONDS)
                .build();

        Future<Integer> f1 = pool.submit(() -> {
            Thread.sleep(200);
            System.out.println("[Task] Callable computed: 42");
            return 42;
        });

        Future<String> f2 = pool.submit(() -> {
            Thread.sleep(100);
            System.out.println("[Task] Callable computed: hello");
            return "hello";
        });

        System.out.println("[Main] Future result 1: " + f1.get(5, TimeUnit.SECONDS));
        System.out.println("[Main] Future result 2: " + f2.get(5, TimeUnit.SECONDS));

        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    /**
     * Создаём пул с maxPoolSize=4, отправляем задачи, потом ждём.
     * Через keepAliveTime лишние потоки (> core) должны завершиться.
     */
    static void scenario4_idleTimeout() throws Exception {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("IdlePool")
                .corePoolSize(1)
                .maxPoolSize(3)
                .queueSize(5)
                .keepAliveTime(2, TimeUnit.SECONDS)  // короткий таймаут
                .minSpareThreads(0)
                .build();

        // Загружаем пул, чтобы он вырос до 3 потоков
        for (int i = 1; i <= 6; i++) {
            pool.execute(namedTask("IdleTask-" + i, 100));
        }

        System.out.println("[Main] Waiting for idle timeout...");
        Thread.sleep(5_000);   // ждём дольше keepAliveTime

        System.out.println("[Main] Idle timeout scenario done. Shutting down.");
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    /** shutdownNow прерывает потоки немедленно. */
    static void scenario5_shutdownNow() throws InterruptedException {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("ForcePool")
                .corePoolSize(2)
                .maxPoolSize(2)
                .queueSize(10)
                .keepAliveTime(5, TimeUnit.SECONDS)
                .build();

        for (int i = 1; i <= 5; i++) {
            pool.execute(namedTask("LongTask-" + i, 3000));
        }

        Thread.sleep(300);  // даём паре задач начать выполнение
        System.out.println("[Main] Calling shutdownNow()...");
        pool.shutdownNow();
        System.out.println("[Main] shutdownNow() returned.");
        Thread.sleep(500);
        System.out.println("[Main] ShutdownNow scenario done.");
    }

    // ── Вспомогательные методы ───────────────────────────────────────────────

    /** Создаёт Runnable с удобным toString() для логов. */
    static Runnable namedTask(String name, long sleepMs) {
        return new Runnable() {
            @Override
            public void run() {
                System.out.printf("[Task] %s started in %s%n", name, Thread.currentThread().getName());
                try {
                    Thread.sleep(sleepMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    System.out.printf("[Task] %s interrupted.%n", name);
                    return;
                }
                System.out.printf("[Task] %s finished.%n", name);
            }

            @Override
            public String toString() {
                return name;
            }
        };
    }

    static void separator(String title) {
        System.out.println("\n" + "═".repeat(60));
        System.out.println("  " + title);
        System.out.println("═".repeat(60));
    }
}
