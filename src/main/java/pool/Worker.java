package pool;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Рабочий поток пула.
 *
 * <p>Каждый Worker привязан к своей {@link BlockingQueue очереди задач}.
 * Алгоритм работы:
 * <ol>
 *   <li>Ждёт задачу из своей очереди с таймаутом {@code keepAliveTime}.</li>
 *   <li>Если задача получена — выполняет её.</li>
 *   <li>Если таймаут истёк и число потоков > corePoolSize — поток завершается.</li>
 *   <li>Перед каждой задачей проверяет флаг завершения пула.</li>
 * </ol>
 */
public class Worker implements Runnable {

    private final BlockingQueue<Runnable> queue;
    private final CustomThreadPool pool;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;

    /** Флаг, позволяющий внешнему коду мягко остановить воркер. */
    private final AtomicBoolean running = new AtomicBoolean(true);

    /** Имя потока, в котором запущен этот воркер (устанавливается при старте). */
    private volatile String threadName;

    public Worker(BlockingQueue<Runnable> queue,
                  CustomThreadPool pool,
                  long keepAliveTime,
                  TimeUnit timeUnit) {
        this.queue = queue;
        this.pool = pool;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
    }

    @Override
    public void run() {
        threadName = Thread.currentThread().getName();

        try {
            while (running.get()) {

                // Завершаемся, если пул завершён и задач нет
                if (pool.isShutdown() && queue.isEmpty()) {
                    break;
                }

                Runnable task = queue.poll(keepAliveTime, timeUnit);

                if (task == null) {
                    // Таймаут: проверяем, нужен ли этот поток
                    if (pool.canReduceWorkers()) {
                        System.out.printf("[Worker] %s idle timeout, stopping.%n", threadName);
                        break;
                    }
                    // Иначе — core-поток, продолжаем ждать
                    continue;
                }

                // Последняя проверка перед выполнением
                if (pool.isShutdownNow()) {
                    break;
                }

                System.out.printf("[Worker] %s executes %s%n", threadName, task);
                try {
                    task.run();
                } catch (Exception e) {
                    System.out.printf("[Worker] %s caught exception while executing task: %s%n",
                            threadName, e.getMessage());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.printf("[Worker] %s was interrupted.%n", threadName);
        } finally {
            pool.onWorkerTerminated(this);
            System.out.printf("[Worker] %s terminated.%n", threadName);
        }
    }

    /** Мягкая остановка воркера (без прерывания потока). */
    public void stop() {
        running.set(false);
    }

    public BlockingQueue<Runnable> getQueue() {
        return queue;
    }
}
