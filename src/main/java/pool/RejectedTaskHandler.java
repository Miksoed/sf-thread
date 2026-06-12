package pool;

/**
 * Политика обработки отклонённых задач.
 * Вызывается, когда пул перегружен и не может принять новую задачу.
 */
@FunctionalInterface
public interface RejectedTaskHandler {

    /**
     * Обработать отклонённую задачу.
     *
     * @param task     задача, которую не удалось принять
     * @param executor пул потоков, отклонивший задачу
     */
    void onRejected(Runnable task, CustomThreadPool executor);

    // ── Стандартные реализации ──────────────────────────────────────────────

    /**
     * Просто выбрасывает исключение. Простейшая политика — явно сообщить
     * вызывающей стороне о перегрузке. Недостаток: задача теряется.
     */
    static RejectedTaskHandler abortPolicy() {
        return (task, executor) -> {
            System.out.printf("[Rejected] Task %s was rejected due to overload! (AbortPolicy)%n", task);
            throw new RuntimeException("Task " + task + " rejected: pool is overloaded");
        };
    }

    /**
     * Выполняет задачу в потоке вызывающей стороны (caller-runs).
     * Создаёт обратное давление: вызывающий поток замедляется,
     * давая пулу время «выдохнуть».
     * Недостаток: блокирует вызывающий поток на время выполнения задачи.
     */
    static RejectedTaskHandler callerRunsPolicy() {
        return (task, executor) -> {
            System.out.printf("[Rejected] Pool overloaded. Task %s will run in caller thread: %s%n",
                    task, Thread.currentThread().getName());
            if (!executor.isShutdown()) {
                task.run();
            }
        };
    }

    /**
     * Тихо отбрасывает задачу без исключения.
     * Подходит, если задача некритична (например, метрики / heartbeat).
     * Недостаток: потеря данных без каких-либо сигналов.
     */
    static RejectedTaskHandler discardPolicy() {
        return (task, executor) ->
                System.out.printf("[Rejected] Task %s silently discarded. (DiscardPolicy)%n", task);
    }
}
