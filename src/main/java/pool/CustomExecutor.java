package pool;

import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;

/**
 * Интерфейс кастомного пула потоков.
 * Расширяет стандартный {@link Executor} и предоставляет методы
 * для управления жизненным циклом пула.
 */
public interface CustomExecutor extends Executor {

    /**
     * Выполняет задачу типа {@link Runnable} в пуле потоков.
     *
     * @param command задача для выполнения
     */
    @Override
    void execute(Runnable command);

    /**
     * Отправляет задачу типа {@link Callable} в пул и возвращает {@link Future}
     * для получения результата.
     *
     * @param callable задача с возвращаемым значением
     * @param <T>      тип результата
     * @return {@link Future} с результатом выполнения
     */
    <T> Future<T> submit(Callable<T> callable);

    /**
     * Инициирует мягкое завершение работы пула: новые задачи не принимаются,
     * уже принятые задачи дорабатываются до конца.
     */
    void shutdown();

    /**
     * Немедленно останавливает пул: прерывает все рабочие потоки,
     * не завершённые задачи отменяются.
     */
    void shutdownNow();
}
