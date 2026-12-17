/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;

import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.test.util.RaceTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

public class InstantPeriodicWorkerTaskTest {
    private static final RuntimeException exception = new RuntimeException();
    private static final Runnable errorRunnable = () -> { throw exception; };
    private static final Runnable emptyRunnable = () -> { };

    @Test
    public void taskCrash() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composite = Disposables.composite();
        List<Throwable> throwables = prepareErrorHook();

        try {
            InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composite);

            assertThat(task.call()).isNull();
            assertThat(throwables).containsOnly(exception);
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    @Test
    public void dispose() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composit = Disposables.composite();

        try {
            InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composit);

            assertThat(task.isDisposed()).isFalse();

            task.dispose();

            assertThat(task.isDisposed()).isTrue();

            task.dispose();

            assertThat(task.isDisposed()).isTrue();
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    @Test
    public void dispose2() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composit = Disposables.composite();

        try {
            InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composit);

            task.setFirst(new FutureTask<Void>(emptyRunnable, null));
            task.setRest(new FutureTask<Void>(emptyRunnable, null));

            assertThat(task.isDisposed()).isFalse();

            task.dispose();

            assertThat(task.isDisposed()).isTrue();

            task.dispose();

            assertThat(task.isDisposed()).isTrue();
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    @Test
    public void dispose2CurrentThread() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composit = Disposables.composite();

        try {
            InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composit);
            task.thread = Thread.currentThread();

            task.setFirst(new FutureTask<Void>(emptyRunnable, null));
            task.setRest(new FutureTask<Void>(emptyRunnable, null));

            assertThat(task.isDisposed()).isFalse();

            task.dispose();

            assertThat(task.isDisposed()).isTrue();
            assertThat(composit.size()).isEqualTo(0);

            task.dispose();

            assertThat(task.isDisposed()).isTrue();
            assertThat(composit.size()).isEqualTo(0);
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    @Test
    public void dispose3() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composit = Disposables.composite();

        try {
            InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composit);

            task.dispose();

            FutureTask<Void> f1 = new FutureTask<Void>(emptyRunnable, null);
            task.setFirst(f1);

            assertThat(f1.isCancelled()).isTrue();

            FutureTask<Void> f2 = new FutureTask<Void>(emptyRunnable, null);
            task.setRest(f2);

            assertThat(f2.isCancelled()).isTrue();
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    @Test
    public void disposeOnCurrentThread() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composit = Disposables.composite();

        try {
            InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composit);

            task.thread = Thread.currentThread();

            task.dispose();

            FutureTask<Void> f1 = new FutureTask<Void>(emptyRunnable, null);
            task.setFirst(f1);

            assertThat(f1.isCancelled()).isTrue();

            FutureTask<Void> f2 = new FutureTask<Void>(emptyRunnable, null);
            task.setRest(f2);

            assertThat(f2.isCancelled()).isTrue();
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    @Test
    public void firstCancelRace() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composit = Disposables.composite();

        try {
            for (int i = 0; i < 10000; i++) {
                final InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composit);

                final FutureTask<Void>
		                f1 = new FutureTask<Void>(emptyRunnable, null);
                Runnable r1 = () -> task.setFirst(f1);
                Runnable r2 = task::dispose;

                RaceTestUtils.race(r1, r2);

                assertThat(f1.isCancelled()).isTrue();
                assertThat(task.isDisposed()).isTrue();
            }
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    @Test
    public void restCancelRace() {
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Disposable.Composite composit = Disposables.composite();

        try {
            for (int i = 0; i < 10000; i++) {
                final InstantPeriodicWorkerTask task = new InstantPeriodicWorkerTask(errorRunnable, exec, composit);

                final FutureTask<Void> f1 = new FutureTask<Void>(emptyRunnable, null);
                Runnable r1 = () -> task.setRest(f1);
                Runnable r2 = task::dispose;

                RaceTestUtils.race(r1, r2);

                assertThat(f1.isCancelled()).isTrue();
                assertThat(task.isDisposed()).isTrue();
            }
        }
        finally {
            exec.shutdownNow();
            Schedulers.resetOnHandleError();
        }
    }

    private static List<Throwable> prepareErrorHook() {
        List<Throwable> errorsCollector = new CopyOnWriteArrayList<>();
        Schedulers.onHandleError((t, e) -> errorsCollector.add(e));
        return errorsCollector;
    }
}
