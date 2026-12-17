/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.jspecify.annotations.Nullable;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Scannable;

/**
 * @author Stephane Maldini
 */
final class ExecutorServiceWorker implements Scheduler.Worker, Disposable, Scannable {

	/**
	 * The {@link ScheduledExecutorService} that backs this worker (can be shared)
	 */
	final ScheduledExecutorService exec;

	/**
	 * Cleanup tasks to be performed when this worker is {@link Disposable#dispose() disposed},
	 * including but not limited to tasks that have been scheduled on the worker.
	 */
	final Composite disposables;


	ExecutorServiceWorker(ScheduledExecutorService exec) {
		this.exec = exec;
		this.disposables = Disposables.composite();
	}

	@Override
	public Disposable schedule(Runnable task) {
		return Schedulers.workerSchedule(exec, disposables, task, 0L, TimeUnit.MILLISECONDS);
	}

	@Override
	public Disposable schedule(Runnable task, long delay, TimeUnit unit) {
		return Schedulers.workerSchedule(exec, disposables, task, delay, unit);
	}

	@Override
	public Disposable schedulePeriodically(Runnable task,
			long initialDelay,
			long period,
			TimeUnit unit) {
		return Schedulers.workerSchedulePeriodically(exec, disposables,
				task,
				initialDelay,
				period,
				unit);
	}

	@Override
	public void dispose() {
		disposables.dispose();
	}

	@Override
	public boolean isDisposed() {
		return disposables.isDisposed();
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.BUFFERED) return disposables.size();
		if (key == Attr.TERMINATED || key == Attr.CANCELLED) return isDisposed();
		if (key == Attr.NAME) return "ExecutorServiceWorker"; //could be parallel, single or fromExecutorService

		return Schedulers.scanExecutor(exec, key);
	}
}
