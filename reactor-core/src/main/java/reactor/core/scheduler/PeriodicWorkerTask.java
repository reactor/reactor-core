/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import org.jspecify.annotations.Nullable;
import reactor.core.Disposable;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * A runnable task for {@link Scheduler} Workers that can run periodically
 **/
final class PeriodicWorkerTask implements Runnable, Disposable, Callable<Void> {

	final Runnable task;

	static final Composite DISPOSED = new EmptyCompositeDisposable();

	@SuppressWarnings("DataFlowIssue") // only a dummy object
	static final Future<Void> CANCELLED = new FutureTask<>(() -> null);

	volatile @Nullable Future<?> future;

	@SuppressWarnings("rawtypes")
	static final AtomicReferenceFieldUpdater<PeriodicWorkerTask, @Nullable Future> FUTURE =
			AtomicReferenceFieldUpdater.newUpdater(PeriodicWorkerTask.class, Future.class, "future");

	@SuppressWarnings("NotNullFieldNotInitialized") // lazy-initialized in constructor
	volatile Composite parent;

	static final AtomicReferenceFieldUpdater<PeriodicWorkerTask, Composite> PARENT =
			AtomicReferenceFieldUpdater.newUpdater(PeriodicWorkerTask.class, Composite.class, "parent");

	@Nullable Thread thread;

	PeriodicWorkerTask(Runnable task, Composite parent) {
		this.task = task;
		PARENT.lazySet(this, parent);
	}

	@Override
	public @Nullable Void call() {
		thread = Thread.currentThread();
		try {
			try {
				task.run();
			}
			catch (Throwable ex) {
				Schedulers.handleError(ex);
			}
		}
		finally {
			thread = null;
		}
		return null;
	}

	@Override
	public void run() {
		call();
	}

	void setFuture(Future<?> f) {
		for (;;) {
			Future<?> o = future;
			if (o == CANCELLED) {
				f.cancel(thread != Thread.currentThread());
				return;
			}
			if (FUTURE.compareAndSet(this, o, f)) {
				return;
			}
		}
	}

	@Override
	public boolean isDisposed() {
		return future == CANCELLED;
	}

	@Override
	public void dispose() {
		for (;;) {
			Future<?> f = future;
			if (f == CANCELLED) {
				break;
			}
			if (FUTURE.compareAndSet(this, f, CANCELLED)) {
				if (f != null) {
					f.cancel(thread != Thread.currentThread());
				}
				break;
			}
		}

		for (;;) {
			Composite o = parent;
			if (o == DISPOSED || o == null) {
				return;
			}
			if (PARENT.compareAndSet(this, o, DISPOSED)) {
				o.remove(this);
				return;
			}
		}
	}

}
