/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import org.jspecify.annotations.Nullable;
import reactor.core.Disposable;
import reactor.core.Disposables;

final class SchedulerTask implements Runnable, Disposable, Callable<Void> {

	final Runnable task;

	@SuppressWarnings("DataFlowIssue") // only dummy object
	static final Future<Void> FINISHED = new FutureTask<>(() -> null);

	@SuppressWarnings("DataFlowIssue") // only dummy object
	static final Future<Void> CANCELLED = new FutureTask<>(() -> null);

	static final Disposable TAKEN = Disposables.disposed();

	volatile @Nullable Future<?> future;

	static final AtomicReferenceFieldUpdater<SchedulerTask, @Nullable Future> FUTURE =
			AtomicReferenceFieldUpdater.newUpdater(SchedulerTask.class, Future.class, "future");

	volatile @Nullable Disposable parent;

	static final AtomicReferenceFieldUpdater<SchedulerTask, @Nullable Disposable> PARENT =
			AtomicReferenceFieldUpdater.newUpdater(SchedulerTask.class, Disposable.class, "parent");

	@Nullable Thread thread;

	SchedulerTask(Runnable task, @Nullable Disposable parent) {
		this.task = task;
		PARENT.lazySet(this, parent);
	}

	@Override
	public @Nullable Void call() {
		thread = Thread.currentThread();
		Disposable d = null;
		try {
			for (;;) {
				d = parent;
				if (d == TAKEN || d == null) {
					break;
				}
				if (PARENT.compareAndSet(this, d, TAKEN)) {
					break;
				}
			}
			try {
				task.run();
			}
			catch (Throwable ex) {
				Schedulers.handleError(ex);
			}
		}
		finally {
			thread = null;
			Future<?> f;
			for (;;) {
				f = future;
				if (f == CANCELLED || FUTURE.compareAndSet(this, f, FINISHED)) {
					break;
				}
			}
			if (d != null) {
				d.dispose();
			}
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
			if (o == FINISHED) {
				return;
			}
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
		Future<?> a = future;
		return FINISHED == a || CANCELLED == a;
	}

	@Override
	public void dispose() {
		for (;;) {
			Future<?> f = future;
			if (f == FINISHED || f == CANCELLED) {
				break;
			}
			if (FUTURE.compareAndSet(this, f, CANCELLED)) {
				if (f != null) {
					f.cancel(thread != Thread.currentThread());
				}
				break;
			}
		}

		Disposable d;
		for (;;) {
			d = parent;
			if (d == TAKEN || d == null) {
				break;
			}
			if (PARENT.compareAndSet(this, d, TAKEN)) {
				d.dispose();
				break;
			}
		}
	}
}
