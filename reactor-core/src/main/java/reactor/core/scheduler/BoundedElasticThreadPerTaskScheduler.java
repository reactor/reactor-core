/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import org.jspecify.annotations.Nullable;
import reactor.core.Disposable;
import reactor.core.Scannable;

/**
 * This {@link BoundedElasticThreadPerTaskScheduler} variant is included when Reactor is
 * used with JDK versions lower than 21, and all methods raise an
 * {@link UnsupportedOperationException}. An alternative variant is available for use on
 * JDK 21+ where virtual threads are supported.
 */
final class BoundedElasticThreadPerTaskScheduler
		implements Scheduler, SchedulerState.DisposeAwaiter<BoundedElasticThreadPerTaskScheduler.BoundedServices>, Scannable {

	BoundedElasticThreadPerTaskScheduler(int maxThreads, int maxTaskQueuedPerThread, ThreadFactory factory) {
		throw new UnsupportedOperationException("Unsupported in JDK lower than 21");
	}

	@Override
	public boolean await(BoundedServices resource, long timeout, TimeUnit timeUnit)
			throws InterruptedException {
		return false;
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		return null;
	}

	@Override
	public Disposable schedule(Runnable task) {
		throw new UnsupportedOperationException("Unsupported in JDK lower than 21");
	}

	@Override
	public Worker createWorker() {
		throw new UnsupportedOperationException("Unsupported in JDK lower than 21");
	}

	static final class BoundedServices {
		private BoundedServices() {

		}

		BoundedServices(BoundedElasticThreadPerTaskScheduler parent) {}
	}
}