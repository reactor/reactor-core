/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.concurrent.ThreadFactory;
import java.util.function.BiConsumer;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * The {@link VirtualThread} Reactor {@link ThreadFactory} to be used with
 * {@link BoundedElasticThreadPerTaskScheduler}, delegates all allocations to real {@link
 * java.lang.ThreadBuilders.VirtualThreadFactory}
 *
 * @author Oleh Dokuka
 */
class VirtualThreadFactory implements ThreadFactory,
                                      Thread.UncaughtExceptionHandler {

	final ThreadFactory                         delegate;
	final @Nullable BiConsumer<Thread, Throwable> uncaughtExceptionHandler;

	VirtualThreadFactory(String name,
			boolean inheritThreadLocals,
			@Nullable BiConsumer<Thread, Throwable> uncaughtExceptionHandler) {
		this.uncaughtExceptionHandler = uncaughtExceptionHandler;
		this.delegate = Thread.ofVirtual()
		      .name(name, 1)
		      .uncaughtExceptionHandler(this)
			  .inheritInheritableThreadLocals(inheritThreadLocals)
		      .factory();
	}

	@Override
	public final Thread newThread(@NonNull Runnable runnable) {
		return delegate.newThread(runnable);
	}

	@Override
	public void uncaughtException(Thread t, Throwable e) {
		if (uncaughtExceptionHandler == null) {
			return;
		}

		uncaughtExceptionHandler.accept(t,e);
	}
}
