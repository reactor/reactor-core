/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.function.Supplier;

import static reactor.core.scheduler.Schedulers.BOUNDED_ELASTIC;
import static reactor.core.scheduler.Schedulers.DEFAULT_BOUNDED_ELASTIC_ON_VIRTUAL_THREADS;
import static reactor.core.scheduler.Schedulers.DEFAULT_BOUNDED_ELASTIC_QUEUESIZE;
import static reactor.core.scheduler.Schedulers.DEFAULT_BOUNDED_ELASTIC_SIZE;
import static reactor.core.scheduler.Schedulers.LOOM_BOUNDED_ELASTIC;
import static reactor.core.scheduler.Schedulers.newBoundedElastic;
import static reactor.core.scheduler.Schedulers.factory;

/**
 * JDK 21+ Specific implementation of BoundedElasticScheduler supplier which uses
 * {@link java.lang.ThreadBuilders.VirtualThreadFactory} instead of the default
 * {@link ReactorThreadFactory} when one enables virtual thread support
 */
class BoundedElasticSchedulerSupplier implements Supplier<Scheduler> {

	@Override
	public Scheduler get() {
		if (DEFAULT_BOUNDED_ELASTIC_ON_VIRTUAL_THREADS) {
			Scheduler scheduler = factory.newThreadPerTaskBoundedElastic(
					DEFAULT_BOUNDED_ELASTIC_SIZE,
					DEFAULT_BOUNDED_ELASTIC_QUEUESIZE,
					Thread.ofVirtual()
					      .name(LOOM_BOUNDED_ELASTIC + "-", 1)
					      .uncaughtExceptionHandler(Schedulers::defaultUncaughtException)
					      .factory());
			scheduler.init();
			return scheduler;
		}
		return newBoundedElastic(DEFAULT_BOUNDED_ELASTIC_SIZE,
				DEFAULT_BOUNDED_ELASTIC_QUEUESIZE,
				BOUNDED_ELASTIC,
				BoundedElasticScheduler.DEFAULT_TTL_SECONDS,
				true);
	}
}
