/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.function.Supplier;

import reactor.util.Logger;
import reactor.util.Loggers;

import static reactor.core.scheduler.Schedulers.BOUNDED_ELASTIC;
import static reactor.core.scheduler.Schedulers.DEFAULT_BOUNDED_ELASTIC_ON_VIRTUAL_THREADS;
import static reactor.core.scheduler.Schedulers.DEFAULT_BOUNDED_ELASTIC_QUEUESIZE;
import static reactor.core.scheduler.Schedulers.DEFAULT_BOUNDED_ELASTIC_SIZE;
import static reactor.core.scheduler.Schedulers.newBoundedElastic;

/**
 * JDK 8 Specific implementation of BoundedElasticScheduler supplier, which warns when
 * one enables virtual thread support. An alternative variant is available for use on JDK 21+
 * where virtual threads are supported.
 */
class BoundedElasticSchedulerSupplier implements Supplier<Scheduler> {

	static final Logger logger = Loggers.getLogger(BoundedElasticSchedulerSupplier.class);

	@Override
	public Scheduler get() {
		if (DEFAULT_BOUNDED_ELASTIC_ON_VIRTUAL_THREADS) {
			logger.warn(
					"Virtual Threads support is not available on the given JVM. Falling back to default BoundedElastic setup");
		}

		return newBoundedElastic(DEFAULT_BOUNDED_ELASTIC_SIZE,
				DEFAULT_BOUNDED_ELASTIC_QUEUESIZE,
				BOUNDED_ELASTIC,
				BoundedElasticScheduler.DEFAULT_TTL_SECONDS,
				true);
	}
}
