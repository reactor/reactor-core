/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import org.assertj.core.api.Assumptions;
import org.junit.jupiter.api.Assertions;

class GenericBoundedElasticThreadPerTaskSchedulerTest extends AbstractSchedulerTest {


	static boolean SUPPORTED;

	static {
		try {
			new VirtualThreadFactory("threadPerTaskBoundedElasticSchedulerTest",
					false,
					Schedulers::defaultUncaughtException);
			SUPPORTED = true;
		}
		catch (Throwable t) {
			SUPPORTED = false;
		}
	}

	@Override
	protected BoundedElasticThreadPerTaskScheduler scheduler() {
		BoundedElasticThreadPerTaskScheduler test = freshScheduler();
		test.init();
		return test;
	}

	@Override
	protected BoundedElasticThreadPerTaskScheduler freshScheduler() {
		Assumptions.assumeThat(SUPPORTED).isTrue();
		return new BoundedElasticThreadPerTaskScheduler(4,
				Integer.MAX_VALUE,
				new VirtualThreadFactory(
						"threadPerTaskBoundedElasticSchedulerTest", false,
						Schedulers::defaultUncaughtException));
	}

	@Override
	protected boolean shouldCheckInterrupted() {
		return true;
	}

	@Override
	protected boolean shouldCheckMultipleDisposeGracefully() {
		return true;
	}

	@Override
	protected boolean shouldCheckSupportRestart() {
		return false;
	}
}