/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

/**
 * @author Stephane Maldini
 */
public class SingleWorkerAroundTimerSchedulerTest extends AbstractSchedulerTest {

	@Override
	protected boolean shouldCheckDisposeTask() {
		return false;
	}

	@Override
	protected boolean shouldCheckWorkerTimeScheduling() {
		return false;
	}

	@Override
	protected boolean shouldCheckSupportRestart() {
		return false;
	}

	@Override
	protected boolean shouldCheckInit() {
		return false;
	}

	@Override
	protected Scheduler scheduler() {
		return Schedulers.single(Schedulers.newSingle("singleWorkerTimer"));
	}

	@Override
	protected Scheduler freshScheduler() {
		return Schedulers.single(Schedulers.factory.newSingle(new ReactorThreadFactory(
				"SingleSchedulerTest", SingleScheduler.COUNTER, false, true,
				Schedulers::defaultUncaughtException
		)));
	}
}
