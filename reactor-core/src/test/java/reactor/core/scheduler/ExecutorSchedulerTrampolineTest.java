/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.util.concurrent.Executor;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Stephane Maldini
 */
public class ExecutorSchedulerTrampolineTest extends AbstractSchedulerTest {

	@Override
	protected boolean shouldCheckInit() {
		return false;
	}

	@Override
	protected boolean shouldCheckDisposeTask() {
		return false;
	}

	@Override
	protected Scheduler scheduler() {
		return Schedulers.fromExecutor(Runnable::run, true);
	}

	@Override
	protected Scheduler freshScheduler() {
		return new ExecutorScheduler(Runnable::run, true);
	}

	@Override
	protected boolean shouldCheckDirectTimeScheduling() {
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

	@Test
	public void scanParent() {
		Executor plainExecutor = new ExecutorSchedulerTest.PlainExecutor();
		Executor scannableExecutor = new ExecutorSchedulerTest.ScannableExecutor();

		Scheduler.Worker workerScannableParent =
				new ExecutorScheduler.ExecutorSchedulerWorker(scannableExecutor);
		Scheduler.Worker workerPlainParent =
				new ExecutorScheduler.ExecutorSchedulerWorker(plainExecutor);

		try {
			assertThat(Scannable.from(workerScannableParent).scan(Scannable.Attr.PARENT))
					.as("workerScannableParent")
					.isSameAs(scannableExecutor);

			assertThat(Scannable.from(workerPlainParent).scan(Scannable.Attr.PARENT))
					.as("workerPlainParent")
					.isNull();
		}
		finally {
			workerPlainParent.dispose();
			workerScannableParent.dispose();
		}
	}

	@Test
	public void scanBuffered() throws InterruptedException {
		ExecutorScheduler.ExecutorSchedulerTrampolineWorker worker =
				new ExecutorScheduler.ExecutorSchedulerTrampolineWorker(task -> new Thread(task, "scanBuffered_Trampolining").start());

		Runnable task = () -> {
			System.out.println(Thread.currentThread().getName());
			try { Thread.sleep(1000); } catch (InterruptedException e) { e.printStackTrace(); }
		};
		try {
			//all tasks are actually executed on a single thread, starting immediately with 1st task
			worker.schedule(task);
			worker.schedule(task);
			worker.schedule(task);

			Thread.sleep(200);
			//buffered peeks into the queue of pending tasks, 1 executing and 2 pending
			assertThat(worker.scan(Scannable.Attr.BUFFERED)).isEqualTo(2);

			worker.dispose();

			assertThat(worker.scan(Scannable.Attr.BUFFERED)).isZero();
		}
		finally {
			worker.dispose();
		}
	}
}
