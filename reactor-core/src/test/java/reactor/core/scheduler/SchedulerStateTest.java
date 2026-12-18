/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SchedulerStateTest {

	// see https://github.com/reactor/reactor-core/issues/4478
	@Test
	void transitionAwaitsOnDaemonThread() {
		AtomicReference<Thread> awaitingThread = new AtomicReference<>();
		SchedulerState<String> state = SchedulerState.transition("initial", "next",
				(resource, timeout, unit) -> {
					awaitingThread.set(Thread.currentThread());
					return true;
				});

		state.onDispose.block(Duration.ofSeconds(5));

		Thread thread = awaitingThread.get();
		assertThat(thread).isNotNull();
		assertThat(thread.isDaemon()).as("daemon").isTrue();
		assertThat(thread.getName()).startsWith("reactor-dispose-awaiter-");
	}

	@Test
	void awaiterThreadHasNormalPriorityRegardlessOfCaller() throws InterruptedException {
		AtomicReference<Thread> created = new AtomicReference<>();
		Thread caller = new Thread(() -> created.set(
				SchedulerState.DisposeAwaiterRunnable.newAwaiterThread(() -> {})));
		caller.setPriority(Thread.MIN_PRIORITY);
		caller.start();
		caller.join(5000);

		Thread thread = created.get();
		assertThat(thread).isNotNull();
		assertThat(thread.getPriority()).as("priority").isEqualTo(Thread.NORM_PRIORITY);
		assertThat(thread.isDaemon()).as("daemon").isTrue();
		assertThat(thread.getName()).startsWith("reactor-dispose-awaiter-");
	}

	@Test
	void disposeGracefullyLeavesNoNonDaemonAwaiterThread() {
		Schedulers.newSingle("disposeGracefullyLeavesNoNonDaemonAwaiterThread")
		          .disposeGracefully()
		          .block(Duration.ofSeconds(5));

		List<Thread> awaiterThreads = Thread.getAllStackTraces()
		                                    .keySet()
		                                    .stream()
		                                    .filter(t -> t.getName().startsWith("reactor-dispose-awaiter-"))
		                                    .collect(Collectors.toList());

		assertThat(awaiterThreads).isNotEmpty()
		                          .allMatch(Thread::isDaemon, "daemon");
	}
}
