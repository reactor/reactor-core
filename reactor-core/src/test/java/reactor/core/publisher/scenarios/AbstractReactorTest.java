/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher.scenarios;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * @author Stephane Maldini
 */
public abstract class AbstractReactorTest {

	protected static Scheduler      asyncGroup;
	protected static Scheduler      ioGroup;

	protected final Map<Thread, AtomicLong> counters = new ConcurrentHashMap<>();

	@BeforeAll
	public static void loadEnv() {
		ioGroup = Schedulers.newBoundedElastic(4, Integer.MAX_VALUE, "work");
		asyncGroup = Schedulers.newParallel("parallel", 4);
	}

	@AfterAll
	public static void closeEnv() {
		ioGroup.dispose();
		asyncGroup.dispose();
	}

	static {
		System.setProperty("reactor.trace.cancel", "true");
	}

	protected void monitorThreadUse() {
		monitorThreadUse(null);
	}

	protected void monitorThreadUse(Object val) {
		AtomicLong counter = counters.get(Thread.currentThread());
		if (counter == null) {
			counter = new AtomicLong();
			AtomicLong prev = counters.putIfAbsent(Thread.currentThread(), counter);
			if(prev != null){
				counter = prev;
			}
		}
		counter.incrementAndGet();
	}
}
