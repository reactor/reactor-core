/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher.scenarios;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

public class ScatterGatherTests {

	@Test
	public void test() throws Exception {

		Flux.just("red", "white", "blue")
		    .log("source")
		    .flatMap(value -> Mono.fromCallable(() -> {
								    Thread.sleep(1000);
								    return value;
							    }).subscribeOn(Schedulers.boundedElastic()))
		    .log("merged")
		    .collect(Result::new, Result::add)
		    .doOnNext(Result::stop)
		    .log("accumulated")
		    .toFuture()
			.get();
	}

	final class Result {

		private ConcurrentMap<String, AtomicLong> counts = new ConcurrentHashMap<>();

		private long timestamp = System.currentTimeMillis();

		private long duration;

		public long add(String colour) {
			AtomicLong value = counts.getOrDefault(colour, new AtomicLong());
			counts.putIfAbsent(colour, value);
			return value.incrementAndGet();
		}

		public void stop() {
			this.duration = System.currentTimeMillis() - timestamp;
		}

		public long getDuration() {
			return duration;
		}

		public Map<String, AtomicLong> getCounts() {
			return counts;
		}

		@Override
		public String toString() {
			return "Result [duration=" + duration + ", counts=" + counts + "]";
		}

	}

}
