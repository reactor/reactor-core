/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher.tck;

import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.reactivestreams.Publisher;
import org.reactivestreams.tck.TestEnvironment;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * @author Stephane Maldini
 */
public abstract class AbstractFluxVerification
		extends org.reactivestreams.tck.PublisherVerification<Integer> {


	private final Map<Thread, AtomicLong> counters = new ConcurrentHashMap<>();

	final int batch = 1024;

	AbstractFluxVerification() {
		super(new TestEnvironment(false));
	}

	abstract Flux<Integer> transformFlux(Flux<Integer> f);

	@Override
	public Publisher<Integer> createPublisher(long elements) {
		if (elements <= Integer.MAX_VALUE) {
			return Flux.range(1, (int) elements)
			           .filter(integer -> true)
			           .map(integer -> integer)
			           .transform(this::transformFlux);
		}
		else {
			final Random random = new Random();

			return Mono.fromCallable(random::nextInt)
			           .repeat()
			           .map(Math::abs)
			           .transform(this::transformFlux);
		}
	}

	@Override
	public Publisher<Integer> createFailedPublisher() {
		return Flux.<Integer>error(new Exception("boom"))
				.transform(this::transformFlux);
	}

	protected void monitorThreadUse(Object val) {
		AtomicLong counter = counters.get(Thread.currentThread());
		if (counter == null) {
			counter = new AtomicLong();
			counters.put(Thread.currentThread(), counter);
		}
		counter.incrementAndGet();
	}

}
