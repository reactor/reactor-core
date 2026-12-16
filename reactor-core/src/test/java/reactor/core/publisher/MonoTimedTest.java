/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;

import reactor.core.CoreSubscriber;
import reactor.core.Scannable.Attr;
import reactor.core.scheduler.Schedulers;

import static org.assertj.core.api.Assertions.assertThat;
import static reactor.core.Scannable.Attr.RunStyle.SYNC;

/**
 * @author Simon Baslé
 */
class MonoTimedTest {

	@Test
	void schedulerIsPassedToFluxTimedSubscriber() {
		final MonoTimed<String> operator = new MonoTimed<>(Mono.just("example"), Schedulers.boundedElastic());

		final CoreSubscriber<? super String> subscriber = operator.subscribeOrReturn(Operators.emptySubscriber());

		assertThat(subscriber).isInstanceOfSatisfying(FluxTimed.TimedSubscriber.class, ts ->
				assertThat(ts.clock).as("clock").isSameAs(Schedulers.boundedElastic()));
	}

	@Test
	void scanOperator() {
		Mono<String> source = Mono.just("example");
		MonoTimed<String> operator = new MonoTimed<>(source, Schedulers.immediate());

		assertThat(operator.scan(Attr.RUN_STYLE)).as("RUN_STYLE").isSameAs(SYNC);
		assertThat(operator.scan(Attr.PREFETCH)).as("PREFETCH").isEqualTo(0);
		assertThat(operator.scan(Attr.PARENT)).as("PARENT").isSameAs(source);
	}

}