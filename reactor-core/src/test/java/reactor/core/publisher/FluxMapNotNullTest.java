/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.test.subscriber.AssertSubscriber;

public class FluxMapNotNullTest {

	@Test
	public void regularMapper() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Flux.range(1, 5)
				.mapNotNull(v -> v * 2)
				.subscribe(ts);

		ts.assertValues(2, 4, 6, 8, 10)
				.assertComplete()
				.assertNoError();
	}

	@Test
	public void mapperProducingNulls() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Flux.range(1, 5)
				.mapNotNull(v -> v % 2 == 0 ? v * 2 : null)
				.subscribe(ts);

		ts.assertValues(4, 8)
				.assertComplete()
				.assertNoError();
	}

	@Test
	public void mapperThrowingException() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Flux.range(1, 5)
				.<Integer>mapNotNull(v -> {throw new RuntimeException();})
				.subscribe(ts);

		ts.assertError(RuntimeException.class);
	}
}
