/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.test.subscriber.AssertSubscriber;

public class MonoMapNotNullTest {

	@Test
	public void regularMapper() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Mono.just(1)
				.mapNotNull(v -> v * 2)
				.subscribe(ts);

		ts.assertValues(2)
				.assertComplete()
				.assertNoError();
	}

	@Test
	public void mapperProducingNulls() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Mono.just(1)
				.mapNotNull(v -> v % 2 == 0 ? v * 2 : null)
				.subscribe(ts);

		ts.assertComplete()
				.assertNoError();
	}

	@Test
	public void mapperThrowingException() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Mono.just(1)
				.<Integer>mapNotNull(v -> {throw new RuntimeException();})
				.subscribe(ts);

		ts.assertError(RuntimeException.class);
	}}
