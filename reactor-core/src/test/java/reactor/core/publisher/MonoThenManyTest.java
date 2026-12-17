/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;
import reactor.test.subscriber.AssertSubscriber;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Stephane Maldini
 */
public class MonoThenManyTest {

	@Test
	public void testThenManySameType() {
		Flux<String> test = Mono.just("A")
		                        .thenMany(Flux.just("C", "D"));

		AssertSubscriber<String> ts = AssertSubscriber.create();
		test.subscribe(ts);
		ts.assertValues("C", "D");
		ts.assertComplete();
	}

	@Test
	public void testThenManyRepeated() {
		Flux<Integer> test = Mono.just("A")
		                         .thenMany(Flux.just("C", "D"))
		                         .thenMany(Flux.just(1, 2));

		assertThat(test).isInstanceOf(FluxConcatArray.class);
		FluxConcatArray<Integer> s = (FluxConcatArray<Integer>) test;

		assertThat(s.array).hasSize(2);

		AssertSubscriber<Integer> ts = AssertSubscriber.create();
		test.subscribe(ts);
		ts.assertValues(1, 2);
		ts.assertComplete();
	}

	@Test
	public void testThenManyDifferentType() {
		Flux<String> test = Mono.just(1)
		                        .thenMany(Flux.just("C", "D"));

		AssertSubscriber<String> ts = AssertSubscriber.create();
		test.subscribe(ts);
		ts.assertValues("C", "D");
		ts.assertComplete();
	}
}
