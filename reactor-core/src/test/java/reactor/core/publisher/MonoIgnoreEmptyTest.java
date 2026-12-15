/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Scannable;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoIgnoreEmptyTest {

	@Test
	public void normal() {
		StepVerifier.create(Flux.just(1)
		                        .thenEmpty(Flux.empty()))
		            .verifyComplete();
	}

	@Test
	public void normal3() {
		StepVerifier.create(Flux.just(1)
		                        .then())
		            .verifyComplete();
	}

	@Test
	public void scanSubscriber() {
		CoreSubscriber<String> actual = new LambdaMonoSubscriber<>(null, e -> {}, null, null);
		MonoIgnoreElements.IgnoreElementsSubscriber<String> test = new
				MonoIgnoreElements.IgnoreElementsSubscriber<>(actual);
		Subscription sub = Operators.emptySubscription();
		test.onSubscribe(sub);

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(sub);
		assertThat(test.scan(Scannable.Attr.ACTUAL)).isSameAs(actual);
	}

}
