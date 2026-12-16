/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import reactor.core.publisher.Operators;
import reactor.test.AssertionsUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * @author Simon Baslé
 */
class QueueSubscriptionTest {

	@Test
	void assertJShouldProperlyFormatQueueSubscription() {
		//on purpose, doesn't set any particular representation for QueueSubscriptions
		Fuseable.QueueSubscription<?> queueSubscription = new Fuseable.QueueSubscription<Object>() {
			@Override
			public int requestFusion(int requestedMode) {
				return 0;
			}

			@Override
			public Object poll() {
				return null;
			}

			@Override
			public int size() {
				return 0;
			}

			@Override
			public boolean isEmpty() {
				return false;
			}

			@Override
			public void clear() {

			}

			@Override
			public void request(long n) {

			}

			@Override
			public void cancel() {

			}

			@Override
			public String toString() {
				return "ThisIsNotAQueue";
			}
		};

		assertThatExceptionOfType(AssertionError.class)
				.isThrownBy(() -> {
					assertThat(queueSubscription).isSameAs("foo");
				})
		.withMessage("\n" +
			"Expecting actual:\n" +
			"  ThisIsNotAQueue\n" +
			"and:\n" +
			"  \"foo\"\n" +
			"to refer to the same object");
	}

}
