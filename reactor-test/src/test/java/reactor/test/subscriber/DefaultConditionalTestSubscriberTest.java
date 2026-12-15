/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test.subscriber;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;

import reactor.core.publisher.Operators;
import reactor.core.publisher.Signal;
import reactor.util.context.Context;

import static org.assertj.core.api.Assertions.as;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.THROWABLE;

/**
 * @author Simon Baslé
 */
class DefaultConditionalTestSubscriberTest {

	@Test
	void tryOnNextPassesAddsToList() {
		ConditionalTestSubscriber<Integer> testSubscriber = TestSubscriber.builder().buildConditional(v -> true);

		testSubscriber.tryOnNext(2);

		assertThat(testSubscriber.getReceivedOnNext()).containsExactly(2);
	}

	@Test
	void tryOnNextPassesPostCancellationAddsToBothLists() {
		ConditionalTestSubscriber<Integer> testSubscriber = TestSubscriber.builder().buildConditional(v -> true);

		testSubscriber.tryOnNext(1);
		testSubscriber.cancel();
		testSubscriber.tryOnNext(2);

		assertThat(testSubscriber.getReceivedOnNext()).containsExactly(1, 2);
		assertThat(testSubscriber.getReceivedOnNextAfterCancellation()).containsExactly(2);
		assertThat(testSubscriber.isCancelled()).as("isCancelled").isTrue();
	}

	@Test
	void tryOnNextNotPassingMakesItDisappear() {
		ConditionalTestSubscriber<Integer> testSubscriber = TestSubscriber.builder().buildConditional(v -> false);

		testSubscriber.tryOnNext(1);
		testSubscriber.tryOnNext(2);

		assertThat(testSubscriber.getReceivedOnNext()).as("onNext").isEmpty();
		assertThat(testSubscriber.getReceivedOnNextAfterCancellation()).as("onNextAfterCancellation").isEmpty();
		assertThat(testSubscriber.getProtocolErrors()).as("protocolErrors").isEmpty();
	}

	@Test
	void tryOnNextNotPassingForwardsToDiscardHandler() {
		final List<Object> discarded = new CopyOnWriteArrayList<>();
		ConditionalTestSubscriber<Integer> testSubscriber = TestSubscriber.builder()
				.contextPutAll(Operators.enableOnDiscard(Context.empty(), discarded::add))
				.buildConditional(v -> false);

		testSubscriber.tryOnNext(1);
		testSubscriber.tryOnNext(2);

		assertThat(testSubscriber.getReceivedOnNext()).as("onNext").isEmpty();
		assertThat(testSubscriber.getReceivedOnNextAfterCancellation()).as("onNextAfterCancellation").isEmpty();
		assertThat(testSubscriber.getProtocolErrors()).as("protocolErrors").isEmpty();

		assertThat(discarded).as("discarded list").containsExactly(1, 2);
	}

	@Test
	void tryOnNextWhenTerminatedAddsToProtocolErrors() {
		ConditionalTestSubscriber<Integer> testSubscriber = TestSubscriber.builder()
				.buildConditional(v -> true);

		testSubscriber.tryOnNext(1);
		testSubscriber.onComplete();
		testSubscriber.tryOnNext(2);

		assertThat(testSubscriber.getReceivedOnNext())
				.as("onNext")
				.containsExactly(1);
		assertThat(testSubscriber.getProtocolErrors())
				.as("protocolErrors")
				.containsExactly(Signal.next(2));
	}

	@Test
	void tryOnNextPredicateThatThrowsTriggersOnError() {
		ConditionalTestSubscriber<Integer> testSubscriber = TestSubscriber.builder()
				.buildConditional(v -> {
					if (v == 1) return true;
					throw new IllegalStateException("boom");
				});

		testSubscriber.tryOnNext(1);
		testSubscriber.tryOnNext(2);
		testSubscriber.onError(new IllegalStateException("error after tryOnNext"));

		assertThat(testSubscriber.getReceivedOnNext())
				.as("onNext")
				.containsExactly(1);
		assertThat(testSubscriber.isTerminatedError()).as("isTerminatedError").isTrue();
		assertThat(testSubscriber.expectTerminalError()).as("expectTerminalError")
				.hasMessage("boom")
				.isInstanceOf(IllegalStateException.class);
		assertThat(testSubscriber.getProtocolErrors())
				.as("protocolErrors")
				.extracting(Signal::getThrowable)
				.singleElement(as(THROWABLE))
				.isInstanceOf(IllegalStateException.class)
				.hasMessage("error after tryOnNext");
	}

}