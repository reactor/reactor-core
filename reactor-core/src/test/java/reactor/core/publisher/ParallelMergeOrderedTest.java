/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.Scannable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.test.publisher.TestPublisher;
import reactor.util.concurrent.Queues;
import reactor.util.function.Tuple2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ParallelMergeOrderedTest {

	@ParameterizedTest
	@ValueSource(booleans = {true, false})
	void railFailureTerminatesOrderedMerge(boolean fuseable) {
		IllegalStateException failure = new IllegalStateException("rail failure");
		Flux<Integer> source = Flux.range(0, 3);
		if (!fuseable) {
			source = source.hide();
		}

		Flux<Integer> ordered = source.parallel(2)
				.doOnNext(value -> {
					throw failure;
				})
				.ordered(Comparator.naturalOrder());

		StepVerifier.create(ordered, 0)
				.expectErrorMatches(error -> error == failure)
				.verify(Duration.ofSeconds(1));
	}

	@Test
	void railFailureCancelsOtherRails() {
		IllegalStateException failure = new IllegalStateException("rail failure");
		AtomicBoolean cancelled = new AtomicBoolean();
		Flux<Integer> waitingRail = Flux.<Integer>never().doOnCancel(() -> cancelled.set(true));

		Flux<Integer> ordered = ParallelFlux.from(waitingRail, Flux.<Integer>error(failure))
				.ordered(Comparator.naturalOrder());

		StepVerifier.create(ordered)
				.expectErrorMatches(error -> error == failure)
				.verify(Duration.ofSeconds(1));
		assertThat(cancelled.get()).isTrue();
	}

	@Test
	void delayedFlatMapFailureTerminatesWithAnIdleRail() {
		IllegalStateException failure = new IllegalStateException("rail failure");
		Flux<Integer> ordered = Flux.just(1)
				.concatWith(Flux.never())
				.delayElements(Duration.ofMillis(10))
				.parallel(2)
				.runOn(Schedulers.parallel())
				.<Integer>flatMap(value -> {
					throw failure;
				})
				.ordered(Comparator.naturalOrder());

		StepVerifier.create(ordered)
				.expectErrorMatches(error -> error == failure)
				.verify(Duration.ofSeconds(5));
	}

	@Test
	void railFailureDiscardsPrefetchedValuesWithoutDemand() {
		IllegalStateException failure = new IllegalStateException("rail failure");
		Flux<Integer> buffered = Flux.just(1, 2);
		Flux<Integer> ordered = ParallelFlux.from(buffered, Flux.<Integer>error(failure))
				.ordered(Comparator.naturalOrder());

		StepVerifier.create(ordered, 0)
				.expectErrorMatches(error -> error == failure)
				.verifyThenAssertThat(Duration.ofSeconds(1))
				.hasDiscardedExactly(1, 2);
	}

	@Test
	void sharedSourceFailureIsReportedOnceWithoutDemand() {
		IllegalStateException failure = new IllegalStateException("source failure");
		Flux<Integer> ordered = Flux.<Integer>error(failure)
				.parallel(4)
				.ordered(Comparator.naturalOrder());

		StepVerifier.create(ordered, 0)
				.expectErrorMatches(error -> error == failure)
				.verifyThenAssertThat(Duration.ofSeconds(1))
				.hasNotDroppedErrors();
	}

	@Test
	void sharedSourceFailureDuringDrainKeepsOriginalError() {
		TestPublisher<Integer> source = TestPublisher.create();
		IllegalStateException failure = new IllegalStateException("source failure");
		Flux<Integer> ordered = source.flux()
				.parallel(2)
				.ordered(Comparator.naturalOrder())
				.doOnNext(value -> source.error(failure));

		StepVerifier.create(ordered, 0)
				// Buffer both values so the request starts the merge drain outside the source drain.
				.then(() -> source.next(1, 2))
				.thenRequest(1)
				.expectNext(1)
				.expectErrorMatches(error -> error == failure)
				.verifyThenAssertThat(Duration.ofSeconds(1))
				.hasNotDroppedErrors()
				.hasDiscardedExactly(2);
	}

	@Test
	void distinctRailFailuresDuringDrainDeliverOnlyTheFirst() {
		TestPublisher<Integer> left = TestPublisher.create();
		TestPublisher<Integer> right = TestPublisher.create();
		IllegalStateException first = new IllegalStateException("left");
		IllegalStateException second = new IllegalStateException("right");
		Flux<Integer> ordered = ParallelFlux.from(left.flux(), right.flux())
				.ordered(Comparator.naturalOrder())
				.doOnNext(value -> {
					left.error(first);
					right.error(second);
				});

		StepVerifier.create(ordered, 0)
				.then(() -> {
					left.next(1);
					right.next(2);
				})
				.thenRequest(1)
				.expectNext(1)
				.expectErrorMatches(error -> error == first)
				.verifyThenAssertThat(Duration.ofSeconds(1))
				.hasDroppedErrorsSatisfying(errors -> assertThat(errors).containsExactly(second))
				.hasDiscardedExactly(2);
	}

	@Test
	void distinctFailureAfterCancellationIsDropped() {
		TestPublisher<Integer> left = TestPublisher.create();
		TestPublisher<Integer> right = TestPublisher.createNoncompliant(TestPublisher.Violation.DEFER_CANCELLATION);
		IllegalStateException first = new IllegalStateException("failure");
		IllegalStateException second = new IllegalStateException("failure");
		Flux<Integer> ordered = ParallelFlux.from(left.flux(), right.flux())
				.ordered(Comparator.naturalOrder());

		StepVerifier.create(ordered)
				.then(() -> {
					left.error(first);
					right.assertCancelled();
					right.error(second);
				})
				.expectErrorMatches(error -> error == first)
				.verifyThenAssertThat(Duration.ofSeconds(1))
				.hasDroppedErrorsSatisfying(errors -> assertThat(errors).containsExactly(second));
	}

	// see https://github.com/reactor/reactor-core/issues/1958
	@Test
	void dealsWithPrefetchLargerThanSmallBufferSize() {
		int parallelism = 2;  // parallelism must be > 1 to expose issue
		int bufferS = Queues.SMALL_BUFFER_SIZE;
		int orderedPrefetch = bufferS + 128; // if orderedPrefetch > bufferS then operator used to drop elements and eventually hang

		final AtomicInteger prev = new AtomicInteger(-1);

		Flux.range(0, 200_000)
		    .subscribeOn(Schedulers.newSingle("init", true))
		    .parallel(parallelism, bufferS)
		    .runOn(Schedulers.newParallel("process", parallelism, true), bufferS)
		    .map(i -> i)
		    .ordered(Comparator.comparing(i -> i), orderedPrefetch)
		    .as(StepVerifier::create)
		    .thenConsumeWhile(current -> {
			    int previous = prev.getAndSet(current);
			    try {
				    assertThat(current)
						    .withFailMessage("elements dropped: prev: %d, next: %d, lost: %d\n", previous, current, current - previous)
						    .isEqualTo(previous + 1);
			    }
			    catch (AssertionError ae) {
				    ae.printStackTrace();
			    }
			    return true;
		    })
		    .expectComplete()
		    .verify(Duration.ofSeconds(5)); //should run in 3s
	}

	@Test
	public void reorderingByIndex() {
		final int LOOPS = 100;
		final int PARALLELISM = 2;
		final List<Integer> ordered = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);

		int notShuffled = 0;
		for (int i = 0; i < LOOPS; i++) {
			final Scheduler SCHEDULER = Schedulers.newParallel("test", PARALLELISM);
			final List<Integer> disordered = Collections.synchronizedList(new ArrayList<>());

			List<Integer> reordered = Flux.fromIterable(ordered)
			                         .hide()
			                         .index()
			                         .parallel(PARALLELISM)
			                         .runOn(SCHEDULER)
			                         .doOnNext(t2 -> disordered.add(t2.getT2()))
			                         .ordered(Comparator.comparing(Tuple2::getT1))
			                         .map(Tuple2::getT2)
			                         .collectList()
			                         .block();

			SCHEDULER.dispose();

			assertThat(reordered).containsExactlyElementsOf(ordered);
			assertThat(disordered).containsExactlyInAnyOrderElementsOf(ordered);

			try {
				assertThat(disordered).doesNotContainSequence(ordered);
				System.out.println("parallel shuffled the collection into " + disordered);
				break;
			}
			catch (AssertionError e) {
				notShuffled++;
			}
		}
		if (notShuffled > 0) {
			System.out.println("not shuffled loops: " + notShuffled);
		}

		assertThat(LOOPS - notShuffled)
				.as("at least one run shuffled")
				.isGreaterThan(0);
	}

	@Test
	public void rejectPrefetchZero() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new ParallelMergeOrdered<>(null, 0, null))
				.withMessage("prefetch > 0 required but it was 0");
	}

	@Test
	public void rejectPrefetchNegative() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new ParallelMergeOrdered<>(null,-1, null))
				.withMessage("prefetch > 0 required but it was -1");
	}

	@Test
	public void getPrefetch() {
		ParallelMergeOrdered<Integer> test = new ParallelMergeOrdered<>(null, 123, null);

		assertThat(test.getPrefetch()).isEqualTo(123);
	}

	@Test
	public void getPrefetchAPI() {
		Flux<Integer> test = Flux.range(1, 10)
		                         .parallel()
		                         .ordered(Comparator.naturalOrder(), 123);

		assertThat(test.getPrefetch()).isEqualTo(123);
	}

	@Test
	public void scanUnsafe() {
		ParallelFlux<Integer> source = Flux.range(1, 10)
		                                   .parallel(2);
		ParallelMergeOrdered<Integer> test = new ParallelMergeOrdered<>(source, 123, null);

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(source);
		assertThat(test.scan(Scannable.Attr.PREFETCH)).isEqualTo(123);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);

		assertThat(test.scan(Scannable.Attr.NAME)).isNull();
	}
}
