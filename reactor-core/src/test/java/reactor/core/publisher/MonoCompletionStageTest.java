/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;

import reactor.core.Scannable;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

public class
MonoCompletionStageTest {

	//https://github.com/reactor/reactor-core/issues/3417
	@Test
	public void propagateCancellationToCompletionStageWithNoCancellationSupport() {
		ArrayList<Throwable> droppedErrors = new ArrayList<>();
		Hooks.onErrorDropped(droppedErrors::add);
		try {
			UnsupportedOperationException error = new UnsupportedOperationException("boom");
			CompletableFuture<Integer> future = new CompletableFuture<Integer>() {
				@Override
				public boolean cancel(boolean mayInterruptIfRunning) {
					throw error;
				}
			};

			Mono<Integer> mono = Mono.fromCompletionStage(future);

			StepVerifier.create(mono)
			            .expectSubscription()
			            .thenCancel()
			            .verify();

			assertThat(future).isNotCancelled();
			Assertions.assertThat(droppedErrors)
			          .containsExactly(error);
		} finally {
			Hooks.resetOnErrorDropped();
		}
	}


	//https://github.com/reactor/reactor-core/issues/3417
	@Test
	public void propagateCancellationToCompletableFutureWithNoCancellationSupport() {
		ArrayList<Throwable> droppedErrors = new ArrayList<>();
		Hooks.onErrorDropped(droppedErrors::add);
		try {
			UnsupportedOperationException error = new UnsupportedOperationException("boom");
			CompletableFuture<Integer> future = new CompletableFuture<Integer>() {
				@Override
				public boolean cancel(boolean mayInterruptIfRunning) {
					throw error;
				}
			};

			Mono<Integer> mono = Mono.fromFuture(future);

			StepVerifier.create(mono)
			            .expectSubscription()
			            .thenCancel()
			            .verify();

			assertThat(future).isNotCancelled();
			Assertions.assertThat(droppedErrors)
			          .containsExactly(error);
		} finally {
			Hooks.resetOnErrorDropped();
		}
	}

	//https://github.com/reactor/reactor-core/issues/3138
	@Test
	public void propagateCancellationToCompletionFuture() {
		CompletableFuture<Integer> future = new CompletableFuture<>();

		Mono<Integer> mono = Mono
				.fromFuture(future);

		StepVerifier.create(mono)
		            .expectSubscription()
		            .thenCancel()
		            .verify();

		assertThat(future).isCancelled();
	}

	@Test
	public void cancelThenFutureFailsWithDroppedError() {
		CompletableFuture<Integer> future = new CompletableFuture<>();
		AtomicReference<Subscription> subRef = new AtomicReference<>();

		Mono<Integer> mono = Mono
				.fromFuture(future, true)
				.doOnSubscribe(subRef::set);

		StepVerifier.create(mono)
		            .expectSubscription()
		            .then(() -> {
			            subRef.get().cancel();
			            future.completeExceptionally(new IllegalStateException("boom"));
			            future.complete(1);
		            })
		            .thenCancel()//already cancelled but need to get to verification
		            .verifyThenAssertThat()
		            .hasDroppedErrorWithMessage("boom");
	}

	@Test
	public void cancelThenFutureFails() {
		CompletableFuture<Integer> future = new CompletableFuture<>();
		AtomicReference<Subscription> subRef = new AtomicReference<>();

		Mono<Integer> mono = Mono
				.fromFuture(future)
				.doOnSubscribe(subRef::set);

		StepVerifier.create(mono)
		            .expectSubscription()
		            .then(() -> {
		            	subRef.get().cancel();
		            	future.completeExceptionally(new IllegalStateException("boom"));
		            	future.complete(1);
		            })
		            .thenCancel()//already cancelled but need to get to verification
		            .verifyThenAssertThat()
		            .hasNotDroppedErrors();

		assertThat(future).isCancelled();
	}

	@Test
	public void cancelThenFutureFails1() {
		CompletableFuture<Integer> future = new CompletableFuture<Integer>() {
			@Override
			public boolean cancel(boolean mayInterruptIfRunning) {
				// noops
				return false;
			}
		};
		AtomicReference<Subscription> subRef = new AtomicReference<>();

		Mono<Integer> mono = Mono
				.fromFuture(future)
				.doOnSubscribe(subRef::set);

		StepVerifier.create(mono)
		            .expectSubscription()
		            .then(() -> {
			            subRef.get().cancel();
			            future.completeExceptionally(new IllegalStateException("boom"));
			            future.complete(1);
		            })
		            .thenCancel()//already cancelled but need to get to verification
		            .verifyThenAssertThat()
		            .hasDroppedErrorWithMessage("boom");
	}

	@Test
	public void cancelFutureImmediatelyCancelledLoop() {
		for (int i = 0; i < 10000; i++) {
			CompletableFuture<Integer> future = new CompletableFuture<>();
			Mono<Integer> mono = Mono
					.fromFuture(future);

			StepVerifier.create(mono)
			            .expectSubscription()
			            .thenCancel()
			            .verifyThenAssertThat()
			            .hasNotDroppedErrors();

			assertThat(future).isCancelled();
		}
	}

	@Test
	@Tag("slow")
	public void cancelFutureDelayedCancelledLoop() {
		for (int i = 0; i < 500; i++) {
			CompletableFuture<Integer> future = new CompletableFuture<>();
			Mono<Integer> mono = Mono
					.fromFuture(future);

			StepVerifier.create(mono)
			            .expectSubscription()
			            .thenAwait(Duration.ofMillis(10))
			            .thenCancel()
			            .verifyThenAssertThat()
			            .hasNotDroppedErrors();

			assertThat(future).isCancelled();
		}
	}

	@Test
	@Tag("slow")
	public void cancelFutureTimeoutCancelledLoop() {
		for (int i = 0; i < 500; i++) {
			CompletableFuture<Integer> future = new CompletableFuture<>();
			Mono<Integer> mono = Mono
					.fromFuture(future);

			StepVerifier.create(mono.timeout(Duration.ofMillis(10)))
			            .expectSubscription()
			            .expectErrorSatisfies(e ->
					            assertThat(e).hasMessageStartingWith("Did not observe any item or terminal signal within 10ms"))
			            .verifyThenAssertThat()
			            .hasNotDroppedErrors();

			assertThat(future).isCancelled();
		}
	}

	@Test
	void roundTripThroughFutureWithValue() {
		CompletableFuture<@Nullable String> future = Mono.just("value").toFuture();
		Mono<String> result = Mono.fromFuture(future);

		StepVerifier.create(result).expectNext("value").verifyComplete();
	}

	@Test
	void roundTripThroughFutureWhenEmpty() {
		CompletableFuture<@Nullable String> future = Mono.<String>empty().toFuture();
		Mono<String> result = Mono.fromFuture(future);

		StepVerifier.create(result).verifyComplete();
	}

	@Test
	void nullableCompletionStageWithValue() {
		CompletionStage<@Nullable String> stage = CompletableFuture.completedFuture("value");
		Mono<String> direct = Mono.fromCompletionStage(stage);
		Mono<String> supplied = Mono.fromCompletionStage(() -> stage);

		StepVerifier.create(direct).expectNext("value").verifyComplete();
		StepVerifier.create(supplied).expectNext("value").verifyComplete();
	}

	@Test
	void nullCompletionIsEmptyAcrossFutureAndStageAdapters() {
		CompletableFuture<@Nullable String> future = CompletableFuture.completedFuture(null);
		CompletionStage<@Nullable String> stage = future;

		StepVerifier.create(Mono.fromFuture(future, true)).verifyComplete();
		StepVerifier.create(Mono.fromFuture(() -> future)).verifyComplete();
		StepVerifier.create(Mono.fromFuture(() -> future, true)).verifyComplete();
		StepVerifier.create(Mono.fromCompletionStage(stage)).verifyComplete();
		StepVerifier.create(Mono.fromCompletionStage(() -> stage)).verifyComplete();
	}

	@Test
	public void fromCompletableFuture(){
		CompletableFuture<String> f = CompletableFuture.supplyAsync(() -> "helloFuture");

		assertThat(Mono.fromFuture(f)
		               .block()).isEqualToIgnoringCase("helloFuture");
	}

	@Test
	public void fromCompletionStage() {
		CompletionStage<String> completionStage = CompletableFuture.supplyAsync(() -> "helloFuture");

		assertThat(Mono.fromCompletionStage(completionStage).block())
				.isEqualTo("helloFuture");
	}

	@Test
	public void stackOverflowGoesToOnErrorDropped() {
		CompletableFuture<Integer> future = new CompletableFuture<>();
		future.complete(1);
		Mono<Integer> simple = Mono.fromFuture(future);

		StepVerifier.create(
				simple.map(r -> {
					throw new StackOverflowError("boom, good bye Future");
				})
		)
		            .expectSubscription()
		            .expectNoEvent(Duration.ofMillis(1))
		            .thenCancel()
		            .verifyThenAssertThat()
		            .hasDroppedErrorWithMessage("boom, good bye Future");
	}

	@Test
	public void scanOperator(){
		CompletionStage<String> completionStage = CompletableFuture.supplyAsync(() -> "helloFuture");
		MonoCompletionStage<String> test = new MonoCompletionStage<>(completionStage, false);

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.ASYNC);
		assertThat(test.scan(Scannable.Attr.ACTUAL)).isNull();
	}

	@Test
	public void lateFailureIsPropagatedDirectly() {
		Throwable expected = new IllegalStateException("boom");
		CompletableFuture<Integer> future = new CompletableFuture<>();

		Mono.fromCompletionStage(future)
		    .as(StepVerifier::create)
		    .then(() -> future.completeExceptionally(expected))
		    .verifyErrorSatisfies(e -> assertThat(e).isSameAs(expected));
	}

	@Test
	public void actionFailureCompletionExceptionIsUnwrapped() {
		final CompletableFuture<String> future = new CompletableFuture<>();

		Mono.fromCompletionStage(future.whenComplete((s, throwable) -> {
			throw new IllegalStateException("boom");
		}))
		    .as(StepVerifier::create)
		    .then(() -> future.complete("Success"))
		    .verifyError(IllegalStateException.class);
	}
}
