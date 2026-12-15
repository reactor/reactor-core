/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class MonoToCompletableFutureTest {

	@Test
	public void normal() throws Exception {
		CompletableFuture<Integer> f = Mono.just(1)
		                                   .toFuture();

		assertThat(f.get()).isEqualTo(1);
	}

	@Test
	public void error() {
		CompletableFuture<Integer> f =
				Mono.<Integer>error(new IllegalStateException("test")).toFuture();

		assertThat(f.isDone()).isTrue();
		assertThat(f.isCompletedExceptionally()).isTrue();

		assertThatExceptionOfType(ExecutionException.class)
				.isThrownBy(f::get)
				.withCauseExactlyInstanceOf(IllegalStateException.class)
				.withMessage("java.lang.IllegalStateException: test");
	}

	@Test
	public void empty() throws Exception {
		CompletableFuture<Integer> f = Mono.<Integer>empty().toFuture();

		assertThat(f.get()).isNull();
	}

	@Test
	public void monoSourceIsntCancelled() {
		AtomicBoolean flag = new AtomicBoolean();

		assertThat(Mono.just("value")
		    .doOnCancel(() -> flag.set(true))
		    .toFuture()
		).isCompletedWithValue("value");
		
		assertThat(flag).as("cancelled").isFalse();
	}

	@Test
	public void sourceCanBeCancelledExplicitlyByOnNext() {
		AtomicBoolean flag = new AtomicBoolean();

		assertThat(Flux.just("value")
		               .doOnCancel(() -> flag.set(true))
		               .subscribeWith(new MonoToCompletableFuture<>(true))
		).isCompletedWithValue("value");

		assertThat(flag).as("cancelled").isTrue();
	}
}
