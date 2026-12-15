/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.NoSuchElementException;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import reactor.core.Fuseable;
import reactor.core.Scannable;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

public class MonoSingleMonoTest {

	@Test
	public void callableEmpty() {
		StepVerifier.create(Mono.empty().single())
		            .verifyErrorSatisfies(e -> assertThat(e)
				            .isInstanceOf(NoSuchElementException.class)
				            .hasMessage("Source was a (constant) empty"));
	}

	@Test
	public void callableValued() {
		StepVerifier.create(Mono.just("foo").single())
		            .expectNext("foo")
		            .verifyComplete();
	}
	
	@Test
	public void callableError() {
		StepVerifier.create(Mono.error(new IllegalStateException("failed")).single())
		            .expectErrorMessage("failed");
	}

	@Test
	public void normalEmpty() {
		StepVerifier.create(Mono.empty().hide().single())
		            .verifyErrorSatisfies(e -> assertThat(e)
				            .isInstanceOf(NoSuchElementException.class)
				            .hasMessage("Source was empty"));
	}

	@Test
	public void normalValued() {
		StepVerifier.create(Mono.just("foo").hide().single())
		            .expectNext("foo")
		            .verifyComplete();
	}
	
	@Test
	public void normalError() {
		StepVerifier.create(Mono.error(new IllegalStateException("failed")).hide().single())
					.expectErrorMessage("failed");
	}
	// see https://github.com/reactor/reactor-core/issues/2663
	@Test
	void fusionMonoSingleMonoDoesntTriggerFusion() {
		Mono<Integer> fusedCase = Mono
				.just(1)
				.map(Function.identity())
				.single();

		assertThat(fusedCase)
				.as("fusedCase assembly check")
				.isInstanceOf(MonoSingleMono.class)
				.isNotInstanceOf(Fuseable.class);

		assertThatCode(() -> fusedCase.filter(v -> true).block())
				.as("fusedCase fused")
				.doesNotThrowAnyException();
	}

	@Test
	public void scanOperator(){
	    MonoSingleMono<String> test = new MonoSingleMono<>(Mono.just("foo"));

	    assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
