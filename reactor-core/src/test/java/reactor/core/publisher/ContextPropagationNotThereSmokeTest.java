/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * For tests that actually assert things when context-propagation is available, see
 * {@code withMicrometer} test set.
 * @author Simon Baslé
 */
class ContextPropagationNotThereSmokeTest {

	@Test
	void contextPropagationIsNotAvailable() {
		assertThat(ContextPropagationSupport.isContextPropagationAvailable()).isFalse();
	}

	@Test
	void contextCaptureFluxApiIsNoOp() {
		Flux<Integer> source = Flux.empty();
		assertThat(source.contextCapture()).isSameAs(source);
	}

	@Test
	void contextCaptureMonoApiIsNoOp() {
		Mono<Integer> source = Mono.empty();
		assertThat(source.contextCapture()).isSameAs(source);
	}

}
