/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class FluxCastTest {

	@Test
	public void sourceNull() {
		assertThatExceptionOfType(NullPointerException.class).isThrownBy(() -> {
			Flux.just(1)
					.cast(null);
		});
	}

	@Test
	public void sourceNull2() {
		assertThatExceptionOfType(NullPointerException.class).isThrownBy(() -> {
			Flux.just(1)
					.ofType(null);
		});
	}

	@Test
	public void normal() {
		StepVerifier.create(Flux.just(1)
		                        .cast(Number.class))
		            .expectNext(1)
		            .verifyComplete();
	}

	@Test
	public void error() {
		StepVerifier.create(Flux.just(1)
		                        .cast(String.class))
		            .verifyError(ClassCastException.class);
	}



	@Test
	public void normalOfType() {
		StepVerifier.create(Flux.just(1)
		                        .ofType(Number.class))
		            .expectNext(1)
		            .verifyComplete();
	}

	@Test
	public void errorOfType() {
		StepVerifier.create(Flux.just(1)
		                        .ofType(String.class))
		            .verifyComplete();
	}


}
