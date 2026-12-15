/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

public class FluxSwitchOnNextTest {



	@Test
	public void switchOnNext() {
		StepVerifier.create(Flux.switchOnNext(Flux.just(Flux.just("Three", "Two", "One"),
				Flux.just("Zero"))))
		            .expectNext("Three")
		            .expectNext("Two")
		            .expectNext("One")
		            .expectNext("Zero")
		            .verifyComplete();
	}

}
