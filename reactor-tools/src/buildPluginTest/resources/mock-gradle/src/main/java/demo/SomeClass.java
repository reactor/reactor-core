/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package demo;

import reactor.core.publisher.Flux;

public class SomeClass {

	public Flux<Integer> obtainFlux() {
		return Flux.just(1);
	}

}