/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package demo;

import org.junit.jupiter.api.Test;

import reactor.core.Scannable;
import reactor.core.publisher.Flux;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.STRING;

/**
 * This test assumes that the transformation is applied at build time
 * and does not manually install it.
 */
public class SomeClassTest {

	@Test
	public void shouldAddAssemblyInfo() {
		//the first level is instantiated from the production code, which is instrumented
		Flux<Integer> flux = new SomeClass().obtainFlux();
		//the second level is instantiated here in test code, which isn't instrumented
		flux = flux.map(i -> i);

		Scannable scannable = Scannable.from(flux);

		assertThat(scannable.steps())
			.hasSize(2)
			.endsWith("map")
			.first(STRING).startsWith("Flux.just ⇢ at demo.SomeClass.obtainFlux(SomeClass.java:");
	}
}
