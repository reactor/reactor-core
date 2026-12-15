/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

public class MonoRepeatPredicateTest {

	//these tests essentially cover the API and its escape hatches
	@Test
	public void predicateNull() {
		assertThatExceptionOfType(NullPointerException.class).isThrownBy(() -> {
			Mono.never()
					.repeat(null);
		});
	}

	@Test
	public void nMinusOne() {
		Mono<Integer> source = Mono.just(3);

		assertThatIllegalArgumentException()
		          .isThrownBy(() -> source.repeat(-1, () -> true))
		          .withMessage("numRepeat >= 0 required");
	}

	@Test
	public void nZero() {
		StepVerifier.create(Mono.just(3)
		                        .repeat(0, () -> true))
		            .expectNext(3)
		            .verifyComplete();
	}

	@Test
	public void nOne() {
		StepVerifier.create(Mono.just(3)
		                        .repeat(1, () -> true))
		            .expectNext(3)
		            .expectNext(3)
		            .verifyComplete();
	}

	@Test
	public void nTwo() {
		StepVerifier.create(Mono.just(3)
		                        .repeat(2, () -> true))
		            .expectNext(3)
		            .expectNext(3)
		            .expectNext(3)
		            .verifyComplete();
	}

	@Test
	public void scanOperator(){
	    MonoRepeatPredicate<Integer> test = new MonoRepeatPredicate<>(Mono.just(1), () -> true);

	    assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

}
