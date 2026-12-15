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

public class MonoErrorTest {

	@Test
	public void normal() {
		StepVerifier.create(Mono.error(new Exception("test")))
		            .verifyErrorMessage("test");
	}

	@Test
	public void onMonoRejectedThrowOnBlock() {
		assertThatExceptionOfType(Exception.class).isThrownBy(() -> {
			Mono.error(new Exception("test"))
					.block();
		});
	}

	@Test
	public void scanOperator(){
		MonoError test = new MonoError(new NullPointerException());

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
