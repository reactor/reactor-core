/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import java.util.function.Supplier;
import reactor.core.Scannable;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class MonoErrorSuppliedTest {

	@Test
	public void normal() {
		StepVerifier.create(Mono.error(() -> new Exception("test")))
		            .verifyErrorMessage("test");
	}

	@Test
	public void throwOnBlock() {
		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(() -> new MonoErrorSupplied<>(() -> new IllegalStateException("boom"))
						.block()
				)
				.withMessage("boom");
	}

	@Test
	public void throwOnTimeoutBlock() {
		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(() -> new MonoErrorSupplied<>(() -> new IllegalStateException("boom"))
						.block(Duration.ofMillis(100))
				)
				.withMessage("boom");
	}

	@Test
	public void throwOnCall() {
		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(() -> new MonoErrorSupplied<>(() -> new IllegalStateException("boom"))
						.call()
				)
				.withMessage("boom");
	}

	@Test
	public void lazilyEvaluatedSubscribe() {
		AtomicInteger count = new AtomicInteger();
		Mono<Object> error = Mono.error(() -> new IllegalStateException("boom" + count.incrementAndGet()));

		assertThat(count).as("no op before subscribe").hasValue(0);

		StepVerifier.create(error.retry(3))
		            .verifyErrorMessage("boom4");
	}

	@Test
	public void lazilyEvaluatedBlock() {
		AtomicInteger count = new AtomicInteger();
		Mono<Object> error = Mono.error(() -> new IllegalStateException("boom" + count.incrementAndGet()));

		assertThat(count).as("no op before block").hasValue(0);

		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(error::block)
				.withMessage("boom1");

		assertThat(count).as("after block").hasValue(1);
	}

	@Test
	public void lazilyEvaluatedBlockTimeout() {
		AtomicInteger count = new AtomicInteger();
		Mono<Object> error = Mono.error(() -> new IllegalStateException("boom" + count.incrementAndGet()));

		assertThat(count).as("no op before block").hasValue(0);

		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(() -> error.block(Duration.ofMillis(100)))
				.withMessage("boom1");

		assertThat(count).as("after block").hasValue(1);
	}

	@Test
	public void lazilyEvaluatedCall() {
		AtomicInteger count = new AtomicInteger();
		MonoErrorSupplied<Object> error = new MonoErrorSupplied<>(() -> new IllegalStateException("boom" + count.incrementAndGet()));

		assertThat(count).as("no op before call").hasValue(0);

		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(error::call)
				.withMessage("boom1");

		assertThat(count).as("after call").hasValue(1);
	}

	@Test
	public void supplierMethod() {
		StepVerifier.create(Mono.error(illegalStateExceptionSupplier()))
				.verifyErrorSatisfies(e -> assertThat(e).isInstanceOf(IllegalStateException.class)
						.hasMessage("boom"));
	}

	private Supplier<IllegalStateException> illegalStateExceptionSupplier() {
		return () -> new IllegalStateException("boom");
	}

	@Test
	public void scanOperator(){
		MonoErrorSupplied<?> test = new MonoErrorSupplied<>(() -> new NullPointerException());

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
