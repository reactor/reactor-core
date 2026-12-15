/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.test.subscriber.AssertSubscriber;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class MonoSupplierTest {

	@Test
	public void normal() {
		AtomicInteger n = new AtomicInteger();
		Mono<Integer> m = Mono.fromSupplier(n::incrementAndGet);

		m.subscribeWith(AssertSubscriber.create())
				.assertValues(1)
				.assertComplete();

		m.subscribeWith(AssertSubscriber.create())
				.assertValues(2)
				.assertComplete();
	}

	@Test
	public void normalSupplyingNull() {
		StepVerifier.create(Mono.fromSupplier(() -> null))
		            .verifyComplete();
	}

	@Test
	public void asyncSupplyingNull() {
		StepVerifier.create(Mono.fromSupplier(() -> null)
		                        .subscribeOn(Schedulers.single()), 1)
		            .verifyComplete();
	}

	@Test
	public void asyncSupplyingNullBackpressuredShortcuts() {
		StepVerifier.create(Mono.fromSupplier(() -> null)
		                        .subscribeOn(Schedulers.single()), 0)
		            .expectSubscription()
		            .verifyComplete();
	}

	@Test
	public void supplierCancel(){
		StepVerifier.create(Mono.fromSupplier(() -> "test"))
	                .thenCancel()
	                .verify();
	}

	@Test
	public void supplierThrows() {
		StepVerifier.create(Mono.fromSupplier(() -> {
			throw new RuntimeException("forced failure");
		}))
		            .verifyErrorMessage("forced failure");
	}

	@Test
	public void onMonoSuccessSupplierOnBlock() {
		assertThat(Mono.fromSupplier(() -> "test")
		               .block()).isEqualToIgnoringCase("test");
	}

	@Test
	public void onMonoErrorSupplierOnBlock() {
		assertThatExceptionOfType(RuntimeException.class).isThrownBy(() -> {
			Mono.fromSupplier(() -> {
				throw new RuntimeException("test");
			}).block();
		});
	}

	@Test
	public void scanOperator(){
		MonoSupplier<String> test = new MonoSupplier<>(() -> "test");

		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
