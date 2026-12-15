/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;

import reactor.core.Fuseable;
import reactor.core.Scannable;
import reactor.test.StepVerifier;
import reactor.test.subscriber.AssertSubscriber;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class MonoCallableTest {

	@Test
	public void nullCallable() {
		assertThatExceptionOfType(NullPointerException.class).isThrownBy(() -> {
			Mono.<Integer>fromCallable(null);
		});
	}

	@Test
	public void callableReturnsNull() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Mono.<Integer>fromCallable(() -> null).subscribe(ts);

		ts.assertNoValues()
				.assertNoError()
				.assertComplete();
	}

	@Test
	public void callableReturnsNullBackpressure() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create(1);

		Mono.<Integer>fromCallable(() -> null).subscribe(ts);

		ts.assertNoValues()
				.assertNoError()
				.assertComplete();
	}

	@Test
	public void callableReturnsNullShortcircuitsBackpressureSyncFusion() {
		AssertSubscriber<Integer> ts = AssertSubscriber.<Integer>create(0)
		                                               .requestedFusionMode(Fuseable.SYNC);

		Mono.<Integer>fromCallable(() -> null).subscribe(ts);

		ts.assertNoValues()
		  .assertNoError()
		  .assertComplete();
	}

	@Test
	public void normal() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create();

		Mono.fromCallable(() -> 1).subscribe(ts);

		ts.assertValues(1)
				.assertComplete()
				.assertNoError();
	}

	@Test
	public void normalBackpressured() {
		AssertSubscriber<Integer> ts = AssertSubscriber.create(0);

		Mono.fromCallable(() -> 1).subscribe(ts);

		ts.assertNoValues()
				.assertNotComplete()
				.assertNoError();

		ts.request(1);

		ts.assertValues(1)
				.assertComplete()
				.assertNoError();
	}

	@Test
	public void callableThrows() {
		AssertSubscriber<Object> ts = AssertSubscriber.create();

		Mono.fromCallable(() -> {
			throw new IOException("forced failure");
		}).subscribe(ts);

		ts.assertNoValues()
				.assertNotComplete()
				.assertError(IOException.class)
				.assertErrorMessage("forced failure");
	}

	@Test
	public void onMonoSuccessCallableOnBlock() {
		assertThat(Mono.fromCallable(() -> "test")
				.block()).isEqualToIgnoringCase("test");
	}

	@Test
	public void onMonoEmptyCallableOnBlock() {
		assertThat(Mono.fromCallable(() -> null)
				.block()).isNull();
	}

	@Test
	public void onMonoErrorCallableOnBlock() {
		assertThatExceptionOfType(RuntimeException.class).isThrownBy(() -> {
			Mono.fromCallable(() -> {
				throw new Exception("test");
			}).block();
		});
	}

	@Test
	public void delegateCall() throws Exception {
		MonoCallable<Integer> monoCallable = new MonoCallable<>(() -> 1);

		assertThat(monoCallable.call()).isEqualTo(1);
	}

	@Test
	public void delegateCallError() {
		MonoCallable<Integer> monoCallable = new MonoCallable<>(() -> {
			throw new IllegalStateException("boom");
		});

		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(monoCallable::call)
				.withMessage("boom");
	}

	@Test
	public void delegateCallNull() throws Exception {
		MonoCallable<Integer> monoCallable = new MonoCallable<>(() -> null);

		assertThat(monoCallable.call()).isNull();
	}

	//see https://github.com/reactor/reactor-core/issues/1503
	@Test
	public void callableCancelledBeforeRun() {
		AtomicBoolean actual = new AtomicBoolean(true);
		Mono<?> mono = Mono.fromCallable(() -> actual.getAndSet(false))
				.doOnSubscribe(Subscription::cancel);

		StepVerifier.create(mono)
				.expectSubscription()
				.expectNoEvent(Duration.ofSeconds(1))
				.thenCancel()
				.verify();

		assertThat(actual).as("cancelled before run").isTrue();
	}

	//see https://github.com/reactor/reactor-core/issues/1503
	//see https://github.com/reactor/reactor-core/issues/1504
	@Test
	public void callableSubscribeToCompleteMeasurement() {
		AtomicLong subscribeTs = new AtomicLong();
		Mono<String> mono = Mono.fromCallable(() -> {
			try {
				Thread.sleep(500);
			}
			catch (InterruptedException e) {
				e.printStackTrace();
			}
			return "foo";
		})
				.doOnSubscribe(sub -> subscribeTs.set(-1 * System.nanoTime()))
				.doFinally(fin -> subscribeTs.addAndGet(System.nanoTime()));

		StepVerifier.create(mono)
				.expectNext("foo")
				.verifyComplete();

        assertThat(TimeUnit.NANOSECONDS.toMillis(subscribeTs.get())).isCloseTo(500L, Offset.offset(50L));
    }

    @Test
    public void scanOperator(){
        MonoCallable<Integer> test = new MonoCallable<>(() -> 1);

        assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
    }
}
