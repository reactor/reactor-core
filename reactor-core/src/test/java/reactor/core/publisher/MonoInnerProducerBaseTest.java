/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Operators.MonoInnerProducerBase;
import reactor.test.subscriber.AssertSubscriber;
import reactor.test.util.RaceTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoInnerProducerBaseTest {

	public static final int ITERATION_COUNT = 10_000;

	@Test
	public void completeWithValueCancelRace() {
		for (int i = 0; i < ITERATION_COUNT; i++) {
			AtomicInteger discarded = new AtomicInteger();
			AssertSubscriber<Integer> ts = new AssertSubscriber<>(Operators
					.enableOnDiscard(null, v -> discarded.incrementAndGet()), Long.MAX_VALUE);
			final MonoInnerProducerBase<Integer> ds = new MonoInnerProducerBase<>(ts);
			ts.onSubscribe(ds);

			Runnable r1 = () -> ds.complete(1);
			Runnable r2 = ds::cancel;

			RaceTestUtils.race(r1, r2);

			if (ts.values().size() == 1) {
				ts.assertValues(1);
			}
			else if (ts.values().size() > 1) {
				throw new AssertionError("Too many values received");
			}
			else {
				assertThat(discarded.get()).isEqualTo(1);
			}
		}
	}

	@Test
	public void requestCancelRaceAfterCompleteWithValue() {
		for (int i = 0; i < ITERATION_COUNT; i++) {
			AtomicInteger discarded = new AtomicInteger();
			AssertSubscriber<Integer> ts = new AssertSubscriber<>(Operators
					.enableOnDiscard(null, v -> discarded.incrementAndGet()), 0L);

			final MonoInnerProducerBase<Integer> ds = new MonoInnerProducerBase<>(ts);
			ts.onSubscribe(ds);
			ds.complete(1);

			Runnable r1 = () -> ds.request(1);
			Runnable r2 = ds::cancel;

			RaceTestUtils.race(r1, r2);

			if (ts.values().size() >= 1) {
				ts.assertValues(1);
			}
			else {
				assertThat(discarded.get()).isEqualTo(1);
			}
		}
	}

	@Test
	public void requestCancelCompleteWithValueRace() {
		for (int i = 0; i < ITERATION_COUNT; i++) {
			AtomicInteger discarded = new AtomicInteger();
			AssertSubscriber<Integer> ts = new AssertSubscriber<>(Operators
					.enableOnDiscard(null, v -> discarded.incrementAndGet()), 0L);

			final MonoInnerProducerBase<Integer> ds = new MonoInnerProducerBase<>(ts);
			ts.onSubscribe(ds);

			Runnable r1 = () -> ds.request(1);
			Runnable r2 = ds::cancel;
			Runnable r3 = () -> ds.complete(1);

			RaceTestUtils.race(r1, r2, r3);

			if (ts.values().size() >= 1) {
				ts.assertValues(1);
			}
			else {
				assertThat(discarded.get()).isEqualTo(1);
			}
		}
	}



	@Test
	public void completeWithoutValueCancelRace() {
		for (int i = 0; i < ITERATION_COUNT; i++) {
			AtomicInteger discarded = new AtomicInteger();
			AssertSubscriber<Integer> ts = new AssertSubscriber<>(Operators
					.enableOnDiscard(null, v -> discarded.incrementAndGet()), Long.MAX_VALUE);
			final MonoInnerProducerBase<Integer> ds = new MonoInnerProducerBase<>(ts);
			ts.onSubscribe(ds);
			ds.setValue(1);

			Runnable r1 = ds::complete;
			Runnable r2 = ds::cancel;

			RaceTestUtils.race(r1, r2);

			if (ts.values().size() == 1) {
				ts.assertValues(1);
			}
			else if (ts.values().size() > 1) {
				throw new AssertionError("Too many values received");
			}
			else {
				assertThat(discarded.get()).isEqualTo(1);
			}
		}
	}

	@Test
	public void requestCancelRaceAfterSetValueAndComplete() {
		for (int i = 0; i < ITERATION_COUNT; i++) {
			AtomicInteger discarded = new AtomicInteger();
			AssertSubscriber<Integer> ts = new AssertSubscriber<>(Operators
					.enableOnDiscard(null, v -> discarded.incrementAndGet()), 0L);

			final MonoInnerProducerBase<Integer> ds = new MonoInnerProducerBase<>(ts);
			ts.onSubscribe(ds);
			ds.setValue(1);
			ds.complete();

			Runnable r1 = () -> ds.request(1);
			Runnable r2 = ds::cancel;

			RaceTestUtils.race(r1, r2);

			if (ts.values().size() >= 1) {
				ts.assertValues(1);
			}
			else {
				assertThat(discarded.get()).isEqualTo(1);
			}
		}
	}

	@Test
	public void requestCancelCompleteWithoutValueRace() {
		for (int i = 0; i < ITERATION_COUNT; i++) {
			AtomicInteger discarded = new AtomicInteger();
			AssertSubscriber<Integer> ts = new AssertSubscriber<>(Operators
					.enableOnDiscard(null, v -> discarded.incrementAndGet()), 0L);

			final MonoInnerProducerBase<Integer> ds = new MonoInnerProducerBase<>(ts);
			ts.onSubscribe(ds);
			ds.setValue(1);

			Runnable r1 = () -> ds.request(1);
			Runnable r2 = ds::cancel;
			Runnable r3 = ds::complete;

			RaceTestUtils.race(r1, r2, r3);

			if (ts.values().size() >= 1) {
				ts.assertValues(1);
			}
			else {
				assertThat(discarded.get()).isEqualTo(1);
			}
		}
	}
}
