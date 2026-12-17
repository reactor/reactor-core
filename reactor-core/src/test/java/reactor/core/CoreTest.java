/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core;

import java.util.Collections;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Stephane Maldini
 */
public class CoreTest {

	@Test
	public void defaultDisposable(){
		Disposable d = () -> {};
		assertThat(d.isDisposed()).isFalse();
	}

	@Test
	public void defaultFuseableQueueSubscription(){
		TestQueueSubscription tqs = new TestQueueSubscription();
		testUnsupported(() -> tqs.peek());
		testUnsupported(() -> tqs.add(0));
		testUnsupported(() -> tqs.addAll(Collections.emptyList()));
		testUnsupported(() -> tqs.offer(0));
		testUnsupported(() -> tqs.retainAll(Collections.emptyList()));
		testUnsupported(() -> tqs.remove());
		testUnsupported(() -> tqs.remove(0));
		testUnsupported(() -> tqs.removeAll(Collections.emptyList()));
		testUnsupported(() -> tqs.element());
		testUnsupported(() -> tqs.contains(0));
		testUnsupported(() -> tqs.containsAll(Collections.emptyList()));
		testUnsupported(() -> tqs.iterator());
		testUnsupported(() -> tqs.toArray((Integer[])null));
		testUnsupported(() -> tqs.toArray());
		testUnsupported(() -> tqs.peek());
	}

	final void testUnsupported(Runnable r){
		assertThatExceptionOfType(UnsupportedOperationException.class).isThrownBy(() -> {
			r.run();
		});
	}

	static final class TestQueueSubscription implements Fuseable.QueueSubscription<Integer> {

		@Override
		public int requestFusion(int requestedMode) {
			return 0;
		}

		@Override
		public @Nullable Integer poll() {
			return null;
		}

		@Override
		public int size() {
			return 0;
		}

		@Override
		public boolean isEmpty() {
			return false;
		}

		@Override
		public void clear() {

		}

		@Override
		public void request(long n) {

		}

		@Override
		public void cancel() {

		}
	}
}
