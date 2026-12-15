/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.RepeatedTest;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.test.util.RaceTestUtils;
import reactor.util.context.Context;

import static org.assertj.core.api.Assertions.assertThat;

public class OperatorDisposablesTest {

	static final AtomicReferenceFieldUpdater<TestDisposable, Disposable> DISPOSABLE_UPDATER =
			AtomicReferenceFieldUpdater.newUpdater(TestDisposable.class, Disposable.class, "disp");
	
	private static class TestDisposable implements Runnable {
		volatile Disposable disp;

		public TestDisposable() {
		}

		public TestDisposable(Disposable disp) {
			this.disp = disp;
		}

		@Override
		public void run() {
			//NO-OP by default
		}
	}
	
	
	@Test
	public void singletonIsDisposed() {
		assertThat(OperatorDisposables.DISPOSED.isDisposed()).isTrue();
		OperatorDisposables.DISPOSED.dispose();
		assertThat(OperatorDisposables.DISPOSED.isDisposed()).isTrue();
		assertThat(OperatorDisposables.DISPOSED).isNotSameAs(Disposables.disposed());
	}

	@Test
	public void validationNull() {
		Hooks.onErrorDropped(e -> assertThat(e).isInstanceOf(NullPointerException.class)
				.hasMessage("next is null"));
		assertThat(OperatorDisposables.validate(null, null,
				e -> Operators.onErrorDropped(e, Context.empty()))).isFalse();
	}

	@RepeatedTest(500)
	void disposeRace() {
		TestDisposable r = new TestDisposable() {
			@Override
			public void run() {
				OperatorDisposables.dispose(DISPOSABLE_UPDATER, this);
			}
		};

		RaceTestUtils.race(r, r);
	}

	@RepeatedTest(500)
	void setReplace() {
		TestDisposable r = new TestDisposable() {
			@Override
			public void run() {
				OperatorDisposables.replace(DISPOSABLE_UPDATER, this, Disposables.single());
			}
		};

		RaceTestUtils.race(r, r);
	}

	@RepeatedTest(500)
	void setRace() {
		TestDisposable r = new TestDisposable() {
			@Override
			public void run() {
				OperatorDisposables.set(DISPOSABLE_UPDATER, this, Disposables.single());
			}
		};

		RaceTestUtils.race(r, r);
	}

	@Test
	public void setReplaceNull() {
		TestDisposable r = new TestDisposable();

		OperatorDisposables.dispose(DISPOSABLE_UPDATER, r);

		assertThat(OperatorDisposables.set(DISPOSABLE_UPDATER, r, null)).isFalse();
		assertThat(OperatorDisposables.replace(DISPOSABLE_UPDATER, r, null)).isFalse();
	}

	@Test
	public void dispose() {
		Disposable u = Disposables.single();
		TestDisposable r = new TestDisposable(u);

		OperatorDisposables.dispose(DISPOSABLE_UPDATER, r);

		assertThat(u.isDisposed()).isTrue();
	}

	@Test
	public void trySet() {
		TestDisposable r = new TestDisposable();

		Disposable d1 = Disposables.single();

		assertThat(OperatorDisposables.trySet(DISPOSABLE_UPDATER, r, d1)).isTrue();

		Disposable d2 = Disposables.single();

		assertThat(OperatorDisposables.trySet(DISPOSABLE_UPDATER, r, d2)).isFalse();

		assertThat(d1.isDisposed()).isFalse();

		assertThat(d2.isDisposed()).isFalse();

		OperatorDisposables.dispose(DISPOSABLE_UPDATER, r);

		Disposable d3 = Disposables.single();

		assertThat(OperatorDisposables.trySet(DISPOSABLE_UPDATER, r, d3)).isFalse();

		assertThat(d3.isDisposed()).isTrue();
	}
}
