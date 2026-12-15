/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.Scannable;
import reactor.util.context.Context;

import static org.assertj.core.api.Assertions.assertThat;

public class BlockingSingleSubscriberTest {

	BlockingSingleSubscriber<Object> test =
			new BlockingSingleSubscriber<Object>(Context.empty()) {
		@Override
		public void onNext(Object o) { }

		@Override
		public void onError(Throwable t) {
			value = null;
			error = t;
			countDown();
		}
	};

	@Test
	public void scanMain() {
		Subscription s = Operators.emptySubscription();
		test.onSubscribe(s);

		assertThat(test.scan(Scannable.Attr.PARENT)).describedAs("PARENT").isSameAs(s);
		assertThat(test.scan(Scannable.Attr.TERMINATED)).describedAs("TERMINATED").isFalse();
		assertThat(test.scan(Scannable.Attr.CANCELLED)).describedAs("CANCELLED").isFalse();
		assertThat(test.scan(Scannable.Attr.ERROR)).describedAs("ERROR").isNull();
		assertThat(test.scan(Scannable.Attr.PREFETCH)).describedAs("PREFETCH").isEqualTo(Integer.MAX_VALUE);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).describedAs("RUN_STYLE").isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

	@Test
	public void scanMainTerminated() {
		test.onComplete();

		assertThat(test.scan(Scannable.Attr.TERMINATED)).isTrue();
	}

	@Test
	public void scanMainError() {
		test.onError(new IllegalStateException("boom"));

		assertThat(test.scan(Scannable.Attr.ERROR)).hasMessage("boom");
		assertThat(test.scan(Scannable.Attr.TERMINATED)).isTrue();
	}

	@Test
	public void scanMainCancelled() {
		test.dispose();

		assertThat(test.scan(Scannable.Attr.CANCELLED)).isTrue();
		assertThat(test.scan(Scannable.Attr.TERMINATED)).isFalse();
	}
}
