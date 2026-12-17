/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import reactor.core.Scannable;
import reactor.test.subscriber.AssertSubscriber;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoDetachTest {

	Object o;

	@Test
	public void just() throws Exception {
		o = new Object();

		WeakReference<Object> wr = new WeakReference<>(o);

		AssertSubscriber<Integer> ts = new AssertSubscriber<>();

		Mono.just(o)
		    .map(x -> 1)
		    .onTerminateDetach()
		    .subscribe(ts);

		ts.assertValues(1);
		ts.assertComplete();
		ts.assertNoError();

		o = null;

		System.gc();
		Thread.sleep(200);

		assertThat(wr.get()).as("Object retained!").isNull();

	}

	@Test
	public void error() {
		AssertSubscriber<Object> ts = new AssertSubscriber<>();

		Mono.error(new RuntimeException("forced failure"))
		    .onTerminateDetach()
		    .subscribe(ts);

		ts.assertNoValues();
		ts.assertErrorMessage("forced failure");
		ts.assertNotComplete();
	}

	@Test
	public void empty() {
		AssertSubscriber<Object> ts = new AssertSubscriber<>();

		Mono.empty()
		    .onTerminateDetach()
		    .subscribe(ts);

		ts.assertNoValues();
		ts.assertNoError();
		ts.assertComplete();
	}

	@Test
	public void backpressured() throws Exception {
		o = new Object();

		WeakReference<Object> wr = new WeakReference<>(o);

		AssertSubscriber<Integer> ts = new AssertSubscriber<>(0L);

		Mono.just(o)
		    .map(x -> 1)
		    .onTerminateDetach()
		    .subscribe(ts);

		ts.assertNoValues();

		ts.request(1);

		ts.assertValues(1);
		ts.assertComplete();
		ts.assertNoError();

		o = null;

		System.gc();
		Thread.sleep(200);

		assertThat(wr.get()).as("Object retained!").isNull();
	}

	@Test
	public void justUnsubscribed() throws Exception {
		o = new Object();

		WeakReference<Object> wr = new WeakReference<>(o);

		AssertSubscriber<Object> ts = new AssertSubscriber<>(0);

		Mono.just(o)
		    .onTerminateDetach()
		    .subscribe(ts);

		ts.cancel();
		o = null;

		Awaitility.with().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1))
			.await()
			.atMost(Duration.ofSeconds(5))
			.untilAsserted(() -> {
				System.gc();
				Object garbage = new Object();
				assertThat(wr.get()).as("Object retained!").isNull();
				garbage.toString();
			});
	}

	@Test
	public void deferredUpstreamProducer() {
		final AtomicReference<Subscriber<? super Object>> subscriber =
				new AtomicReference<>();

		AssertSubscriber<Object> ts = new AssertSubscriber<>(0);

		Mono.<Object>from(subscriber::set).onTerminateDetach()
		                                  .subscribe(ts);

		Flux.just(1)
		    .subscribe(subscriber.get());

		ts.request(1);

		ts.assertValues(1);
		ts.assertComplete();
		ts.assertNoError();
	}

	@Test
	public void scanOperator(){
	    MonoDetach<Integer> test = new MonoDetach<>(Mono.just(1));

	    assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}
}
