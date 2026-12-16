/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;
import reactor.core.Scannable;

import static org.assertj.core.api.Assertions.assertThat;

public class StrictSubscriberTest {

	@Test
	public void requestDelayed() {
		AtomicBoolean state = new AtomicBoolean();
		AtomicReference<Throwable> e = new AtomicReference<>();

		Flux.just(1)
		    .subscribe(new Subscriber<Integer>() {
			    boolean open;

			    @Override
			    public void onSubscribe(Subscription s) {
				    s.request(1);
				    open = true;
			    }

			    @Override
			    public void onNext(Integer t) {
				    state.set(open);
			    }

			    @Override
			    public void onError(Throwable t) {
				    e.set(t);
			    }

			    @Override
			    public void onComplete() {

			    }
		    });

		assertThat(e).hasValue(null);

		assertThat(state.get()).as("Not open!").isTrue();
	}

	@Test
	public void cancelDelayed() {
		AtomicBoolean state1 = new AtomicBoolean();
		AtomicBoolean state2 = new AtomicBoolean();
		AtomicReference<Throwable> e = new AtomicReference<>();

		Sinks.Many<Integer> sp = Sinks.unsafe().many().multicast().directBestEffort();

		sp.asFlux().doOnCancel(() -> state2.set(state1.get()))
		  .subscribe(new Subscriber<Integer>() {
			  @Override
			  public void onSubscribe(Subscription s) {
				  s.cancel();
				  state1.set(true);
			  }

			  @Override
			  public void onNext(Integer t) {
			  }

			  @Override
			  public void onError(Throwable t) {
				  e.set(t);
			  }

			  @Override
			  public void onComplete() {

			  }
		  });

		assertThat(e).hasValue(null);

		assertThat(state2.get()).as("Cancel executed before onSubscribe finished").isTrue();
		assertThat(sp.currentSubscriberCount()).as("sp has subscriber").isZero();
	}

	@Test
	public void requestNotDelayed() {
		AtomicBoolean state = new AtomicBoolean();
		AtomicReference<Throwable> e = new AtomicReference<>();

		Flux.just(1)
		    .subscribe(new CoreSubscriber<Integer>() {
			    boolean open;

			    @Override
			    public void onSubscribe(Subscription s) {
				    s.request(1);
				    open = true;
			    }

			    @Override
			    public void onNext(Integer t) {
				    state.set(open);
			    }

			    @Override
			    public void onError(Throwable t) {
				    e.set(t);
			    }

			    @Override
			    public void onComplete() {

			    }
		    });

		assertThat(e).hasValue(null);

		assertThat(state.get()).as("Request delayed!").isFalse();
	}

	@Test
	public void cancelNotDelayed() {
		AtomicBoolean state1 = new AtomicBoolean();
		AtomicBoolean state2 = new AtomicBoolean();
		AtomicReference<Throwable> e = new AtomicReference<>();

		Flux.just(1)
		    .doOnCancel(() -> state2.set(state1.get()))
		    .subscribe(new CoreSubscriber<Integer>() {
			    @Override
			    public void onSubscribe(Subscription s) {
				    s.cancel();
				    state1.set(true);
			    }

			    @Override
			    public void onNext(Integer t) {
			    }

			    @Override
			    public void onError(Throwable t) {
				    e.set(t);
			    }

			    @Override
			    public void onComplete() {

			    }
		    });

		assertThat(e).hasValue(null);

		assertThat(state2.get()).as("Cancel executed before onSubscribe finished").isFalse();
	}

	@Test
	public void scanPostOnSubscribeSubscriber() {
		CoreSubscriber<String> s = new LambdaSubscriber<>(null, null, null, null);
		StrictSubscriber<String> test = new StrictSubscriber<>(s);

		assertThat(test.scan(Scannable.Attr.ACTUAL)).isSameAs(s);
		assertThat(test.scan(Scannable.Attr.PARENT)).isNull();
		assertThat(test.scan(Scannable.Attr.CANCELLED)).isFalse();
		assertThat(test.scan(Scannable.Attr.REQUESTED_FROM_DOWNSTREAM)).isEqualTo(0L);

		test.request(2);
		assertThat(test.scan(Scannable.Attr.REQUESTED_FROM_DOWNSTREAM)).isEqualTo(2L);

		Subscription parent = Operators.cancelledSubscription();
		test.onSubscribe(parent);
		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(parent);
		assertThat(test.scan(Scannable.Attr.CANCELLED)).isTrue();
	}

}
