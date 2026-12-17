/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;
import reactor.core.Disposable;
import reactor.core.Scannable;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.test.publisher.TestPublisher;
import reactor.test.scheduler.VirtualTimeScheduler;
import reactor.test.subscriber.AssertSubscriber;
import reactor.test.util.RaceTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static reactor.core.publisher.Sinks.EmitFailureHandler.FAIL_FAST;

public class FluxRefCountTest {

	//see https://github.com/reactor/reactor-core/issues/1738
	@Test
	public void avoidUnexpectedDoubleCancel() {
		AtomicBoolean unexpectedCancellation = new AtomicBoolean();

		Flux<Integer> test = Flux.range(0, 100)
								 .delayElements(Duration.ofMillis(2))
								 .publish()
								 .refCount()
								 .onBackpressureBuffer(); //known to potentially cancel twice, but that's another issue

		test.subscribe(v -> {
		}, e -> unexpectedCancellation.set(true));

		StepVerifier.create(test.take(3, false))
					.expectNextCount(3)
					.verifyComplete();

		assertThat(unexpectedCancellation).as("unexpected cancellation")
										  .isFalse();
	}

	//see https://github.com/reactor/reactor-core/issues/1385
	@Test
	public void sizeOneCanRetry() {
		AtomicInteger subCount = new AtomicInteger();

		final Flux<Object> flux = Flux.generate(() -> 0, (i, sink) -> {
			if (i == 2)
				sink.error(new RuntimeException("boom on subscribe #" + subCount.get()));
			else {
				sink.next(i);
			}
			return i + 1;
		})
									  //we need to test with an async boundary
									  .subscribeOn(Schedulers.parallel())
									  .doOnSubscribe(s -> subCount.incrementAndGet());

		StepVerifier.create(flux.publish()
								.refCount(1)
								.retry(1))
					.expectNext(0, 1, 0, 1)
					.expectErrorMessage("boom on subscribe #2")
					.verify(Duration.ofSeconds(1));
	}

	//see https://github.com/reactor/reactor-core/issues/1385
	@Test
	public void sizeOneCanRepeat() {
		AtomicInteger subCount = new AtomicInteger();

		final Flux<Object> flux = Flux.generate(() -> 0, (i, sink) -> {
			if (i == 2)
				sink.complete();
			else {
				sink.next(i);
			}
			return i + 1;
		})
									  //we need to test with an async boundary
									  .subscribeOn(Schedulers.parallel())
									  .doOnSubscribe(s -> subCount.incrementAndGet());

		StepVerifier.create(flux.publish()
								.refCount(1)
								.repeat(1))
					.expectNext(0, 1, 0, 1)
					.expectComplete()
					.verify(Duration.ofSeconds(1));

		assertThat(subCount).hasValue(2);
	}

	//see https://github.com/reactor/reactor-core/issues/1260
	@Test
	public void raceSubscribeAndCancel() {
		final Flux<String> testFlux = Flux.<String>create(fluxSink -> fluxSink.next("Test")
																			  .complete()).replay(1)
																						  .refCount(1);

		final AtomicInteger signalCount1 = new AtomicInteger();
		final AtomicInteger signalCount2 = new AtomicInteger();

		// RaceTestUtils.race gives up after its timeout without stopping the runnables.
		// The flag stops them, so they don't keep assembling operators while the next
		// test in this JVM runs.
		final AtomicBoolean stop = new AtomicBoolean();

		final Runnable subscriber1 = () -> {
			for (int i = 0; i < 100_000 && !stop.get(); i++) {
				testFlux.next()
						.doOnNext(signal -> signalCount1.incrementAndGet())
						.subscribe();
			}
		};
		final Runnable subscriber2 = () -> {
			for (int i = 0; i < 100_000 && !stop.get(); i++) {
				testFlux.next()
						.doOnNext(signal -> signalCount2.incrementAndGet())
						.subscribe();
			}
		};

		try {
			RaceTestUtils.race(10, Schedulers.boundedElastic(), subscriber1, subscriber2);
		}
		finally {
			stop.set(true);
		}
		assertThat(signalCount1).as("signalCount1")
								.hasValue(100_000);
		assertThat(signalCount2).as("signalCount2")
								.hasValue(100_000);
	}

	@Test
	public void cancelDoesntTriggerDisconnectErrorOnFirstSubscribeNoComplete() {
		AtomicInteger nextCount = new AtomicInteger();
		AtomicReference<Throwable> errorRef = new AtomicReference<>();
		Flux<String> flux = Flux.<String>create(sink -> {
			sink.next("test");
		}).replay(1)
		  .refCount(1);

		flux.subscribe(v -> nextCount.incrementAndGet(), errorRef::set);
		flux.next()
			.subscribe(v -> nextCount.incrementAndGet(), errorRef::set);

		assertThat(nextCount).hasValue(2);
		assertThat(errorRef).hasValue(null);
	}

	@Test
	public void cancelDoesntTriggerDisconnectErrorOnFirstSubscribeDoComplete() {
		AtomicInteger nextCount = new AtomicInteger();
		AtomicReference<Throwable> errorRef = new AtomicReference<>();
		Flux<String> flux = Flux.<String>create(sink -> {
			sink.next("test");
			sink.complete();
		}).replay(1)
		  .refCount(1);

		flux.subscribe(v -> nextCount.incrementAndGet(), errorRef::set);
		flux.next()
			.subscribe(v -> nextCount.incrementAndGet(), errorRef::set);

		assertThat(nextCount).hasValue(2);
		assertThat(errorRef).hasValue(null);
	}

	@Test
	public void normal() {
		Sinks.Many<Integer> e = Sinks.many().multicast().onBackpressureBuffer();

		Flux<Integer> p = e.asFlux()
						   .publish()
						   .refCount();

		assertThat(e.currentSubscriberCount()).as("source connected").isZero();

		AssertSubscriber<Integer> ts1 = AssertSubscriber.create();
		p.subscribe(ts1);

		assertThat(e.currentSubscriberCount()).as("source connected").isPositive();

		AssertSubscriber<Integer> ts2 = AssertSubscriber.create();
		p.subscribe(ts2);

		assertThat(e.currentSubscriberCount()).as("source connected").isPositive();

		e.emitNext(1, FAIL_FAST);
		e.emitNext(2, FAIL_FAST);

		ts1.cancel();

		assertThat(e.currentSubscriberCount()).as("source connected").isPositive();

		e.emitNext(3, FAIL_FAST);

		ts2.cancel();

		assertThat(e.currentSubscriberCount()).as("source connected").isZero();

		ts1.assertValues(1, 2)
		   .assertNoError()
		   .assertNotComplete();

		ts2.assertValues(1, 2, 3)
		   .assertNoError()
		   .assertNotComplete();
	}

	@Test
	public void normalTwoSubscribers() {
		Sinks.Many<Integer> e = Sinks.many().multicast().onBackpressureBuffer();

		Flux<Integer> p = e.asFlux()
						   .publish()
						   .refCount(2);

		assertThat(e.currentSubscriberCount()).as("source connected").isZero();

		AssertSubscriber<Integer> ts1 = AssertSubscriber.create();
		p.subscribe(ts1);

		assertThat(e.currentSubscriberCount()).as("source connected").isZero();

		AssertSubscriber<Integer> ts2 = AssertSubscriber.create();
		p.subscribe(ts2);

		assertThat(e.currentSubscriberCount()).as("source connected").isPositive();

		e.emitNext(1, FAIL_FAST);
		e.emitNext(2, FAIL_FAST);

		ts1.cancel();

		assertThat(e.currentSubscriberCount()).as("source connected").isPositive();

		e.emitNext(3, FAIL_FAST);

		ts2.cancel();

		assertThat(e.currentSubscriberCount()).as("source connected").isZero();

		ts1.assertValues(1, 2)
		   .assertNoError()
		   .assertNotComplete();

		ts2.assertValues(1, 2, 3)
		   .assertNoError()
		   .assertNotComplete();
	}

	@Test
	public void upstreamCompletes() {

		Flux<Integer> p = Flux.range(1, 5)
							  .publish()
							  .refCount();

		AssertSubscriber<Integer> ts1 = AssertSubscriber.create();
		p.subscribe(ts1);

		ts1.assertValues(1, 2, 3, 4, 5)
		   .assertNoError()
		   .assertComplete();

		AssertSubscriber<Integer> ts2 = AssertSubscriber.create();
		p.subscribe(ts2);

		ts2.assertValues(1, 2, 3, 4, 5)
		   .assertNoError()
		   .assertComplete();

	}

	@Test
	public void upstreamCompletesTwoSubscribers() {

		Flux<Integer> p = Flux.range(1, 5)
							  .publish()
							  .refCount(2);

		AssertSubscriber<Integer> ts1 = AssertSubscriber.create();
		p.subscribe(ts1);

		ts1.assertValueCount(0);

		AssertSubscriber<Integer> ts2 = AssertSubscriber.create();
		p.subscribe(ts2);

		ts1.assertValues(1, 2, 3, 4, 5);
		ts2.assertValues(1, 2, 3, 4, 5);
	}

	@Test
	public void subscribersComeAndGoBelowThreshold() {
		Flux<Integer> p = Flux.range(1, 5)
							  .publish()
							  .refCount(2);

		Disposable r = p.subscribe();
		r.dispose();
		p.subscribe()
		 .dispose();
		p.subscribe()
		 .dispose();
		p.subscribe()
		 .dispose();
		p.subscribe()
		 .dispose();

		AssertSubscriber<Integer> ts1 = AssertSubscriber.create();
		p.subscribe(ts1);

		ts1.assertValueCount(0);

		AssertSubscriber<Integer> ts2 = AssertSubscriber.create();
		p.subscribe(ts2);

		ts1.assertValues(1, 2, 3, 4, 5);
		ts2.assertValues(1, 2, 3, 4, 5);
	}

	@Test
	public void asyncRetry() {
		Flux<Integer> p;
		AtomicBoolean error = new AtomicBoolean();
		p = Flux.range(1, 5)
				.subscribeOn(Schedulers.parallel())
				.log("publish")
				.publish()
				.refCount(1)
				.doOnNext(v -> {
					if (v > 1 && error.compareAndSet(false, true)) {
						throw new RuntimeException("test");
					}
				})
				.log("retry")
				.retry();

		StepVerifier.create(p)
					.expectNext(1, 1, 2, 3, 4, 5)
					.verifyComplete();
	}

	@Test
	public void reconnectsAfterRefCountZero() {
		AtomicLong subscriptionCount = new AtomicLong();
		AtomicReference<SignalType> termination = new AtomicReference<>();

		Flux<Integer> source = Flux.range(1, 50)
								   .delayElements(Duration.ofMillis(100))
								   .doFinally(termination::set)
								   .doOnSubscribe(s -> subscriptionCount.incrementAndGet());

		Flux<Integer> refCounted = source.publish()
										 .refCount(2);

		Disposable sub1 = refCounted.subscribe();
		assertThat(subscriptionCount.get()).isZero();
		assertThat(termination.get()).isNull();

		Disposable sub2 = refCounted.subscribe();
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		sub1.dispose();
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		sub2.dispose();
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination).hasValue(SignalType.CANCEL);

		try {
			sub1 = refCounted.subscribe();
			sub2 = refCounted.subscribe();
			assertThat(subscriptionCount).hasValue(2);
		} finally {
			sub1.dispose();
			sub2.dispose();
		}
	}

	@Test
	public void delayElementShouldNotCancelTwice() throws Exception {
		Sinks.Many<Long> p = Sinks.unsafe().many().multicast().directBestEffort();
		AtomicInteger cancellations = new AtomicInteger();

		Flux<Long> publishedFlux = p.asFlux()
									.publish()
									.refCount(2)
									.doOnCancel(() -> cancellations.incrementAndGet())
									.log();

		publishedFlux.any(x -> x > 5)
					 .delayElement(Duration.ofMillis(2))
					 .subscribe();

		CompletableFuture<List<Long>> result = publishedFlux.collectList()
															.toFuture();

		for (long i = 0; i < 10; i++) {
			p.emitNext(i, FAIL_FAST);
			Thread.sleep(1);
		}
		p.emitComplete(FAIL_FAST);

		assertThat(result.get(10, TimeUnit.MILLISECONDS).size()).isEqualTo(10);
		assertThat(cancellations).hasValue(1);
	}

	@Test
	public void scanMain() {
		ConnectableFlux<Integer> parent = Flux.just(10)
											  .publish();
		FluxRefCount<Integer> test = new FluxRefCount<>(parent, 17);

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(parent);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
		assertThat(test.scan(Scannable.Attr.PREFETCH)).isEqualTo(256);
	}

	@Test
	public void scanInner() {
		CoreSubscriber<Integer> actual = new LambdaSubscriber<>(null, e -> {
		}, null, sub -> sub.request(100));
		FluxRefCount<Integer> main = new FluxRefCount<Integer>(Flux.just(10)
																   .publish(), 17);
		FluxRefCount.RefCountInner<Integer> test = new FluxRefCount.RefCountInner<Integer>(actual);
		Subscription sub = Operators.emptySubscription();
		test.onSubscribe(sub);
		test.setRefCountMonitor(new FluxRefCount.RefCountMonitor<>(main));

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(sub);
		assertThat(test.scan(Scannable.Attr.ACTUAL)).isSameAs(actual);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
		assertThat(test.scan(Scannable.Attr.CANCELLED)).isEqualTo(test.scan(Scannable.Attr.TERMINATED)).isFalse();

		test.onComplete();
		assertThat(test.scan(Scannable.Attr.CANCELLED)).as("CANCELLED after complete")
													   .isFalse();
		assertThat(test.scan(Scannable.Attr.TERMINATED)).as("TERMINATED after complete")
														.isTrue();

		test.cancel();
		assertThat(test.scan(Scannable.Attr.CANCELLED)).as("CANCELLED after complete, cancel() ignored")
													   .isFalse();
	}

	@Test
	public void scanInnerCancelled() {
		CoreSubscriber<Integer> actual = new LambdaSubscriber<>(null, e -> {
		}, null, sub -> sub.request(100));
		FluxRefCount<Integer> main = new FluxRefCount<Integer>(Flux.just(10)
																   .publish(), 17);
		FluxRefCount.RefCountInner<Integer> test = new FluxRefCount.RefCountInner<Integer>(actual);
		Subscription sub = Operators.emptySubscription();
		test.onSubscribe(sub);
		test.setRefCountMonitor(new FluxRefCount.RefCountMonitor<>(main));
		test.cancel();

		assertThat(test.scan(Scannable.Attr.CANCELLED)).as("CANCELLED after cancel")
													   .isNotEqualTo(test.scan(Scannable.Attr.TERMINATED))
													   .isTrue();

		test.onComplete();
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
		assertThat(test.scan(Scannable.Attr.CANCELLED)).as("CANCELLED after cancel+onComplete").isTrue();
		assertThat(test.scan(Scannable.Attr.TERMINATED)).as("TERMINATED after cancel+onComplete").isFalse();
	}

	// see https://github.com/reactor/reactor-core/issues/4289
	// The only subscriber cancels inside onSubscribe, before subscribe() has finished
	// registering it: the count must drop to 0 and the source must not be connected at all.
	@Test
	public void cancelDuringOnSubscribeSkipsSourceConnect() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		AtomicInteger sourceCancellations = new AtomicInteger();

		Flux<Integer> source = Flux.<Integer>never()
				.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
				.doOnCancel(sourceCancellations::incrementAndGet);

		Flux<Integer> shared = source.publish().refCount(1);

		shared.subscribe(new BaseSubscriber<Integer>() {
			@Override
			protected void hookOnSubscribe(Subscription subscription) {
				cancel();
			}
		});

		assertThat(sourceSubscriptions)
				.as("source must not be subscribed to when the only subscriber cancelled during onSubscribe")
				.hasValue(0);
		assertThat(sourceCancellations)
				.as("source was never subscribed so it cannot be cancelled")
				.hasValue(0);
	}

	// Verify that skipping source.connect for the early-cancel subscriber does not
	// block a subsequent legitimate subscriber from connecting and disconnecting cleanly.
	@Test
	public void cancelDuringOnSubscribeThenNewSubscriberConnectsAndDisconnects() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		AtomicInteger sourceCancellations = new AtomicInteger();

		Flux<Integer> source = Flux.<Integer>never()
				.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
				.doOnCancel(sourceCancellations::incrementAndGet);

		Flux<Integer> shared = source.publish().refCount(1);

		// First subscriber: cancel in onSubscribe — count drops to 0, source.connect skipped.
		shared.subscribe(new BaseSubscriber<Integer>() {
			@Override
			protected void hookOnSubscribe(Subscription subscription) {
				cancel();
			}
		});

		// Second subscriber: creates a fresh connection, source connects, then subscriber disposes.
		Disposable second = shared.subscribe();
		second.dispose();

		assertThat(sourceSubscriptions)
				.as("source must be subscribed exactly once for the second subscriber")
				.hasValue(1);
		assertThat(sourceCancellations)
				.as("source must be disconnected exactly once when the second subscriber disposes")
				.hasValue(1);
	}

	// When a subscriber cancels in onSubscribe but a peer subscriber (n=2) is still
	// waiting, the count only drops to 1 and the connection stays. subscribe() must
	// still connect the source on behalf of the waiting peer, otherwise it hangs forever.
	@Test
	public void cancelDuringOnSubscribeWithPeerStillConnects() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		AtomicInteger peerReceived = new AtomicInteger();

		Flux<Integer> source = Flux.just(1)
				.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet());

		// n=2: peer (A) subscribes first (connect=false), early-cancel (B) subscribes
		// second (connect=true). B cancels in hookOnSubscribe; count drops 2→1.
		// subscribe() must still call source.connect so A receives the element.
		Flux<Integer> shared = source.publish().refCount(2);

		shared.subscribe(__ -> peerReceived.incrementAndGet()); // subscriber A

		shared.subscribe(new BaseSubscriber<Integer>() {        // subscriber B
			@Override
			protected void hookOnSubscribe(Subscription subscription) {
				cancel();
			}
		});

		assertThat(sourceSubscriptions)
				.as("source must connect once on behalf of the waiting peer")
				.hasValue(1);
		assertThat(peerReceived)
				.as("peer subscriber must receive the element")
				.hasValue(1);
	}

	// A late subscriber joins the already connected source, receives a queued value as
	// soon as it requests in onSubscribe and cancels from onNext (like take(1) or next()),
	// all before subscribe() has finished registering it. That cancel must still count.
	@Test
	public void cancelFromOnNextDuringOnSubscribeOfLateSubscriber() {
		TestPublisher<Integer> source = TestPublisher.createCold();
		Flux<Integer> shared = source.flux().publish().refCount(1);

		Disposable first = shared.subscribe();
		source.assertSubscribers(1);

		shared.subscribe(new BaseSubscriber<Integer>() {
			@Override
			protected void hookOnSubscribe(Subscription subscription) {
				// publish() queues the value, as this subscriber has no demand yet
				source.next(1);
				request(1);
			}

			@Override
			protected void hookOnNext(Integer value) {
				cancel();
			}
		});

		first.dispose();

		source.assertCancelled();
		source.assertNoSubscribers();
	}

	@Test
	public void cancelDuringConnectDisconnectsSynchronousSource() {
		AtomicInteger emitted = new AtomicInteger();
		// ignores the demand and only stops once disconnected
		Flux<Integer> source = Flux.create(sink -> {
			for (int i = 0; i < 100_000 && !sink.isCancelled(); i++) {
				emitted.incrementAndGet();
				sink.next(i);
			}
		});

		StepVerifier.create(source.publish().refCount(1).take(3))
		            .expectNext(0, 1, 2)
		            .verifyComplete();

		assertThat(emitted).as("emitted before disconnecting").hasValue(3);
	}

	@Test
	void replayZeroDoesNotSubscribeSourceAgainForLateSubscribers() {
		AtomicInteger subscriptions = new AtomicInteger();
		Flux<Integer> shared = Flux.just(1, 2)
		                           .doOnSubscribe(s -> subscriptions.incrementAndGet())
		                           .replay(0)
		                           .refCount();

		StepVerifier.create(shared).expectNext(1, 2).expectComplete().verify(Duration.ofSeconds(1));
		StepVerifier.create(shared).expectComplete().verify(Duration.ofSeconds(1));
		StepVerifier.create(shared).expectComplete().verify(Duration.ofSeconds(1));

		assertThat(subscriptions).as("source subscriptions").hasValue(1);
	}

	@Test
	void replayWithTtlSubscribesSourceOncePerConnection() {
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		AtomicInteger subscriptions = new AtomicInteger();
		Flux<Integer> shared = Flux.defer(() -> Flux.just(subscriptions.incrementAndGet()))
		                           .replay(1, Duration.ofMillis(100), vts)
		                           .refCount();

		StepVerifier.create(shared).expectNext(1).expectComplete().verify(Duration.ofSeconds(1));
		vts.advanceTimeBy(Duration.ofMillis(200));
		StepVerifier.create(shared).expectNext(2).expectComplete().verify(Duration.ofSeconds(1));
		vts.advanceTimeBy(Duration.ofMillis(200));
		StepVerifier.create(shared).expectNext(3).expectComplete().verify(Duration.ofSeconds(1));

		assertThat(subscriptions).as("source subscriptions").hasValue(3);
	}
}
