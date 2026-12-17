/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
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

public class FluxRefCountGraceTest {

	@Test
	void errorInterruptsGracePeriodPublish() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		StepVerifier.withVirtualTime(() -> {
			Flux<String> multiplex = Flux
					.concat(
							Flux.just("hello"),
							Mono.delay(Duration.ofSeconds(3))
							    .then(Mono.error(new RuntimeException("boom")))
					)
					.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
					//here we use publish
					.publish()
					.refCount(1, Duration.ofSeconds(200));

			return Flux.merge(
					multiplex.take(1, false),
					Mono.delay(Duration.ofSeconds(5))
					    .flatMapMany(ignore -> multiplex
					    .materialize().elapsed().map(Object::toString))
			);
				})
		            .expectNext("hello")
		            .thenAwait(Duration.ofSeconds(5))
		            //here we expect that there is a reconnection, so the hello is followed by a 3s pause and onError
		            .expectNext("[0,onNext(hello)]")
		            .expectNoEvent(Duration.ofSeconds(3))
		            .expectNext("[3000,onError(java.lang.RuntimeException: boom)]")
		            .expectComplete()
		            .verify(Duration.ofMillis(500));

		assertThat(sourceSubscriptions).as("source subscriptions").hasValue(2);
	}

	@Test
	void errorInterruptsGracePeriodReplay() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		StepVerifier.withVirtualTime(() -> {
			Flux<String> multiplex = Flux
					.concat(
							Flux.just("hello"),
							Mono.delay(Duration.ofSeconds(3))
							    .then(Mono.error(new RuntimeException("boom")))
					)
					.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
					//here we use replay
					.replay()
					.refCount(1, Duration.ofSeconds(200));

			return Flux.merge(
					multiplex.take(1, false),
					Mono.delay(Duration.ofSeconds(5)).flatMapMany(ignore -> multiplex
							.materialize().elapsed().map(Object::toString))
			);
		})
		            .expectNext("hello")
		            .thenAwait(Duration.ofSeconds(5))
		            //here we expect an immediate replay of the hello + error
		            .expectNext("[0,onNext(hello)]")
		            .expectNext("[0,onError(java.lang.RuntimeException: boom)]")
		            .expectComplete()
		            .verify(Duration.ofMillis(500));

		assertThat(sourceSubscriptions).as("source subscriptions").hasValue(1);
	}

	@Test
	void completeInterruptsGracePeriodPublish() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		StepVerifier.withVirtualTime(() -> {
			Flux<Object> multiplex = Flux
					.concat(
							Flux.just("hello"),
							Mono.delay(Duration.ofSeconds(3)).then()
					)
					.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
					//here we use publish
					.publish()
					.refCount(1, Duration.ofSeconds(200));

			return Flux.merge(
					multiplex.take(1, false),
					Mono.delay(Duration.ofSeconds(5))
					    .flatMapMany(ignore -> multiplex
					    .materialize().elapsed().map(Object::toString))
			);
				})
		            .expectNext("hello")
		            .thenAwait(Duration.ofSeconds(5))
		            //here we expect that there is a reconnection, so the hello is followed by a 3s pause and onComplete
		            .expectNext("[0,onNext(hello)]")
		            .expectNoEvent(Duration.ofSeconds(3))
		            .expectNext("[3000,onComplete()]")
		            .expectComplete()
		            .verify(Duration.ofMillis(500));

		assertThat(sourceSubscriptions).as("source subscriptions").hasValue(2);
	}

	@Test
	void completeInterruptsGracePeriodReplay() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		StepVerifier.withVirtualTime(() -> {
			Flux<Object> multiplex = Flux
					.concat(
							Flux.just("hello"),
							Mono.delay(Duration.ofSeconds(3)).then()
					)
					.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
					//here we use replay
					.replay()
					.refCount(1, Duration.ofSeconds(200));

			return Flux.merge(
					multiplex.take(1, false),
					Mono.delay(Duration.ofSeconds(5)).flatMapMany(ignore -> multiplex
							.materialize().elapsed().map(Object::toString))
			);
		})
		            .expectNext("hello")
		            .thenAwait(Duration.ofSeconds(5))
		            //here we expect an immediate replay of the hello + complete
		            .expectNext("[0,onNext(hello)]")
		            .expectNext("[0,onComplete()]")
		            .expectComplete()
		            .verify(Duration.ofMillis(500));

		assertThat(sourceSubscriptions).as("source subscriptions").hasValue(1);
	}

	//see https://github.com/reactor/reactor-core/issues/1738
	@Test
	public void avoidUnexpectedDoubleCancel() {
		AtomicBoolean unexpectedCancellation = new AtomicBoolean();

		Flux<Integer> test = Flux.range(0, 100)
		                         .delayElements(Duration.ofMillis(2))
		                         .publish()
		                         .refCount(1, Duration.ofMillis(1))
		                         .onBackpressureBuffer(); //known to potentially cancel twice, but that's another issue

		test.subscribe(v -> {}, e -> unexpectedCancellation.set(true));

		StepVerifier.create(test.take(3, false))
		            .expectNextCount(3)
		            .verifyComplete();

		assertThat(unexpectedCancellation).as("unexpected cancellation").isFalse();
	}

	//see https://github.com/reactor/reactor-core/issues/1385
	@Test
	public void sizeOneCanRetry() {
		AtomicInteger subCount = new AtomicInteger();

		final Flux<Object> flux = Flux
				.generate(() -> 0, (i, sink) -> {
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
		                        .refCount(1, Duration.ofMillis(500))
		                        .retry(1))
		            .expectNext(0, 1, 0, 1)
		            .expectErrorMessage("boom on subscribe #2")
		            .verify(Duration.ofSeconds(1));
	}

	//see https://github.com/reactor/reactor-core/issues/1385
	@Test
	public void sizeOneCanRepeat() {
		AtomicInteger subCount = new AtomicInteger();

		final Flux<Object> flux = Flux
				.generate(() -> 0, (i, sink) -> {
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
		                        .refCount(1, Duration.ofMillis(500))
		                        .repeat(1))
		            .expectNext(0, 1, 0, 1)
		            .expectComplete()
		            .verify(Duration.ofSeconds(1));

		assertThat(subCount).hasValue(2);
	}

	//see https://github.com/reactor/reactor-core/issues/1260
	@Test
	public void raceSubscribeAndCancel() {
		final Flux<String> testFlux = Flux.<String>create(fluxSink -> fluxSink.next("Test").complete())
				.replay(1)
				.refCount(1, Duration.ofMillis(50));

		final AtomicInteger signalCount1 = new AtomicInteger();
		final AtomicInteger signalCount2 = new AtomicInteger();

		final Runnable subscriber1 = () -> {
			for (int i = 0; i < 100_000; i++) {
				testFlux.next().doOnNext(signal -> signalCount1.incrementAndGet())
				        .subscribe();
			}
		};
		final Runnable subscriber2 = () -> {
			for (int i = 0; i < 100_000; i++) {
				testFlux.next().doOnNext(signal -> signalCount2.incrementAndGet())
				        .subscribe();
			}
		};

		RaceTestUtils.race(subscriber1, subscriber2);
		assertThat(signalCount1).as("signalCount1").hasValue(100_000);
		assertThat(signalCount2).as("signalCount2").hasValue(100_000);
	}

	//see https://github.com/reactor/reactor-core/issues/1260
	@Test
	@Tag("slow")
	public void raceSubscribeAndCancelNoTimeout() {
		final Flux<String> testFlux = Flux.<String>create(fluxSink -> fluxSink.next("Test").complete())
				.replay(1)
				.refCount(1, Duration.ofMillis(0));

		final AtomicInteger signalCount1 = new AtomicInteger();
		final AtomicInteger signalCount2 = new AtomicInteger();

		final Runnable subscriber1 = () -> {
			for (int i = 0; i < 100_000; i++) {
				testFlux.next().doOnNext(signal -> signalCount1.incrementAndGet())
				        .subscribe();
			}
		};
		final Runnable subscriber2 = () -> {
			for (int i = 0; i < 100_000; i++) {
				testFlux.next().doOnNext(signal -> signalCount2.incrementAndGet())
				        .subscribe();
			}
		};

		RaceTestUtils.race(subscriber1, subscriber2);
		assertThat(signalCount1).as("signalCount1").hasValue(100_000);
		assertThat(signalCount2).as("signalCount2").hasValue(100_000);
	}

	@Test
	public void error() {
		StepVerifier.create(Flux.error(new IllegalStateException("boom"))
		                        .publish()
				                .refCount(1, Duration.ofMillis(500)))
		            .verifyErrorMessage("boom");
	}

	@Test
	public void upstreamCompletes() {
		Flux<Integer> p = Flux.range(1, 5).publish().refCount(1, Duration.ofMillis(100));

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
		Flux<Integer> p = Flux.range(1, 5).publish().refCount(2, Duration.ofMillis(100));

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
		Flux<Integer> p = Flux.range(1, 5).publish().refCount(2, Duration.ofMillis(500));

		Disposable r = p.subscribe();
		r.dispose();
		p.subscribe().dispose();
		p.subscribe().dispose();
		p.subscribe().dispose();
		p.subscribe().dispose();
		
		AssertSubscriber<Integer> ts1 = AssertSubscriber.create();
		p.subscribe(ts1);

		ts1.assertValueCount(0);

		AssertSubscriber<Integer> ts2 = AssertSubscriber.create();
		p.subscribe(ts2);

		ts1.assertValues(1, 2, 3, 4, 5);
		ts2.assertValues(1, 2, 3, 4, 5);
	}

	@Test
	public void testFusion() {
		StepVerifier.create(Flux.just(1, 2, 3)
		                        .replay()
		                        .refCount(1, Duration.ofSeconds(1)))
		            .expectFusion()
		            .expectNext(1, 2, 3)
		            .verifyComplete();
	}


	@Test
	public void doesntDisconnectAfterRefCountZeroAndQuickResubscribe()
			throws InterruptedException {
		AtomicLong subscriptionCount = new AtomicLong();
		AtomicReference<SignalType> termination = new AtomicReference<>();

		TestPublisher<Integer> publisher = TestPublisher.create();

		Flux<Integer> source = publisher.flux()
		                                .doFinally(termination::set)
		                                .doOnSubscribe(s -> subscriptionCount.incrementAndGet());

		Flux<Integer> refCounted = source.publish().refCount(2, Duration.ofMillis(800));

		Disposable sub1 = refCounted.subscribe();
		//initial subscribe doesn't reach the count
		assertThat(subscriptionCount.get()).isZero();
		assertThat(termination.get()).isNull();

		Disposable sub2 = refCounted.subscribe();
		//second subscribe does reaches the count
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		sub1.dispose();
		//all subscribers are not disposed so source isn't terminated
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		sub2.dispose();
		//all subscribers are now disposed, but grace period kicks in
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		//we re-subscribe quickly before grace period elapses
		sub1 = refCounted.subscribe();
		sub2 = refCounted.subscribe();

		//we sleep until sure the initial grace period is over
		Thread.sleep(500);

		//we expect the subscription to be still active
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		publisher.complete();
		assertThat(termination).hasValue(SignalType.ON_COMPLETE);
	}

	@Test
	public void doesDisconnectAfterRefCountZeroAndSlowResubscribe()
			throws InterruptedException {
		AtomicLong subscriptionCount = new AtomicLong();
		AtomicReference<SignalType> termination = new AtomicReference<>();

		TestPublisher<Integer> publisher = TestPublisher.createNoncompliant(TestPublisher.Violation.CLEANUP_ON_TERMINATE);

		Flux<Integer> source = publisher.flux()
		                                .doFinally(termination::set)
		                                .doOnSubscribe(s -> subscriptionCount.incrementAndGet());

		Flux<Integer> refCounted = source.publish().refCount(2, Duration.ofMillis(500));

		Disposable sub1 = refCounted.subscribe();
		//initial subscribe doesn't reach the count
		assertThat(subscriptionCount.get()).isZero();
		assertThat(termination.get()).isNull();

		Disposable sub2 = refCounted.subscribe();
		//second subscribe does reaches the count
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		sub1.dispose();
		//all subscribers are not disposed so source isn't terminated
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		sub2.dispose();
		//all subscribers are now disposed, but grace period kicks in
		assertThat(subscriptionCount).hasValue(1);
		assertThat(termination.get()).isNull();

		//we wait for grace period to elapse
		Thread.sleep(600);
		assertThat(termination).hasValue(SignalType.CANCEL);
		termination.set(null);

		//we then resubscribe
		sub1 = refCounted.subscribe();
		sub2 = refCounted.subscribe();
		assertThat(subscriptionCount).hasValue(2);

		//since the TestPublisher doesn't cleanup on termination, we can re-evaluate the doFinally
		publisher.complete();
		assertThat(termination).hasValue(SignalType.ON_COMPLETE);
	}

	@Test
	public void shouldNotRetainSubscriptionToSourceWhenComplete() throws Exception {
		VirtualTimeScheduler scheduler = VirtualTimeScheduler.create();
		Duration gracePeriod = Duration.ofMillis(10);
		Flux<String> f = Flux.just("hello world")
		                     .replay(1)
		                     .refCount(1, gracePeriod, scheduler);

		AssertSubscriber<String> s = AssertSubscriber.create();
		f.subscribe(s);

		scheduler.advanceTimeBy(gracePeriod);

		StepVerifier.create(f.next())
		            .expectNext("hello world")
		            .verifyComplete();

		scheduler.advanceTimeBy(gracePeriod);

		s.assertValueCount(1).assertNoError().assertComplete();
	}

	@Test
	public void scanOperator() {
		ConnectableFlux<Integer> parent = Flux.just(10).publish();
		FluxRefCountGrace<Integer> test = new FluxRefCountGrace<Integer>(parent, 17, Duration.ofSeconds(1), Schedulers.single());

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(parent);
		assertThat(test.scan(Scannable.Attr.PREFETCH)).isEqualTo(256);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

	@Test
	public void scanInner(){
		CoreSubscriber<Integer> actual = new LambdaSubscriber<>(null, e -> {}, null, sub -> sub.request(100));
		FluxRefCountGrace<Integer> parent = new FluxRefCountGrace<>(Flux.just(10).publish(), 17, Duration.ofSeconds(1), Schedulers.single());

		FluxRefCountGrace.RefCountInner<Integer> test = new FluxRefCountGrace.RefCountInner<>(actual, parent);
		test.onSubscribe(Operators.emptySubscription());
		test.setRefConnection(new FluxRefCountGrace.RefConnection(parent));

		assertThat(test.scan(Scannable.Attr.ACTUAL)).isSameAs(actual);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);
	}

	@Test
	public void cancelDuringOnSubscribeSkipsSourceConnect() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		AtomicInteger sourceCancellations = new AtomicInteger();

		Flux<Integer> source = Flux.<Integer>never()
				.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
				.doOnCancel(sourceCancellations::incrementAndGet);

		Flux<Integer> shared = source.publish().refCount(1, Duration.ZERO, Schedulers.immediate());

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

	@Test
	public void cancelDuringOnSubscribeThenNewSubscriberConnectsAndDisconnects() {
		AtomicInteger sourceSubscriptions = new AtomicInteger();
		AtomicInteger sourceCancellations = new AtomicInteger();

		Flux<Integer> source = Flux.<Integer>never()
				.doOnSubscribe(s -> sourceSubscriptions.incrementAndGet())
				.doOnCancel(sourceCancellations::incrementAndGet);

		Flux<Integer> shared = source.publish().refCount(1, Duration.ZERO, Schedulers.immediate());

		shared.subscribe(new BaseSubscriber<Integer>() {
			@Override
			protected void hookOnSubscribe(Subscription subscription) {
				cancel();
			}
		});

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
		Flux<Integer> shared = source.publish().refCount(2, Duration.ZERO, Schedulers.immediate());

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
		Flux<Integer> shared = source.flux().publish().refCount(1, Duration.ZERO, Schedulers.immediate());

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

		StepVerifier.create(source.publish().refCount(1, Duration.ZERO).take(3))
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
		                           .refCount(1, Duration.ofSeconds(1));

		StepVerifier.create(shared).expectNext(1, 2).expectComplete().verify(Duration.ofSeconds(1));
		StepVerifier.create(shared).expectComplete().verify(Duration.ofSeconds(1));
		StepVerifier.create(shared).expectComplete().verify(Duration.ofSeconds(1));

		assertThat(subscriptions).as("source subscriptions").hasValue(1);
	}
}
