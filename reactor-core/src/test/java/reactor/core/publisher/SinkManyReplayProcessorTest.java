/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import org.assertj.core.api.Assertions;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;
import reactor.core.Disposable;
import reactor.core.Fuseable;
import reactor.core.Scannable;
import reactor.test.StepVerifier;
import reactor.test.scheduler.VirtualTimeScheduler;
import reactor.test.subscriber.AssertSubscriber;
import reactor.test.util.LoggerUtils;
import reactor.test.util.TestLogger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

// This is ok as this class tests the deprecated ReplayProcessor. Will be removed with it in 3.5.
@SuppressWarnings("deprecation")
public class SinkManyReplayProcessorTest {

	@BeforeEach
	public void virtualTime() {
		VirtualTimeScheduler.getOrSet();
	}

	@AfterEach
	public void teardownVirtualTime() {
		VirtualTimeScheduler.reset();
	}

	@Test
	public void timeoutDoesNotReplayExpiredElementsAfterCompletion() {
		VirtualTimeScheduler vts = VirtualTimeScheduler.get();
		Sinks.Many<String> sink = Sinks.many().replay().limit(Duration.ofSeconds(1));

		sink.tryEmitNext("expiredBeforeCompletion").orThrow();
		vts.advanceTimeBy(Duration.ofMillis(1500));
		sink.tryEmitNext("expiredAfterCompletion").orThrow();
		vts.advanceTimeBy(Duration.ofMillis(500));
		sink.tryEmitNext("fresh").orThrow();
		sink.tryEmitComplete().orThrow();
		vts.advanceTimeBy(Duration.ofMillis(700));

		AssertSubscriber<String> normal = AssertSubscriber.create();
		sink.asFlux().subscribe(normal);
		normal.assertValues("fresh").assertComplete();

		AssertSubscriber<String> fused = AssertSubscriber.create();
		fused.requestedFusionMode(Fuseable.ASYNC);
		sink.asFlux().subscribe(fused);
		fused.assertFusionMode(Fuseable.ASYNC).assertValues("fresh").assertComplete();
	}

	@Test
	public void timeoutZeroDeliversLiveElementsToFusedSubscriber() {
		Sinks.Many<Integer> sink = Sinks.many().replay().limit(Duration.ZERO);
		for (int i = 0; i < 5; i++) {
			sink.tryEmitNext(i).orThrow();
		}

		AssertSubscriber<Integer> ts = AssertSubscriber.create();
		sink.asFlux().publish().autoConnect().subscribe(ts);
		for (int i = 5; i < 10; i++) {
			sink.tryEmitNext(i).orThrow();
		}

		ts.assertValues(5, 6, 7, 8, 9);
	}

	@Test
	public void timeoutDeliversElementsThatExpireWhileFusedSubscriberWaits() {
		VirtualTimeScheduler vts = VirtualTimeScheduler.get();
		Sinks.Many<String> sink = Sinks.many().replay().limit(Duration.ofSeconds(1));
		sink.tryEmitNext("expired").orThrow();
		vts.advanceTimeBy(Duration.ofSeconds(2));

		AtomicReference<Fuseable.QueueSubscription<String>> qs = new AtomicReference<>();
		sink.asFlux().subscribe(new CoreSubscriber<String>() {
			@Override
			@SuppressWarnings("unchecked")
			public void onSubscribe(Subscription s) {
				Fuseable.QueueSubscription<String> q = (Fuseable.QueueSubscription<String>) s;
				assertThat(q.requestFusion(Fuseable.ASYNC)).isEqualTo(Fuseable.ASYNC);
				qs.set(q);
			}

			@Override
			public void onNext(String t) {
			}

			@Override
			public void onError(Throwable t) {
			}

			@Override
			public void onComplete() {
			}
		});

		sink.tryEmitNext("slow").orThrow();
		vts.advanceTimeBy(Duration.ofSeconds(2));

		assertThat(qs.get().poll()).isEqualTo("slow");
		assertThat(qs.get().poll()).isNull();
	}

	@Test
	public void currentSubscriberCount() {
		Sinks.Many<Integer> sink = SinkManyReplayProcessor.create();

		assertThat(sink.currentSubscriberCount()).isZero();

		sink.asFlux().subscribe();

		assertThat(sink.currentSubscriberCount()).isOne();

		sink.asFlux().subscribe();

		assertThat(sink.currentSubscriberCount()).isEqualTo(2);
	}

    @Test
    public void unbounded() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, true);

	    AssertSubscriber<Integer> ts = AssertSubscriber.create(0L);

	    rp.subscribe(ts);
        
        rp.onNext(1);
        rp.onNext(2);
        rp.onNext(3);
        rp.onComplete();

        assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();

        ts.assertNoValues();
        
        ts.request(1);
        
        ts.assertValues(1);
        
        ts.request(2);
        
        ts.assertValues(1, 2, 3)
        .assertNoError()
        .assertComplete();
    }
    
    @Test
    public void bounded() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);

	    AssertSubscriber<Integer> ts = AssertSubscriber.create(0L);

	    rp.subscribe(ts);
        
        rp.onNext(1);
        rp.onNext(2);
        rp.onNext(3);
        rp.onComplete();

        assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();

        ts.assertNoValues();
        
        ts.request(1);
        
        ts.assertValues(1);
        
        ts.request(2);
        
        ts.assertValues(1, 2, 3)
        .assertNoError()
        .assertComplete();
    }
    
    @Test
    public void cancel() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);

	    AssertSubscriber<Integer> ts = AssertSubscriber.create();

	    rp.subscribe(ts);
        
        ts.cancel();

	    assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();
    }

    @Test
    public void unboundedAfter() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, true);

	    AssertSubscriber<Integer> ts = AssertSubscriber.create(0L);

	    rp.onNext(1);
        rp.onNext(2);
        rp.onNext(3);
        rp.onComplete();

        rp.subscribe(ts);

	    assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();

        ts.assertNoValues();
        
        ts.request(1);
        
        ts.assertValues(1);
        
        ts.request(2);
        
        ts.assertValues(1, 2, 3)
        .assertNoError()
        .assertComplete();
    }
    
    @Test
    public void boundedAfter() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);

	    AssertSubscriber<Integer> ts = AssertSubscriber.create(0L);

	    rp.onNext(1);
        rp.onNext(2);
        rp.onNext(3);
        rp.onComplete();

        rp.subscribe(ts);

	    assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();

        ts.assertNoValues();
        
        ts.request(1);
        
        ts.assertValues(1);
        
        ts.request(2);
        
        ts.assertValues(1, 2, 3)
        .assertNoError()
        .assertComplete();
    }

    @Test
    public void unboundedLong() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, true);

	    AssertSubscriber<Integer> ts = AssertSubscriber.create(0L);

	    for (int i = 0; i < 256; i++) {
            rp.onNext(i);
        }
        rp.onComplete();

        rp.subscribe(ts);

	    assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();

        ts.assertNoValues();
        
        ts.request(Long.MAX_VALUE);
        
        ts.assertValueCount(256)
        .assertNoError()
        .assertComplete();
    }

    @Test
    public void boundedLong() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);
	    for (int i = 0; i < 256; i++) {
		    rp.onNext(i);
	    }
	    rp.onComplete();
	    StepVerifier.create(rp.hide())
	                .expectNextCount(16)
	                .verifyComplete();
    }

    @Test
    public void boundedLongError() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);
	    for (int i = 0; i < 256; i++) {
		    rp.onNext(i);
	    }
	    rp.onError(new Exception("test"));
	    StepVerifier.create(rp.hide())
	                .expectNextCount(16)
	                .verifyErrorMessage("test");
    }

    @Test
    public void unboundedFused() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, true);
	    for (int i = 0; i < 256; i++) {
		    rp.onNext(i);
	    }
	    rp.onComplete();
	    StepVerifier.create(rp)
	                .expectFusion(Fuseable.ASYNC)
	                .expectNextCount(256)
	                .verifyComplete();
    }

    @Test
    public void unboundedFusedError() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, true);
	    for (int i = 0; i < 256; i++) {
		    rp.onNext(i);
	    }
	    rp.onError(new Exception("test"));
	    StepVerifier.create(rp)
	                .expectFusion(Fuseable.ASYNC)
	                .expectNextCount(256)
	                .verifyErrorMessage("test");
    }

    @Test
    public void boundedFused() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);
	    for (int i = 0; i < 256; i++) {
		    rp.onNext(i);
	    }
	    rp.onComplete();
	    StepVerifier.create(rp)
	                .expectFusion(Fuseable.ASYNC)
	                .expectNextCount(256)
	                .verifyComplete();
    }

    @Test
    public void boundedFusedError() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);
	    for (int i = 0; i < 256; i++) {
		    rp.onNext(i);
	    }
	    rp.onError(new Exception("test"));
	    StepVerifier.create(rp)
	                .expectFusion(Fuseable.ASYNC)
	                .expectNextCount(16)
	                .verifyErrorMessage("test");
    }

    @Test
    public void boundedFusedAfter() {
	    SinkManyReplayProcessor<Integer> rp = SinkManyReplayProcessor.create(16, false);

	    StepVerifier.create(rp)
	                .expectFusion(Fuseable.ASYNC)
	                .then(() -> {
		                for (int i = 0; i < 256; i++) {
			                rp.onNext(i);
		                }
		                rp.onComplete();
	                })
	                .expectNextCount(256)
	                .verifyComplete();
    }

	@Test
	public void timed() throws Exception {
		VirtualTimeScheduler.getOrSet();

		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createTimeout(Duration.ofSeconds(1));

		for (int i = 0; i < 5; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 5; i < 10; i++) {
			rp.onNext(i);
		}
		rp.onComplete();

		StepVerifier.create(rp.hide())
		            .expectFusion(Fuseable.NONE)
		            .expectNext(5,6,7,8,9)
		            .verifyComplete();
	}

	@Test
	public void timedError() throws Exception {
		VirtualTimeScheduler.getOrSet();

		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createTimeout(Duration.ofSeconds(1));

		for (int i = 0; i < 5; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 5; i < 10; i++) {
			rp.onNext(i);
		}
		rp.onError(new Exception("test"));

		StepVerifier.create(rp.hide())
		            .expectNext(5,6,7,8,9)
		            .verifyErrorMessage("test");
	}



	@Test
	public void timedAfter() throws Exception {
		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createTimeout(Duration.ofSeconds(1));

		StepVerifier.create(rp.hide())
		            .expectFusion(Fuseable.NONE)
		            .then(() -> {
			            for (int i = 0; i < 5; i++) {
				            rp.onNext(i);
			            }

			            VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

			            for (int i = 5; i < 10; i++) {
				            rp.onNext(i);
			            }
			            rp.onComplete();
		            })
		            .expectNext(0,1,2,3,4,5,6,7,8,9)
		            .verifyComplete();
	}

	@Test
	public void timedFused() throws Exception {
		VirtualTimeScheduler.getOrSet();

		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createTimeout(Duration.ofSeconds(1));


		for (int i = 0; i < 5; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 5; i < 10; i++) {
			rp.onNext(i);
		}
		rp.onComplete();

		StepVerifier.create(rp)
		            .expectFusion(Fuseable.NONE)
		            .expectNext(5,6,7,8,9)
		            .verifyComplete();
	}

	@Test
	public void timedFusedError() throws Exception {
		VirtualTimeScheduler.getOrSet();

		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createTimeout(Duration.ofSeconds(1));


		for (int i = 0; i < 5; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 5; i < 10; i++) {
			rp.onNext(i);
		}
		rp.onError(new Exception("test"));

		StepVerifier.create(rp)
		            .expectFusion(Fuseable.NONE)
		            .expectNext(5,6,7,8,9)
		            .verifyErrorMessage("test");
	}

	@Test
	public void timedFusedAfter() throws Exception {
		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createTimeout(Duration.ofSeconds(1));

		StepVerifier.create(rp)
		            .expectFusion(Fuseable.NONE)
		            .then(() -> {
			            for (int i = 0; i < 5; i++) {
				            rp.onNext(i);
			            }

			            VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

			            for (int i = 5; i < 10; i++) {
				            rp.onNext(i);
			            }
			            rp.onComplete();
		            })
		            .expectNext(0,1,2,3,4,5,6,7,8,9)
		            .verifyComplete();
	}

	@Test
	public void timedAndBound() throws Exception {
		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createSizeAndTimeout(5, Duration.ofSeconds(1));


		for (int i = 0; i < 10; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 10; i < 20; i++) {
			rp.onNext(i);
		}
		rp.onComplete();

		StepVerifier.create(rp.hide())
		            .expectFusion(Fuseable.NONE)
		            .expectNext(15,16,17,18,19)
		            .verifyComplete();

		assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();
    }

	@Test
	public void timedAndBoundError() throws Exception {
		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createSizeAndTimeout(5, Duration.ofSeconds(1));


		for (int i = 0; i < 10; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 10; i < 20; i++) {
			rp.onNext(i);
		}
		rp.onError(new Exception("test"));

		StepVerifier.create(rp.hide())
		            .expectFusion(Fuseable.NONE)
		            .expectNext(15,16,17,18,19)
		            .verifyErrorMessage("test");

		assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();
    }

	@Test
	public void timedAndBoundAfter() throws Exception {
		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createSizeAndTimeout(5, Duration.ofSeconds(1));

		StepVerifier.create(rp.hide())
		            .expectFusion(Fuseable.NONE)
		            .then(() -> {
			            for (int i = 0; i < 10; i++) {
				            rp.onNext(i);
			            }

			            VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

			            for (int i = 10; i < 20; i++) {
				            rp.onNext(i);
			            }
			            rp.onComplete();
		            })
		            .expectNextCount(20)
		            .verifyComplete();

		assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();
    }

	@Test
	public void timedAndBoundFused() throws Exception {
		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createSizeAndTimeout(5, Duration.ofSeconds(1));


		for (int i = 0; i < 10; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 10; i < 20; i++) {
			rp.onNext(i);
		}
		rp.onComplete();

		StepVerifier.create(rp)
		            .expectFusion(Fuseable.ASYNC)
		            .expectNext(15,16,17,18,19)
		            .verifyComplete();

		assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();
	}

	@Test
	public void timedAndBoundFusedError() throws Exception {
		SinkManyReplayProcessor<Integer> rp =
				SinkManyReplayProcessor.createSizeAndTimeout(5, Duration.ofSeconds(1));


		for (int i = 0; i < 10; i++) {
			rp.onNext(i);
		}

		VirtualTimeScheduler.get().advanceTimeBy(Duration.ofSeconds(2));

		for (int i = 10; i < 20; i++) {
			rp.onNext(i);
		}
		rp.onError(new Exception("test"));

		StepVerifier.create(rp)
		            .expectFusion(Fuseable.ASYNC)
		            .expectNext(15,16,17,18,19)
		            .verifyErrorMessage("test");

		assertThat(rp.currentSubscriberCount()).as("has subscriber").isZero();
	}

	@Test
	public void timedAndBoundedOnSubscribeAndState() {
		testReplayProcessorState(SinkManyReplayProcessor.createSizeAndTimeout(1, Duration.ofSeconds(1)));
	}

	@Test
	public void timedOnSubscribeAndState() {
		testReplayProcessorState(SinkManyReplayProcessor.createTimeout(Duration.ofSeconds(1)));
	}

	@Test
	public void unboundedOnSubscribeAndState() {
		testReplayProcessorState(SinkManyReplayProcessor.create(1, true));
	}

	@Test
	public void boundedOnSubscribeAndState() {
    	testReplayProcessorState(SinkManyReplayProcessor.cacheLast());
	}

	@SuppressWarnings("unchecked")
	void testReplayProcessorState(SinkManyReplayProcessor<String> rp) {
		TestLogger testLogger = new TestLogger();
		LoggerUtils.enableCaptureWith(testLogger);
		try {
			Disposable d1 = rp.subscribe();

			rp.subscribe();

			SinkManyReplayProcessor.ReplayInner<String> s = ((SinkManyReplayProcessor.ReplayInner<String>) rp.inners()
			                                                                                 .findFirst()
			                                                                                 .get());

			assertThat(d1).isEqualTo(s.actual());

			assertThat(s.isEmpty()).isTrue();
			assertThat(s.isCancelled()).isFalse();
			assertThat(s.isCancelled()).isFalse();

			assertThat(rp.getPrefetch()).isEqualTo(Integer.MAX_VALUE);
			rp.tryEmitNext("test").orThrow();
			rp.onComplete();

			rp.onComplete();

			Exception e = new RuntimeException("test");
			rp.onError(e);
			Assertions.assertThat(testLogger.getErrContent())
			          .contains("Operator called default onErrorDropped")
			          .contains(e.getMessage());
		}
		finally {
			LoggerUtils.disableCapture();
		}
	}

	@Test
	public void failNegativeBufferSizeBounded() {
		assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> {
			SinkManyReplayProcessor.create(-1);
		});
	}

	@Test
	public void failNegativeBufferBoundedAndTimed() {
		assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> {
			SinkManyReplayProcessor.createSizeAndTimeout(-1, Duration.ofSeconds(1));
		});
	}

	@Test
	public void scanProcessor() {
		SinkManyReplayProcessor<String> test = SinkManyReplayProcessor.create(16, false);
		Subscription subscription = Operators.emptySubscription();
		test.onSubscribe(subscription);

		assertThat(test.scan(Scannable.Attr.PARENT)).isEqualTo(subscription);

		assertThat(test.scan(Scannable.Attr.CAPACITY)).isEqualTo(16);
		assertThat(test.scan(Scannable.Attr.TERMINATED)).isFalse();
		assertThat(test.scan(Scannable.Attr.ERROR)).isNull();

		test.onError(new IllegalStateException("boom"));
		assertThat(test.scan(Scannable.Attr.ERROR)).hasMessage("boom");
		assertThat(test.scan(Scannable.Attr.TERMINATED)).isTrue();
	}

	@Test
	public void scanProcessorUnboundedCapacity() {
		SinkManyReplayProcessor<String> test = SinkManyReplayProcessor.create(16, true);
		assertThat(test.scan(Scannable.Attr.CAPACITY)).isEqualTo(Integer.MAX_VALUE);
	}

	@Test
	public void inners() {
		Sinks.Many<Integer> sink = SinkManyReplayProcessor.create(1);
		CoreSubscriber<Integer> notScannable = new BaseSubscriber<Integer>() {};
		InnerConsumer<Integer> scannable = new LambdaSubscriber<>(null, null, null, null);

		assertThat(sink.inners()).as("before subscriptions").isEmpty();

		sink.asFlux().subscribe(notScannable);
		sink.asFlux().subscribe(scannable);

		assertThat(sink.inners())
				.asInstanceOf(InstanceOfAssertFactories.LIST)
				.as("after subscriptions")
				.hasSize(2)
				.extracting(l -> (Object) ((SinkManyReplayProcessor.ReplayInner<?>) l).actual)
				.containsExactly(notScannable, scannable);
	}
}
