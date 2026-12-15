/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.I_Result;
import org.openjdk.jcstress.infra.results.LI_Result;
import org.reactivestreams.Subscription;

import static org.openjdk.jcstress.annotations.Expect.*;

public class SinkManyBestEffortStressTest {

	@JCStressTest
	@Outcome(id = {"6"}, expect = ACCEPTABLE, desc = "Six parallel subscribes")
	@State
	public static class ParallelSubscribersStressTest {

		final SinkManyBestEffort<Integer> sink = SinkManyBestEffort.createBestEffort();

		@Actor
		public void one() {
			sink.subscribe(new StressSubscriber<>());
		}

		@Actor
		public void two() {
			sink.subscribe(new StressSubscriber<>());
		}

		@Actor
		public void three() {
			sink.subscribe(new StressSubscriber<>());
		}

		@Actor
		public void four() {
			sink.subscribe(new StressSubscriber<>());
		}

		@Actor
		public void five() {
			sink.subscribe(new StressSubscriber<>());
		}

		@Actor
		public void six() {
			sink.subscribe(new StressSubscriber<>());
		}

		@Arbiter
		public void arbiter(I_Result r) {
			r.r1 = sink.currentSubscriberCount();
		}
	}

	@JCStressTest
	@Outcome(id = {"1"}, expect = ACCEPTABLE, desc = "One subscriber counted")
	@State
	public static class ImmediatelyCancelledSubscriberAndNewSubscriberStressTest {

		final SinkManyBestEffort<Integer> sink = SinkManyBestEffort.createBestEffort();

		@Actor
		public void one() {
			sink.subscribe(new StressSubscriber<>(0));
		}

		@Actor
		public void two() {
			sink.subscribe(new BaseSubscriber<Integer>() {
				@Override
				protected void hookOnSubscribe(Subscription subscription) {
					subscription.cancel();
				}
			});
		}

		@Arbiter
		public void arbiter(I_Result r) {
			r.r1 = sink.currentSubscriberCount();
		}
	}

	@JCStressTest
	@Outcome(id = {"0"}, expect = ACCEPTABLE, desc = "No subscriber counted")
	@State
	public static class CancelledVsSubscribeOneSubscriberStressTest {

		final SinkManyBestEffort<Integer> sink = SinkManyBestEffort.createBestEffort();
		final StressSubscriber<Integer> sub = new StressSubscriber<>(0);

		@Actor
		public void cancellingSub() {
			sub.cancel();
		}

		@Actor
		public void subscribingSub() {
			sink.subscribe(sub);
		}

		@Arbiter
		public void arbiter(I_Result r) {
			r.r1 = sink.currentSubscriberCount();
		}
	}

	@JCStressTest
	@Outcome(id = {"1"}, expect = ACCEPTABLE, desc = "One subscriber counted")
	@State
	public static class CancelledVsSubscribeTwoSubscribersStressTest {

		final SinkManyBestEffort<Integer> sink = SinkManyBestEffort.createBestEffort();
		final StressSubscriber<Integer> sub2 = new StressSubscriber<>(0);

		@Actor
		public void subscribingSub1() {
			sink.subscribe(new StressSubscriber<>(0));
		}

		@Actor
		public void subscribingSub2() {
			sink.subscribe(sub2);
		}

		@Actor
		public void cancellingSub2() {
			sub2.cancel();
		}

		@Arbiter
		public void arbiter(I_Result r) {
			r.r1 = sink.currentSubscriberCount();
		}
	}

	@JCStressTest
	@Outcome(id = {"FAIL_ZERO_SUBSCRIBER, 0"}, expect = ACCEPTABLE, desc = "Zero Subscriber because cancelled")
	@Outcome(id = {"FAIL_OVERFLOW, 0"}, expect = ACCEPTABLE, desc = "Overflow because not cancelled nor requested")
	@Outcome(id = {"OK, 1"}, expect = ACCEPTABLE, desc = "OK because requested before cancelled")
	@State
	public static class InnerTryEmitNextCancelVersusRequestStressTest {

		final SinkManyBestEffort<Integer>             sink       = SinkManyBestEffort.createBestEffort();
		final StressSubscriber<Integer>               subscriber = new StressSubscriber<>(0);
		final SinkManyBestEffort.DirectInner<Integer> inner;

		{
			sink.subscribe(subscriber);
			inner = sink.subscribers[0];
		}

		@Actor
		public void tryEmitNext(LI_Result r) {
			r.r1 = sink.tryEmitNext(1);
		}

		@Actor
		public void cancel() {
			inner.set(true);
		}

		@Actor
		public void request() {
			inner.request(1);
		}

		@Arbiter
		public void arbiter(LI_Result r) {
			r.r2 = subscriber.onNextCalls.get();
		}
	}

	@JCStressTest
	@Outcome(id = {"1"}, expect = ACCEPTABLE, desc = "Complete delivered")
	@State
	public static class SubscribeVsEmitCompleteStressTest {

		final SinkManyBestEffort<Integer> sink = SinkManyBestEffort.createBestEffort();
		final StressSubscriber<Integer> sub2 = new StressSubscriber<>(0);

		@Actor
		public void subscribe() {
			sink.subscribe(sub2);
		}

		@Actor
		public void emitComplete() {
			sink.emitComplete(Sinks.EmitFailureHandler.FAIL_FAST);
		}

		@Arbiter
		public void arbiter(I_Result r) {
			r.r1 = sub2.onCompleteCalls.get();
		}
	}

	@JCStressTest
	@Outcome(id = {"1"}, expect = ACCEPTABLE, desc = "Removed Sub1 and Added Sub2")
	@State
	public static class AddVsRemoveStressTest {

		final SinkManyBestEffort<Integer> sink = SinkManyBestEffort.createBestEffort();
		final StressSubscriber<Integer> sub1 = new StressSubscriber<>(0);
		final StressSubscriber<Integer> sub2 = new StressSubscriber<>(0);

		{
			sink.subscribe(sub1);
		}

		@Actor
		public void remove() {
			sub1.cancel();
		}

		@Actor
		public void add() {
			sink.subscribe(sub2);
		}

		@Arbiter
		public void arbiter(I_Result r) {
			r.r1 = sink.subscribers[0] == sub2.subscription ? 1 : 0;
		}
	}

}