/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.provider.ValueSource;
import org.reactivestreams.Subscription;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Scannable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.ParameterizedTestWithName;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

public class MonoSubscribeOnCallableTest {

	@ParameterizedTestWithName
	@ValueSource(booleans = {true, false})
	void cancelInOnNextDoesNotDisposeLateTask(boolean initialRequest) {
		AtomicReference<Disposable> lastTask = new AtomicReference<>();
		Scheduler scheduler = new Scheduler() {
			@Override
			public Disposable schedule(Runnable task) {
				// Force cancellation to happen before schedule returns the handle.
				task.run();
				Disposable handle = Disposables.single();
				lastTask.set(handle);
				return handle;
			}

			@Override
			public Worker createWorker() {
				throw new UnsupportedOperationException();
			}
		};

		BaseSubscriber<Integer> subscriber = new BaseSubscriber<Integer>() {
			@Override
			protected void hookOnSubscribe(Subscription subscription) {
				if (initialRequest) {
					request(1);
				}
			}

			@Override
			protected void hookOnNext(Integer value) {
				cancel();
			}
		};

		Mono.fromCallable(() -> 1).subscribeOn(scheduler).subscribe(subscriber);
		if (!initialRequest) {
			subscriber.request(1);
		}

		assertThat(subscriber.isDisposed()).isTrue();
		assertThat(lastTask.get().isDisposed()).isFalse();
	}

	@Test
	void cancelBeforeExecutionDisposesLateTask() {
		Disposable task = Disposables.single();
		FluxSubscribeOnCallable.CallableSubscribeOnSubscription<Integer> subscription =
				new FluxSubscribeOnCallable.CallableSubscribeOnSubscription<>(
						new BaseSubscriber<Integer>() {}, () -> 1, Schedulers.single());

		subscription.cancel();
		subscription.setMainFuture(task);

		assertThat(task.isDisposed()).isTrue();
	}

	@Test
	public void normal() {
		StepVerifier.create(Mono.fromCallable(() -> 1).subscribeOn(Schedulers.single()))
		            .expectNext(1)
		            .expectComplete()
		            .verify();
	}

	@Test
	public void normalBackpressured() {
		StepVerifier.withVirtualTime( () ->
				Mono.fromCallable(() -> 1).subscribeOn(Schedulers.single()), 0)
		            .expectSubscription()
		            .expectNoEvent(Duration.ofSeconds(1))
		            .thenRequest(1)
		            .thenAwait()
		            .expectNext(1)
		            .expectComplete()
		            .verify();
	}

	@Test
	public void callableThrows() {
		StepVerifier.create(Mono.fromCallable(() -> {
			throw new IOException("forced failure");
		}).subscribeOn(Schedulers.single()))
		            .expectErrorMatches(e -> e instanceof IOException
				            && e.getMessage().equals("forced failure"))
		            .verify();
	}

	@Test
	public void callableNull() {
		StepVerifier.create(Mono.fromCallable(() -> null).subscribeOn(Schedulers.single()))
		            .expectComplete()
		            .verify();
	}

	@Test
	public void callableNullBackpressured() {
		StepVerifier.create(
				Mono.fromCallable(() -> null).subscribeOn(Schedulers.single()), 0)
		            .expectSubscription()
		            .expectComplete()
		            .verify();
	}

	@Test
	public void scanOperator() {
		MonoSubscribeOnCallable<String> test = new MonoSubscribeOnCallable<>(() -> "foo", Schedulers.immediate());

		assertThat(test.scan(Scannable.Attr.RUN_ON)).isSameAs(Schedulers.immediate());
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.ASYNC);
	}
}
