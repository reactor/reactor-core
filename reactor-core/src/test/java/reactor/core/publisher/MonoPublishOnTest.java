/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor.AbortPolicy;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;
import reactor.core.Exceptions;
import reactor.core.Scannable;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.test.subscriber.AssertSubscriber;

import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static reactor.core.scheduler.Schedulers.fromExecutor;
import static reactor.core.scheduler.Schedulers.fromExecutorService;

public class MonoPublishOnTest {

	@Test
	public void rejectedExecutionExceptionOnDataSignalExecutor()
			throws InterruptedException {

		int data = 1;

		final AtomicReference<Throwable> throwableInOnOperatorError =
				new AtomicReference<>();
		final AtomicReference<Object> dataInOnOperatorError = new AtomicReference<>();

		try {
			CountDownLatch finallyLatch = new CountDownLatch(1);
			CountDownLatch inOnNextLatch = new CountDownLatch(1);

			Hooks.onOperatorError((t, d) -> {
				throwableInOnOperatorError.set(t);
				dataInOnOperatorError.set(d);
				return t;
			});

			ExecutorService executor = newCachedThreadPool();
			CountDownLatch latch = new CountDownLatch(1);

			AssertSubscriber<Integer> assertSubscriber = new AssertSubscriber<>();
			Mono.just(data)
			    .publishOn(fromExecutorService(executor))
			    .doOnNext(s -> {
				    try {
					    inOnNextLatch.countDown();
					    latch.await();
				    }
				    catch (InterruptedException e) {
				    }
			    })
			    .publishOn(fromExecutor(executor))
			    .doFinally(s -> finallyLatch.countDown())
			    .subscribe(assertSubscriber);

			inOnNextLatch.await();
			executor.shutdownNow();

			finallyLatch.await();

			assertSubscriber.assertNoValues()
			                .assertError(RejectedExecutionException.class)
			                .assertNotComplete();

			assertThat(throwableInOnOperatorError.get()).isInstanceOf(RejectedExecutionException.class);
			assertThat(data).isSameAs(dataInOnOperatorError.get());
		}
		finally {
			Hooks.resetOnOperatorError();
		}
	}

	@Test
	public void rejectedExecutionExceptionOnErrorSignalExecutor()
			throws InterruptedException {

		int data = 1;
		Exception exception = new IllegalStateException();

		final AtomicReference<Throwable> throwableInOnOperatorError =
				new AtomicReference<>();
		final AtomicReference<Object> dataInOnOperatorError = new AtomicReference<>();

		try {
			CountDownLatch finallyLatch = new CountDownLatch(1);
			CountDownLatch inOnNextLatch = new CountDownLatch(1);

			Hooks.onOperatorError((t, d) -> {
				throwableInOnOperatorError.set(t);
				dataInOnOperatorError.set(d);
				return t;
			});

			ExecutorService executor = newCachedThreadPool();
			CountDownLatch latch = new CountDownLatch(1);

			AssertSubscriber<Integer> assertSubscriber = new AssertSubscriber<>();
			Mono.just(data)
			    .publishOn(fromExecutorService(executor))
			    .doOnNext(s -> {
				    try {
					    inOnNextLatch.countDown();
					    latch.await();
				    }
				    catch (InterruptedException e) {
					    throw Exceptions.propagate(exception);
				    }
			    })
			    .publishOn(fromExecutor(executor))
			    .doFinally(s -> finallyLatch.countDown())
			    .subscribe(assertSubscriber);

			inOnNextLatch.await();
			executor.shutdownNow();

			finallyLatch.await();
			assertSubscriber.assertNoValues()
			                .assertError(RejectedExecutionException.class)
			                .assertNotComplete();

			assertThat(throwableInOnOperatorError.get()).isInstanceOf(RejectedExecutionException.class);
			assertThat(exception).isSameAs(throwableInOnOperatorError.get()
					.getSuppressed()[0]);
		}
		finally {
			Hooks.resetOnOperatorError();
		}
	}

	@Test
	public void rejectedExecutionExceptionOnDataSignalExecutorService()
			throws InterruptedException {

		int data = 1;

		final AtomicReference<Throwable> throwableInOnOperatorError =
				new AtomicReference<>();
		final AtomicReference<Object> dataInOnOperatorError = new AtomicReference<>();

		try {
			CountDownLatch finallyLatch = new CountDownLatch(1);
			CountDownLatch inOnNextLatch = new CountDownLatch(1);

			Hooks.onOperatorError((t, d) -> {
				throwableInOnOperatorError.set(t);
				dataInOnOperatorError.set(d);
				return t;
			});

			ExecutorService executor = newCachedThreadPool();
			CountDownLatch latch = new CountDownLatch(1);

			AssertSubscriber<Integer> assertSubscriber = new AssertSubscriber<>();
			Mono.just(data)
			    .publishOn(fromExecutorService(executor))
			    .doOnNext(s -> {
				    try {
					    inOnNextLatch.countDown();
					    latch.await();
				    }
				    catch (InterruptedException e) {
				    }
			    })
			    .publishOn(fromExecutorService(executor))
			    .doFinally(s -> finallyLatch.countDown())
			    .subscribe(assertSubscriber);

			inOnNextLatch.await();

			executor.shutdownNow();

			finallyLatch.await();
			assertSubscriber.assertNoValues()
			                .assertError(RejectedExecutionException.class)
			                .assertNotComplete();

			assertThat(throwableInOnOperatorError.get()).isInstanceOf(RejectedExecutionException.class);
			assertThat(data).isSameAs(dataInOnOperatorError.get());
		}
		finally {
			Hooks.resetOnOperatorError();
		}
	}

	@Test
	public void rejectedExecutionExceptionOnErrorSignalExecutorService()
			throws InterruptedException {

		int data = 1;
		Exception exception = new IllegalStateException();

		final AtomicReference<Throwable> throwableInOnOperatorError =
				new AtomicReference<>();
		final AtomicReference<Object> dataInOnOperatorError = new AtomicReference<>();

		try {
			CountDownLatch finallyLatch = new CountDownLatch(1);
			CountDownLatch inOnNextLatch = new CountDownLatch(1);

			Hooks.onOperatorError((t, d) -> {
				throwableInOnOperatorError.set(t);
				dataInOnOperatorError.set(d);
				return t;
			});

			ExecutorService executor = newCachedThreadPool();
			CountDownLatch latch = new CountDownLatch(1);

			AssertSubscriber<Integer> assertSubscriber = new AssertSubscriber<>();
			Mono.just(data)
			    .publishOn(fromExecutorService(executor))
			    .doOnNext(s -> {
				    try {
					    inOnNextLatch.countDown();
					    latch.await();
				    }
				    catch (InterruptedException e) {
					    throw Exceptions.propagate(exception);
				    }
			    })
			    .publishOn(fromExecutorService(executor))
			    .doFinally(s -> finallyLatch.countDown())
			    .subscribe(assertSubscriber);

			inOnNextLatch.await();

			executor.shutdownNow();

			finallyLatch.await();
			assertSubscriber.assertNoValues()
			                .assertError(RejectedExecutionException.class)
			                .assertNotComplete();

			assertThat(throwableInOnOperatorError.get()).isInstanceOf(RejectedExecutionException.class);
			assertThat(exception).isSameAs(throwableInOnOperatorError.get()
					.getSuppressed()[0]);
		}
		finally {
			Hooks.resetOnOperatorError();
		}
	}

	@Test
	@Disabled
	//FIXME the behavior is not failing fast anymore, find original issue and re-evaluate
	public void rejectedExecutionSubscribeExecutorScheduler() {
		CountDownLatch latch = new CountDownLatch(1);
		ExecutorService executor = new ThreadPoolExecutor(1,
				1,
				0L,
				MILLISECONDS,
				new SynchronousQueue<>(),
				new AbortPolicy());

		try {
			executor.submit(() -> {
				try {
					latch.await();
				}
				catch (InterruptedException e) {
					throw new RuntimeException(e);
				}
			});

			try {
				Mono.just(1)
				    .publishOn(fromExecutor(executor))
				    .block();
				fail("Bubbling RejectedExecutionException expected");
			}
			catch (Exception e) {
				assertThat(Exceptions.unwrap(e)).isInstanceOf(RejectedExecutionException.class);
			}
		}
		finally {
			latch.countDown();
			executor.shutdownNow();
		}

		executor.shutdownNow();
	}

	@Test
	@Disabled
	//FIXME the behavior is not failing fast anymore, find original issue and re-evaluate
	public void rejectedExecutionSubscribeExecutorServiceScheduler() {
		CountDownLatch latch = new CountDownLatch(1);
		ExecutorService executor = new ThreadPoolExecutor(1,
				1,
				0L,
				MILLISECONDS,
				new SynchronousQueue<>(),
				new AbortPolicy());

		try {
			executor.submit(() -> {
				try {
					latch.await();
				}
				catch (InterruptedException e) {
					throw new RuntimeException(e);
				}
			});

			try {
				Mono.just(1)
				    .publishOn(fromExecutor(executor))
				    .block();
				fail("Bubbling RejectedExecutionException expected");
			}
			catch (Exception e) {
				assertThat(Exceptions.unwrap(e)).isInstanceOf(RejectedExecutionException.class);
			}
		}
		finally {
			latch.countDown();
			executor.shutdownNow();
		}
	}

	@Test
	public void scanOperator() {
		MonoPublishOn<String> test = new MonoPublishOn<>(Mono.empty(), Schedulers.immediate());

		assertThat(test.scan(Scannable.Attr.RUN_ON)).isSameAs(Schedulers.immediate());
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.ASYNC);
	}

	@Test
	public void scanSubscriber() {
		CoreSubscriber<String> actual = new LambdaMonoSubscriber<>(null, e -> {}, null, null);
		MonoPublishOn.PublishOnSubscriber<String> test = new MonoPublishOn.PublishOnSubscriber<>(
				actual, Schedulers.single());
		Subscription parent = Operators.emptySubscription();
		test.onSubscribe(parent);

		assertThat(test.scan(Scannable.Attr.RUN_ON)).isSameAs(Schedulers.single());
		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(parent);
		assertThat(test.scan(Scannable.Attr.ACTUAL)).isSameAs(actual);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.ASYNC);

		assertThat(test.scan(Scannable.Attr.CANCELLED)).isFalse();
		test.cancel();
		assertThat(test.scan(Scannable.Attr.CANCELLED)).isTrue();
	}

	@Test
	public void scanSubscriberError() {
		CoreSubscriber<String> actual = new LambdaMonoSubscriber<>(null, e -> {}, null, null);
		MonoPublishOn.PublishOnSubscriber<String> test = new MonoPublishOn.PublishOnSubscriber<>(
				actual, Schedulers.single());

		assertThat(test.scan(Scannable.Attr.ERROR)).isNull();
		test.onError(new IllegalStateException("boom"));
		assertThat(test.scan(Scannable.Attr.ERROR)).hasMessage("boom");
	}

	@Test
	public void error() {
		StepVerifier.create(Mono.error(new RuntimeException("forced failure"))
		                        .publishOn(Schedulers.single()))
		            .verifyErrorMessage("forced failure");
	}

	@Test
	public void errorHide() {
		StepVerifier.create(Mono.error(new RuntimeException("forced failure"))
		                        .hide()
		                        .publishOn(Schedulers.single()))
		            .verifyErrorMessage("forced failure");
	}
}
