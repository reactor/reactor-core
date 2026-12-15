/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.function.Predicate;

import org.reactivestreams.Subscription;
import reactor.core.Fuseable;

public class ConditionalStressSubscriber<T> extends StressSubscriber<T> implements Fuseable.ConditionalSubscriber<T> {


	final Predicate<T> tryOnNextPredicate;

	/**
	 * Build a {@link ConditionalStressSubscriber} that makes an unbounded request upon subscription.
	 */
	public ConditionalStressSubscriber() {
		this(Long.MAX_VALUE, (__) -> true);
	}

	/**
	 * Build a {@link ConditionalStressSubscriber} that that makes an unbounded request upon
	 * subscription.
	 *
	 * @param tryOnNextPredicate the tryOnNext predicate
	 */
	public ConditionalStressSubscriber(Predicate<T> tryOnNextPredicate) {
		this(Long.MAX_VALUE, tryOnNextPredicate);
	}

	/**
	 * Build a {@link ConditionalStressSubscriber} that requests the provided amount in
	 * {@link #onSubscribe(Subscription)}. Use {@code 0} to avoid any initial request
	 * upon subscription.
	 *
	 * @param initRequest the requested amount upon subscription, or zero to disable initial request
	 */
	public ConditionalStressSubscriber(long initRequest) {
		this(initRequest, __ -> true);
	}

	/**
	 * Build a {@link ConditionalStressSubscriber} that requests the provided amount in
	 * {@link #onSubscribe(Subscription)}. Use {@code 0} to avoid any initial request
	 * upon subscription.
	 *
	 * @param initRequest the requested amount upon subscription, or zero to disable initial request
	 * @param tryOnNextPredicate the tryOnNext predicate
	 */
	public ConditionalStressSubscriber(long initRequest, Predicate<T> tryOnNextPredicate) {
		super(initRequest);
		this.tryOnNextPredicate = tryOnNextPredicate;
	}

	@Override
	public boolean tryOnNext(T value) {
		onNext(value);
		return tryOnNextPredicate.test(value);
	}
}
