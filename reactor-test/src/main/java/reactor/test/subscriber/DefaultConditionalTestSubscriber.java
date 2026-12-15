/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test.subscriber;

import java.util.function.Predicate;

import reactor.core.Fuseable;
import reactor.core.publisher.Operators;
import reactor.core.publisher.Signal;

/**
 * @author Simon Baslé
 */
final class DefaultConditionalTestSubscriber<T> extends DefaultTestSubscriber<T>
	implements ConditionalTestSubscriber<T> {

	final Predicate<? super T> tryOnNextPredicate;

	DefaultConditionalTestSubscriber(TestSubscriberBuilder options,
									 Predicate<? super T> tryOnNextPredicate) {
		super(options);
		this.tryOnNextPredicate = tryOnNextPredicate;
	}

	@Override
	public boolean tryOnNext(T t) {
		int previousState = markOnNextStart();
		boolean wasTerminated = isMarkedTerminated(previousState);
		boolean wasOnNext = isMarkedOnNext(previousState);
		if (wasTerminated || wasOnNext) {
			//at this point, we know we haven't switched the markedOnNext bit. if it is set, let the other onNext unset it
			this.protocolErrors.add(Signal.next(t));
			return false;
		}

		try {
			if (tryOnNextPredicate.test(t)) {
				this.receivedOnNext.add(t);
				if (cancelled.get()) {
					this.receivedPostCancellation.add(t);
				}
				checkTerminatedAfterOnNext();
				return true;
			}
			else {
				Operators.onDiscard(t, currentContext());
				checkTerminatedAfterOnNext();
				return false;
			}
		}
		catch (Throwable predicateError) {
			markOnNextDone();
			internalCancel();
			onError(predicateError);
			return false; //this is consistent with eg. Flux.filter
		}
	}
}
