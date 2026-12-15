/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;


import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Scannable;

/**
 *
 * {@link InnerProducer} is a {@link reactor.core.Scannable} {@link Subscription} that produces
 * data to an {@link #actual()} {@link Subscriber}
 *
 * @param <O> output operator produced type
 *
 * @author Stephane Maldini
 */
interface InnerProducer<O>
		extends Scannable, Subscription {

	@Nullable CoreSubscriber<? super O> actual();

	@Override
	default @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.ACTUAL) {
			return actual();
		}
		if (key == InternalProducerAttr.INSTANCE) return true;
		return null;
	}

}
