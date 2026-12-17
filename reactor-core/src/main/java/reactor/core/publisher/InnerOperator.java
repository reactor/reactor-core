/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import reactor.core.CoreSubscriber;
import reactor.util.context.Context;

/**
 *
 * @param <I> input operator consumed type
 * @param <O> output operator produced type
 *
 * @author Stephane Maldini
 */
interface InnerOperator<I, O>
		extends InnerConsumer<I>, InnerProducer<O> {

	@Override
	default Context currentContext() {
		CoreSubscriber<? super O> actual = actual();
		assert actual != null : "actual subscriber can not be null in inner operator";
		return actual.currentContext();
	}
}
