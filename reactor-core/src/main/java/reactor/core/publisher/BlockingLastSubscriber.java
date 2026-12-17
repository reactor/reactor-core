/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import reactor.util.context.Context;

/**
 * Blocks until the upstream signals its last value or completes.
 *
 * @param <T> the value type
 * @see <a href="https://github.com/reactor/reactive-streams-commons">https://github.com/reactor/reactive-streams-commons</a>
 */
final class BlockingLastSubscriber<T> extends BlockingSingleSubscriber<T> {

	public BlockingLastSubscriber(Context context) {
		super(context);
	}

	@Override
	public void onNext(T t) {
		value = t;
	}

	@Override
	public void onError(Throwable t) {
		value = null;
		error = t;
		countDown();
	}

	@Override
	public String stepName() {
		return "blockLast";
	}
}
