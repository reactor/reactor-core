/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import reactor.util.context.Context;

/**
 * Blocks until the upstream signals its first value or completes.
 *
 * @param <T> the value type
 * @see <a href="https://github.com/reactor/reactive-streams-commons">https://github.com/reactor/reactive-streams-commons</a>
 */
final class BlockingFirstSubscriber<T> extends BlockingSingleSubscriber<T> {

	public BlockingFirstSubscriber(Context context) {
		super(context);
	}

	@Override
	public void onNext(T t) {
		if (value == null) {
			value = t;
			dispose();
			countDown();
		}
	}

	@Override
	public void onError(Throwable t) {
		if (value == null) {
			error = t;
		}
		countDown();
	}

	@Override
	public String stepName() {
		return "blockFirst";
	}
}
