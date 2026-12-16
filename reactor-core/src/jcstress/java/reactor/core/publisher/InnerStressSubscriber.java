/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

public class InnerStressSubscriber<T> extends StressSubscriber<T> {

	final StressSubscriber<?> parent;

	InnerStressSubscriber(StressSubscriber<?> parent) {
		this.parent = parent;
	}

	@Override
	public void onComplete() {
		super.onComplete();
		this.parent.subscription.request(1);
	}

	@Override
	public void cancel() {
		super.cancel();
	}
}