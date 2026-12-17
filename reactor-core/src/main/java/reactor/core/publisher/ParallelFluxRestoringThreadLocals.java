/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Scannable;

class ParallelFluxRestoringThreadLocals<T> extends ParallelFlux<T> implements
                                                                          Scannable {

	private final ParallelFlux<? extends T> source;

	ParallelFluxRestoringThreadLocals(ParallelFlux<? extends T> source) {
		this.source = source;
	}

	@Override
	public int parallelism() {
		return source.parallelism();
	}

	@Override
	public void subscribe(CoreSubscriber<? super T>[] subscribers) {
		CoreSubscriber<? super T>[] actualSubscribers =
				Operators.restoreContextOnSubscribers(source, subscribers);

		source.subscribe(actualSubscribers);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.PARENT) return source;
		if (key == Attr.PREFETCH) return getPrefetch();
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		if (key == InternalProducerAttr.INSTANCE) return true;
		return null;
	}
}
