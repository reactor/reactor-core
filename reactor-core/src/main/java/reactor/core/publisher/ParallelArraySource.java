/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;
import reactor.core.CoreSubscriber;

/**
 * Wraps multiple Publishers into a ParallelFlux which runs them
 * in parallel.
 * 
 * @param <T> the value type
 */
final class ParallelArraySource<T> extends ParallelFlux<T> implements SourceProducer<T>  {
	final Publisher<T>[] sources;
	
	ParallelArraySource(Publisher<T>[] sources) {
		//noinspection ConstantConditions
		if (sources == null || sources.length == 0) {
			throw new IllegalArgumentException("Zero publishers not supported");
		}
		this.sources = sources;
	}

	@Override
	public int parallelism() {
		return sources.length;
	}
	
	@Override
	public void subscribe(CoreSubscriber<? super T>[] subscribers) {
		if (!validate(subscribers)) {
			return;
		}
		
		int n = subscribers.length;
		for (int i = 0; i < n; i++) {
			Flux.from(sources[i]).subscribe(subscribers[i]);
		}
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return SourceProducer.super.scanUnsafe(key);
	}
}
