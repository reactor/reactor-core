/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import reactor.core.Scannable;
import reactor.core.publisher.Sinks.EmitResult;
import reactor.core.publisher.Sinks.Empty;
import reactor.util.context.Context;

import java.util.Objects;
import java.util.stream.Stream;

class SinkEmptySerialized<T> extends SinksSpecs.AbstractSerializedSink
		implements InternalEmptySink<T>, ContextHolder {

	final Empty<T> sink;
	final ContextHolder contextHolder;

	SinkEmptySerialized(Empty<T> sink, ContextHolder contextHolder) {
		this.sink = sink;
		this.contextHolder = contextHolder;
	}

	@Override
	public final EmitResult tryEmitEmpty() {
		Thread currentThread = Thread.currentThread();
		if (!tryAcquire(currentThread)) {
			return EmitResult.FAIL_NON_SERIALIZED;
		}

		try {
			return sink.tryEmitEmpty();
		}
		finally {
			if (WIP.decrementAndGet(this) == 0) {
				LOCKED_AT.compareAndSet(this, currentThread, null);
			}
		}
	}

	@Override
	public final EmitResult tryEmitError(Throwable t) {
		Objects.requireNonNull(t, "t is null in sink.error(t)");

		Thread currentThread = Thread.currentThread();
		if (!tryAcquire(currentThread)) {
			return EmitResult.FAIL_NON_SERIALIZED;
		}

		try {
			return sink.tryEmitError(t);
		}
		finally {
			if (WIP.decrementAndGet(this) == 0) {
				LOCKED_AT.compareAndSet(this, currentThread, null);
			}
		}
	}

	@Override
	public int currentSubscriberCount() {
		return sink.currentSubscriberCount();
	}

	@Override
	public Mono<T> asMono() {
		return sink.asMono();
	}

	@Override
	public Stream<? extends Scannable> inners() {
		return sink.inners();
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		return sink.scanUnsafe(key);
	}

	@Override
	public Context currentContext() {
		return contextHolder.currentContext();
	}
}
