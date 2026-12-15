/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Sinks.One;

public class SinkOneSerialized<T> extends SinkEmptySerialized<T> implements InternalOneSink<T>, ContextHolder {

	final One<T> sinkOne;

	public SinkOneSerialized(One<T> sinkOne, ContextHolder contextHolder) {
		super(sinkOne, contextHolder);
		this.sinkOne = sinkOne;
	}

	@Override
	public Sinks.EmitResult tryEmitValue(@Nullable T t) {
		Thread currentThread = Thread.currentThread();
		if (!tryAcquire(currentThread)) {
			return Sinks.EmitResult.FAIL_NON_SERIALIZED;
		}

		try {
			return sinkOne.tryEmitValue(t);
		}
		finally {
			if (WIP.decrementAndGet(this) == 0) {
				LOCKED_AT.compareAndSet(this, currentThread, null);
			}
		}
	}
}
