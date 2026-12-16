/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;
import reactor.core.Scannable;

/**
 *
 * {@link SourceProducer} is a {@link Publisher} that is {@link Scannable} for the
 * purpose of being tied back to a chain of operators. By itself it doesn't allow
 * walking the hierarchy of operators, as they can only be tied from downstream to upstream
 * by referencing their sources.
 *
 * @param <O> output operator produced type
 *
 * @author Simon Baslé
 */
interface SourceProducer<O> extends Scannable, Publisher<O> {

	@Override
	default @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.PARENT) return null;
		if (key == Attr.ACTUAL) return null;
		if (key == InternalProducerAttr.INSTANCE) return true;

		return null;
	}

	@Override
	default String stepName() {
		return "source(" + getClass().getSimpleName() + ")";
	}
}
